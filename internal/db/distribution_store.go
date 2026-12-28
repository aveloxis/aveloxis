// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package db — distribution_store.go contains the store methods the
// v0.24.0 DistributionWorker uses to claim repos, persist scan
// results, and apply the v0.21.4 quadratic-failure-backoff pattern.
//
// Architecturally simpler than scancode_worker_store.go: no
// (pid, boot_id) lock columns. The DistributionWorker only runs
// HTTP calls, so the claim transaction can be held open from claim
// through Mark/Record. Worker death breaks the pgx connection,
// postgres rolls back the tx, the row becomes immediately
// reclaimable. No stale-lock concept.

package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/textclean"
	"github.com/jackc/pgx/v5"
)

// DistributionMaxFailures is the consecutive-failure count after
// which RecordDistributionFailure stamps distribution_last_run =
// NOW() so the cadence gate (default 180 days) excludes the row
// for the full cadence window. The exponential backoff schedule
// (quadratic, base 2 minutes, no cap) handles attempts 1 through
// DistributionMaxFailures-1; once a repo has failed 10 times in a
// row it's presumed unrecoverable (registry permanently 5xx for
// it, repo is no longer accessible) and shouldn't burn further
// worker time. Matches v0.21.4 scancode pattern; operators reset
// the counter manually to retry sooner:
//
//	UPDATE aveloxis_data.repos
//	SET distribution_failed_attempts = 0,
//	    distribution_last_failed_at = NULL,
//	    distribution_last_run = NULL
//	WHERE repo_id = X;
const DistributionMaxFailures = 10

// distributionBackoffBaseSeconds is the BASE for the quadratic
// backoff formula `seconds = base * attempts^2`. User-specified
// 120 seconds (2 minutes) at the v0.24.0 design discussion.
// Schedule: 2m → 8m → 18m → 32m → 50m → 72m → 98m → 128m → 162m
// → 200m → sideline.
const distributionBackoffBaseSeconds = 120

// DistributionJob is the unit of work the dispatcher hands to a
// runner. The tx field carries the open transaction that holds
// the row's UPDATE lock; the runner must call one of
// MarkDistributionComplete, RecordDistributionFailure or
// ReleaseDistributionClaim to release it. A MarkDistributionComplete that
// returns an error has not released it: the runner then records the
// failure or releases the claim. Worker death rolls the tx back via pgx
// connection close.
type DistributionJob struct {
	RepoID    int64
	RepoOwner string
	RepoName  string
	RepoGit   string
	tx        pgx.Tx
}

// ReleaseDistributionClaim rolls the claim transaction back WITHOUT
// recording anything: the row's distribution_last_run and failure
// counters are untouched, so it is immediately re-claimable. The
// shutdown path (pass 39) and the dispatcher's claimed-but-undispatched
// release use it; RecordDistributionFailure is a strike and stays for
// real failures.
//
// A claim that is already closed is released: a completion or a failure
// record that could not keep it has rolled it back.
func (s *PostgresStore) ReleaseDistributionClaim(ctx context.Context, job *DistributionJob) error {
	if job == nil || job.tx == nil {
		return nil
	}
	if err := job.tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return err
	}
	return nil
}

// distributionClaimSQL is ClaimNextDistributionRepo's statement, with or
// without the immediate re-claim of a partial scan.
func distributionClaimSQL(immediatePartialReclaim bool) string {
	partialReclaimClause := ""
	if immediatePartialReclaim {
		partialReclaimClause = fmt.Sprintf("OR (COALESCE(r.distribution_scan_complete, TRUE) = FALSE AND COALESCE(r.distribution_failed_attempts, 0) < %d)\n			           ", DistributionMaxFailures)
	}

	// Backoff base is sourced from the named constant so the schedule
	// stays documented in one place. Plain Sprintf is safe here: the
	// only substitutions are an integer constant and the literal
	// SQL fragment above, neither user input.
	claimSQL := fmt.Sprintf(`
		WITH candidate AS (
		    SELECT r.repo_id
		    FROM aveloxis_data.repos r
		    JOIN aveloxis_ops.collection_queue q USING (repo_id)
		    WHERE q.last_collected IS NOT NULL
		      AND COALESCE(r.repo_archived, FALSE) = FALSE
		      AND (r.distribution_last_run IS NULL
		           %s
		           OR r.distribution_last_run < NOW() - $1::interval)
		      AND (r.distribution_last_failed_at IS NULL
		           OR r.distribution_last_failed_at < NOW() - make_interval(
		               secs => %d * GREATEST(COALESCE(r.distribution_failed_attempts, 0), 1)
		                          * GREATEST(COALESCE(r.distribution_failed_attempts, 0), 1)))
		    ORDER BY
		        -- Partial scans get priority (after NULLs) so they
		        -- re-collect ahead of routine cadence-elapsed rows.
		        -- v0.25.3: this ORDER BY clause stays in both modes;
		        -- only the WHERE-clause immediate-reclaim branch toggles.
		        COALESCE(r.distribution_scan_complete, TRUE) ASC,
		        r.distribution_last_run NULLS FIRST,
		        r.repo_id
		    LIMIT 1
		    FOR UPDATE SKIP LOCKED
		)
		SELECT r.repo_id, r.repo_owner, r.repo_name, r.repo_git
		FROM aveloxis_data.repos r
		WHERE r.repo_id IN (SELECT repo_id FROM candidate)`, partialReclaimClause, distributionBackoffBaseSeconds)
	return claimSQL
}

// ClaimNextDistributionRepo atomically claims the highest-priority
// eligible repo for distribution tracking. Returns (nil, nil) when
// no eligible row exists — the caller treats this as "queue empty,
// wait for the next tick".
//
// The returned job carries an open transaction holding the row's
// lock; the caller MUST call either MarkDistributionComplete or
// RecordDistributionFailure on it to release. Process death cleans
// up automatically (pgx connection drops → tx rolls back).
//
// Eligibility rules (must all hold):
//
//  1. Repo has been collected at least once (q.last_collected IS
//     NOT NULL). Distribution tracking never runs before basic
//     metadata exists.
//  2. Repo is not archived. Matches the partial index predicate so
//     the planner uses idx_repos_distribution_due.
//  3. Cadence window has elapsed (distribution_last_run NULL OR
//     past cadence). Operator config: distribution_tracking_interval_days.
//  4. Per-row failure backoff window has elapsed (quadratic).
//
// v0.25.3: the immediatePartialReclaim parameter (default true via
// the operator config accessor) controls whether
// `distribution_scan_complete = FALSE` rows are also immediately
// eligible regardless of cadence. When true, the WHERE clause
// includes `OR (COALESCE(r.distribution_scan_complete, TRUE) = FALSE AND
// COALESCE(r.distribution_failed_attempts, 0) < DistributionMaxFailures)` — the
// v0.25.0 behavior bounded by the strike limit (v0.29.68, worklist item
// 22: the tenth failure's last_run stamp is the sideline's cadence gate,
// and the unbounded branch bypassed it), useful during a v0.24.x → v0.25.x transition
// when partial-scan repos need urgent re-collection. When false,
// partial scans wait for normal cadence; the ORDER BY tiebreaker
// still prioritizes them among cadence-elapsed rows. Operators on
// stable fleets typically flip this off once the v0.25.0 transition
// cohort is processed. See the docstring on
// CollectionConfig.DistributionTrackingImmediatePartialReclaim
// for the operator-framing rationale.
func (s *PostgresStore) ClaimNextDistributionRepo(ctx context.Context, cadence time.Duration, immediatePartialReclaim bool) (*DistributionJob, error) {
	if cadence <= 0 {
		cadence = 180 * 24 * time.Hour
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}

	// v0.25.3: branch the WHERE clause on the immediatePartialReclaim
	// flag. Pre-v0.25.3 the OR scan_complete=FALSE clause was always
	// present; now an operator can disable it once their fleet is
	// through the v0.25.0 transition cohort.
	//
	// The ORDER BY's `scan_complete ASC` stays in both modes — among
	// rows the WHERE allows through, partial scans still sort to the
	// front. So when the knob is off and a partial repo eventually
	// becomes cadence-eligible naturally, it still gets priority over
	// a cleanly-complete repo whose cadence also just elapsed.
	// Worklist item 22: the partial-reclaim branch applies only below the
	// strike limit. The tenth failure stamps distribution_last_run (the
	// sideline's cadence gate), and this branch bypassed that gate, so a
	// sidelined partial scan came back every time its backoff elapsed.
	claimSQL := distributionClaimSQL(immediatePartialReclaim)
	row := tx.QueryRow(ctx, claimSQL, cadence.String())

	var job DistributionJob
	if err := row.Scan(&job.RepoID, &job.RepoOwner, &job.RepoName, &job.RepoGit); err != nil {
		_ = tx.Rollback(ctx)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("scan claim row: %w", err)
	}
	job.tx = tx
	return &job, nil
}

// MarkDistributionComplete commits a successful scan: rotates the
// repo's current repo_distribution + repo_distribution_manifest
// rows into their _history tables, deletes the current rows,
// inserts the new ones, and stamps distribution_last_run = NOW()
// (resetting the failure counters). All within the open claim tx.
//
// distributions and manifests may be empty — that's a legitimate
// observation ("we scanned this repo and found no packaging
// evidence"). The empty result is still a successful scan; the
// cadence gate prevents re-scanning for the full interval.
//
// v0.25.0: scanComplete distinguishes a complete scan (every
// external source consulted successfully) from a partial scan (an
// external source had a transient error or was skipped due to an
// open circuit breaker). Partial scans still rotate rows to history
// + insert fresh observations, but stamp
// distribution_scan_complete = FALSE so the claim query treats the
// row as immediately re-eligible (bypassing the cadence gate). On
// the next dispatch cycle after the source recovers, the row gets
// a full re-collection; its partial-scan rows rotate to history.
//
// When a statement here fails, what the scan had begun to write is undone
// and the CLAIM IS KEPT: its transaction stays open with the row locked,
// and the caller records the failure on it (RecordDistributionFailure) or
// releases it (ReleaseDistributionClaim). A claim that was rolled back with
// nothing recorded left the repository first in the claim order, to be
// scanned again at every start for as long as its completion kept failing.
// The claim is lost only when the writes cannot be undone, which is a
// connection that broke or a context that ended: the caller's next call on
// the job then returns an error and records nothing.
func (s *PostgresStore) MarkDistributionComplete(ctx context.Context, job *DistributionJob,
	distributions []model.PackageDistribution, manifests []model.DistributionManifest, scanComplete bool) (retErr error) {
	if job == nil || job.tx == nil {
		return fmt.Errorf("MarkDistributionComplete: nil job or tx")
	}
	claim := job.tx
	// The scan's writes run under a savepoint of the claim's transaction. A
	// statement that fails aborts the transaction up to the savepoint, and
	// rolling back to it leaves the claim, with its row lock, usable.
	tx, err := claim.Begin(ctx)
	if err != nil {
		_ = claim.Rollback(ctx)
		return fmt.Errorf("savepoint for the distribution scan's writes: %w", err)
	}
	defer func() {
		if retErr == nil {
			return
		}
		if err := tx.Rollback(ctx); err != nil {
			// The writes could not be undone, or the savepoint was
			// already released and the claim's own commit failed: the
			// claim goes with them.
			_ = claim.Rollback(ctx)
		}
	}()

	// Rotate current rows into history.
	if _, err := tx.Exec(ctx, `
		INSERT INTO aveloxis_data.repo_distribution_history
		    SELECT * FROM aveloxis_data.repo_distribution WHERE repo_id = $1`,
		job.RepoID); err != nil {
		return fmt.Errorf("rotate repo_distribution to history: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO aveloxis_data.repo_distribution_manifest_history
		    SELECT * FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1`,
		job.RepoID); err != nil {
		return fmt.Errorf("rotate repo_distribution_manifest to history: %w", err)
	}

	// Delete current rows.
	if _, err := tx.Exec(ctx, `DELETE FROM aveloxis_data.repo_distribution WHERE repo_id = $1`, job.RepoID); err != nil {
		return fmt.Errorf("delete repo_distribution: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1`, job.RepoID); err != nil {
		return fmt.Errorf("delete repo_distribution_manifest: %w", err)
	}

	// Insert the fresh observations.
	//
	// One value PostgreSQL refuses would refuse the whole completion, so
	// the rows are made storable here, in the layer that writes them. What
	// cannot be stored as it is: a zero byte, another control character,
	// bytes that are not UTF-8 (textclean.WouldChange; a manifest's JSON can
	// hold the escape of a zero byte in its name). A NAME is never repaired,
	// as in the dependency inventory: a cleaned name is one nobody declared
	// or published, and the scan would take it for one of the repository's
	// own packages (GetRepoSelfAdvisoryPackages) and leave it out of the
	// scan (GetRepoSelfPackageNames).
	//
	//   - A registry row is the statement "published as this package of
	//     this ecosystem". One whose ecosystem or package name is such a
	//     value names no package and is not stored, as a row with no name
	//     is not.
	//   - A manifest's declared name that is such a value is stored as no
	//     name, which both readers above skip; the manifest keeps its row.
	//   - A manifest's path and type, and a row's source, are not
	//     identities: they are stored cleaned (a no-op for the type and the
	//     source, which this program sets itself).
	var withheld unstorableDistributionValues
	for _, d := range distributions {
		if d.Ecosystem == "" || d.PackageName == "" || d.Source == "" {
			continue
		}
		if textclean.WouldChange(d.Ecosystem) || textclean.WouldChange(d.PackageName) {
			withheld.registryRows++
			continue
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_data.repo_distribution
			    (repo_id, ecosystem, package_name, version_count,
			     first_published_at, latest_published_at, source,
			     extra, tool_version)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9)
			ON CONFLICT (repo_id, ecosystem, package_name, source)
			DO UPDATE SET
			    version_count       = EXCLUDED.version_count,
			    first_published_at  = EXCLUDED.first_published_at,
			    latest_published_at = EXCLUDED.latest_published_at,
			    extra               = EXCLUDED.extra,
			    tool_version        = EXCLUDED.tool_version,
			    data_collection_date = NOW()`,
			job.RepoID, d.Ecosystem, d.PackageName, d.VersionCount,
			NullTime(d.FirstPublishedAt), NullTime(d.LatestPublishedAt),
			SanitizeText(d.Source), marshalExtraOrEmpty(d.Extra), ToolVersion)
		if err != nil {
			return fmt.Errorf("insert repo_distribution: %w", err)
		}
	}

	for _, m := range manifests {
		manifestPath, manifestType := SanitizeText(m.ManifestPath), SanitizeText(m.ManifestType)
		if manifestPath == "" || manifestType == "" {
			continue
		}
		if manifestPath != m.ManifestPath {
			withheld.pathsCleaned++
		}
		declared, notStorable := StoredDeclaredName(m.PackageNameDeclared)
		if notStorable {
			withheld.declaredNames++
			if withheld.sampleManifest == "" {
				withheld.sampleManifest = manifestPath
			}
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_data.repo_distribution_manifest
			    (repo_id, manifest_path, manifest_type, package_name_declared, tool_version)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (repo_id, manifest_path)
			DO UPDATE SET
			    manifest_type         = EXCLUDED.manifest_type,
			    package_name_declared = EXCLUDED.package_name_declared,
			    tool_version          = EXCLUDED.tool_version,
			    data_collection_date  = NOW()`,
			job.RepoID, manifestPath, manifestType, declared, ToolVersion)
		if err != nil {
			return fmt.Errorf("insert repo_distribution_manifest: %w", err)
		}
	}

	// Stamp success on repos row + reset failure counters.
	// v0.25.0: also stamp distribution_scan_complete with the
	// caller's signal. FALSE makes the row immediately re-eligible
	// on the next dispatch cycle (the claim query treats it like
	// distribution_last_run IS NULL).
	if _, err := tx.Exec(ctx, `
		UPDATE aveloxis_data.repos
		SET distribution_last_run = NOW(),
		    distribution_failed_attempts = 0,
		    distribution_last_failed_at = NULL,
		    distribution_scan_complete = $2
		WHERE repo_id = $1`, job.RepoID, scanComplete); err != nil {
		return fmt.Errorf("stamp distribution_last_run: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("release the savepoint of MarkDistributionComplete: %w", err)
	}
	if err := claim.Commit(ctx); err != nil {
		return fmt.Errorf("commit MarkDistributionComplete: %w", err)
	}
	job.tx = nil
	withheld.log(s.logger, job.RepoID)
	return nil
}

// unstorableDistributionValues counts what one completion withheld because
// PostgreSQL cannot store it as text unchanged (see MarkDistributionComplete).
type unstorableDistributionValues struct {
	declaredNames  int    // manifests whose declared name is stored as no name
	registryRows   int    // registry rows not stored
	pathsCleaned   int    // manifest paths stored cleaned
	sampleManifest string // the first manifest whose name was withheld, cleaned
}

// log says, once for the completion, what was withheld. It says nothing
// when nothing was.
func (u unstorableDistributionValues) log(logger *slog.Logger, repoID int64) {
	if logger == nil || u.declaredNames+u.registryRows+u.pathsCleaned == 0 {
		return
	}
	logger.Warn("distribution: values that cannot be stored unchanged were withheld — a declared name is stored as no name, a registry row that names no package is not stored, a path is stored cleaned",
		"repo_id", repoID, "declared_names_withheld", u.declaredNames, "registry_rows_withheld", u.registryRows,
		"paths_cleaned", u.pathsCleaned, "sample_manifest", u.sampleManifest)
}

// RecordDistributionFailure records a failed scan: increments the
// failure counter, stamps distribution_last_failed_at = NOW(), and
// on the DistributionMaxFailures-th consecutive failure also stamps
// distribution_last_run = NOW() so the cadence gate sidelines the
// row for the full cadence window. Commits the claim tx.
//
// Same pattern as v0.21.4 RecordScancodeFailure: separates the
// quadratic backoff (handles transient issues, attempts 1–9) from
// the cadence-gate sideline (handles unrecoverable rows, attempt
// 10). Operators reset counters manually to force retry sooner.
func (s *PostgresStore) RecordDistributionFailure(ctx context.Context, job *DistributionJob) (retErr error) {
	if job == nil || job.tx == nil {
		return fmt.Errorf("RecordDistributionFailure: nil job or tx")
	}
	tx := job.tx
	defer func() {
		if retErr != nil {
			_ = tx.Rollback(ctx)
		}
	}()

	// Single UPDATE that does the conditional sideline inline. When
	// the post-increment count reaches DistributionMaxFailures, also
	// stamp distribution_last_run = NOW() so the cadence gate kicks
	// in. Below the threshold, only the backoff columns advance.
	_, err := tx.Exec(ctx, `
		UPDATE aveloxis_data.repos
		SET distribution_failed_attempts = COALESCE(distribution_failed_attempts, 0) + 1,
		    distribution_last_failed_at  = NOW(),
		    distribution_last_run = CASE
		        WHEN COALESCE(distribution_failed_attempts, 0) + 1 >= $2 THEN NOW()
		        ELSE distribution_last_run
		    END
		WHERE repo_id = $1`, job.RepoID, DistributionMaxFailures)
	if err != nil {
		return fmt.Errorf("record distribution failure: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit RecordDistributionFailure: %w", err)
	}
	job.tx = nil
	return nil
}

// marshalExtraOrEmpty returns a JSON encoding of m, or '{}' when m
// is nil/empty. We never store NULL — JSONB '{}' is the default and
// keeps the column type stable for downstream consumers.
func marshalExtraOrEmpty(m map[string]any) string {
	if len(m) == 0 {
		return "{}"
	}
	b, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// DistributionStatsRollup is the high-level coverage summary
// surfaced by `aveloxis distribution-stats`.
type DistributionStatsRollup struct {
	TotalRepos              int
	ScannedRepos            int
	ReposWithRegistry       int
	ReposWithManifest       int
	ReposManifestNoEvidence int // intent without registry evidence — headline analysis case
	PerEcosystem            []EcosystemCount
}

// EcosystemCount is one row in the per-ecosystem section of the rollup.
type EcosystemCount struct {
	Ecosystem string
	Repos     int // distinct repos with at least one row for this ecosystem
}

// GetDistributionStats returns the fleet-wide rollup used by the
// operator CLI. Read-only; safe to run alongside serve.
func (s *PostgresStore) GetDistributionStats(ctx context.Context) (*DistributionStatsRollup, error) {
	out := &DistributionStatsRollup{}

	// Total repos + scanned repos in one pass.
	row := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) AS total,
		       COUNT(*) FILTER (WHERE distribution_last_run IS NOT NULL) AS scanned
		FROM aveloxis_data.repos
		WHERE COALESCE(repo_archived, FALSE) = FALSE`)
	if err := row.Scan(&out.TotalRepos, &out.ScannedRepos); err != nil {
		return nil, fmt.Errorf("count repos: %w", err)
	}

	// Repos with registry evidence (any source) and repos with
	// manifest evidence — two distinct counts via subselect.
	row = s.pool.QueryRow(ctx, `
		SELECT
		    (SELECT COUNT(DISTINCT repo_id) FROM aveloxis_data.repo_distribution) AS with_registry,
		    (SELECT COUNT(DISTINCT repo_id) FROM aveloxis_data.repo_distribution_manifest) AS with_manifest`)
	if err := row.Scan(&out.ReposWithRegistry, &out.ReposWithManifest); err != nil {
		return nil, fmt.Errorf("count evidence: %w", err)
	}

	// The headline analysis count: repos with manifest evidence but
	// no registry evidence for the same ecosystem.
	row = s.pool.QueryRow(ctx, `
		SELECT COUNT(DISTINCT m.repo_id)
		FROM aveloxis_data.repo_distribution_manifest m
		LEFT JOIN aveloxis_data.repo_distribution d
		  ON d.repo_id = m.repo_id AND d.ecosystem = m.manifest_type
		WHERE d.distribution_id IS NULL`)
	if err := row.Scan(&out.ReposManifestNoEvidence); err != nil {
		return nil, fmt.Errorf("count orphans: %w", err)
	}

	// Per-ecosystem breakdown: distinct repos per ecosystem.
	rows, err := s.pool.Query(ctx, `
		SELECT ecosystem, COUNT(DISTINCT repo_id) AS repos
		FROM aveloxis_data.repo_distribution
		GROUP BY ecosystem
		ORDER BY repos DESC, ecosystem`)
	if err != nil {
		return nil, fmt.Errorf("per-ecosystem: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ec EcosystemCount
		if err := rows.Scan(&ec.Ecosystem, &ec.Repos); err != nil {
			return nil, fmt.Errorf("scan ecosystem: %w", err)
		}
		out.PerEcosystem = append(out.PerEcosystem, ec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return out, nil
}

// DistributionOrphan is a row in the --orphans listing: a repo
// declaring packaging intent (manifest present) without a
// corresponding registry row for the same ecosystem.
type DistributionOrphan struct {
	RepoSlug            string
	ManifestType        string
	ManifestPath        string
	PackageNameDeclared string
}

// ListDistributionOrphans returns repos with manifest evidence but
// no registry evidence for the manifest's declared ecosystem.
// limit <= 0 falls back to 200.
func (s *PostgresStore) ListDistributionOrphans(ctx context.Context, limit int) ([]DistributionOrphan, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.repo_owner || '/' || r.repo_name AS slug,
		       m.manifest_type, m.manifest_path,
		       COALESCE(m.package_name_declared, '')
		FROM aveloxis_data.repo_distribution_manifest m
		JOIN aveloxis_data.repos r USING (repo_id)
		LEFT JOIN aveloxis_data.repo_distribution d
		  ON d.repo_id = m.repo_id AND d.ecosystem = m.manifest_type
		WHERE d.distribution_id IS NULL
		ORDER BY slug, m.manifest_path
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("query orphans: %w", err)
	}
	defer rows.Close()
	var out []DistributionOrphan
	for rows.Next() {
		var o DistributionOrphan
		if err := rows.Scan(&o.RepoSlug, &o.ManifestType, &o.ManifestPath, &o.PackageNameDeclared); err != nil {
			return nil, fmt.Errorf("scan orphan: %w", err)
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// RepoDistributionDetail bundles per-repo registry + manifest
// evidence for the --repo drill-down view.
type RepoDistributionDetail struct {
	RepoSlug      string
	Distributions []DistributionRow
	Manifests     []ManifestRow
}

// DistributionRow is one repo_distribution row in operator-friendly shape.
type DistributionRow struct {
	Ecosystem    string
	PackageName  string
	VersionCount int
	Source       string
}

// ManifestRow is one repo_distribution_manifest row.
type ManifestRow struct {
	ManifestPath        string
	ManifestType        string
	PackageNameDeclared string
}

// StoredDeclaredName is a manifest's declared name as
// repo_distribution_manifest.package_name_declared holds it: the name as it
// was read, or no name when the name cannot be stored as it is (a zero
// byte, another control character, bytes that are not UTF-8:
// textclean.WouldChange). A name is never repaired: a cleaned name is one
// nobody declared. notStorable says the name was such a value.
//
// The ONE rule (SR-17), for the writer (MarkDistributionComplete) and for a
// reader that compares a name read elsewhere with a stored one (0.30.5, the
// analysis's comparison of declared names): two names are the same stored
// name exactly when this gives the same text for both.
func StoredDeclaredName(declared string) (stored string, notStorable bool) {
	if textclean.WouldChange(declared) {
		return "", true
	}
	return declared, false
}

// RepoDistributionManifests is what is STORED of the distribution worker
// for one repository: two columns of the repository's row and its manifest
// rows. They are handed out as they are stored. Nothing here says what they
// mean: 0.30.5's review found five states in which a value interpreted from
// them was false (a repository of a forge the worker does not list is
// stamped like one it listed; a stamp cleared for a new scan leaves the
// earlier scan's rows; a failure count can be set by hand), so a reader is
// given the facts and the writers, and no verdict.
type RepoDistributionManifests struct {
	// PlatformID is the repository's forge (repos.platform_id).
	PlatformID int
	// LastRunRecorded is whether repos.distribution_last_run holds a time
	// (is not NULL). Its writers: MarkDistributionComplete sets it at the
	// end of every scan that returned no error, whatever the scan listed
	// and whether or not the scanner lists the repository's forge at all;
	// RecordDistributionFailure sets it from the
	// DistributionMaxFailures-th failure in a row on; the operator's
	// statement at DistributionMaxFailures and two migrations (v0.24.1,
	// v0.25.0) set it back to NULL and leave the manifest rows.
	LastRunRecorded bool
	// FailedAttempts is repos.distribution_failed_attempts, a NULL read as
	// 0 (as the worker's own claim and failure record read it). Its
	// writers: RecordDistributionFailure adds one; MarkDistributionComplete
	// and the resets above set it to 0.
	FailedAttempts int
	// Rows are the repository's repo_distribution_manifest rows, in the
	// database's order of their paths: all of them (nothing here cuts the
	// list). MarkDistributionComplete, their one writer in this program,
	// replaces them with what its scan listed.
	Rows []ManifestRow
}

// GetRepoDistributionManifests reads the manifest rows the distribution
// worker stored for one repository, with the two columns of the
// repository's own row that the worker writes as it scans (0.30.5).
// Read-only, and ONE statement, so the columns and the rows are of one
// moment: a scan that completes while it runs is seen whole or not at all.
//
// An error is an error: a caller must not take it for "the worker holds no
// rows" (SR-5). A repository that is not in the repos table is an error too
// (pgx.ErrNoRows).
func (s *PostgresStore) GetRepoDistributionManifests(ctx context.Context, repoID int64) (*RepoDistributionManifests, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT r.platform_id, r.distribution_last_run IS NOT NULL, COALESCE(r.distribution_failed_attempts, 0),
		       m.manifest_path, m.manifest_type, COALESCE(m.package_name_declared, '')
		FROM aveloxis_data.repos r
		LEFT JOIN aveloxis_data.repo_distribution_manifest m ON m.repo_id = r.repo_id
		WHERE r.repo_id = $1
		ORDER BY m.manifest_path`, repoID)
	if err != nil {
		return nil, fmt.Errorf("query the repository's distribution manifests: %w", err)
	}
	defer rows.Close()
	var out *RepoDistributionManifests
	for rows.Next() {
		var (
			platformID, failed int
			stamped            bool
			path, typ          *string
			declared           string
		)
		if err := rows.Scan(&platformID, &stamped, &failed, &path, &typ, &declared); err != nil {
			return nil, fmt.Errorf("read the repository's distribution manifests: %w", err)
		}
		if out == nil {
			out = &RepoDistributionManifests{PlatformID: platformID, LastRunRecorded: stamped, FailedAttempts: failed}
		}
		// A repository with no manifest row is one line of the join, with
		// no manifest in it.
		if path != nil && typ != nil {
			out.Rows = append(out.Rows, ManifestRow{ManifestPath: *path, ManifestType: *typ, PackageNameDeclared: declared})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the repository's distribution manifests: %w", err)
	}
	if out == nil {
		return nil, fmt.Errorf("read the repository's distribution manifests: repository %d: %w", repoID, pgx.ErrNoRows)
	}
	return out, nil
}

// GetRepoDistribution returns every distribution + manifest row for
// the named repo (slug = "owner/name").
func (s *PostgresStore) GetRepoDistribution(ctx context.Context, slug string) (*RepoDistributionDetail, error) {
	out := &RepoDistributionDetail{RepoSlug: slug}

	// Find the repo by slug.
	var repoID int64
	row := s.pool.QueryRow(ctx, `
		SELECT repo_id FROM aveloxis_data.repos
		WHERE repo_owner || '/' || repo_name = $1`, slug)
	if err := row.Scan(&repoID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("repo %q not found in aveloxis_data.repos", slug)
		}
		return nil, fmt.Errorf("look up repo: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT ecosystem, package_name, COALESCE(version_count, 0), source
		FROM aveloxis_data.repo_distribution WHERE repo_id = $1
		ORDER BY source, ecosystem, package_name`, repoID)
	if err != nil {
		return nil, fmt.Errorf("query distributions: %w", err)
	}
	for rows.Next() {
		var d DistributionRow
		if err := rows.Scan(&d.Ecosystem, &d.PackageName, &d.VersionCount, &d.Source); err != nil {
			rows.Close()
			return nil, err
		}
		out.Distributions = append(out.Distributions, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read distributions: %w", err)
	}

	rows, err = s.pool.Query(ctx, `
		SELECT manifest_path, manifest_type, COALESCE(package_name_declared, '')
		FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1
		ORDER BY manifest_path`, repoID)
	if err != nil {
		return nil, fmt.Errorf("query manifests: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var m ManifestRow
		if err := rows.Scan(&m.ManifestPath, &m.ManifestType, &m.PackageNameDeclared); err != nil {
			return nil, err
		}
		out.Manifests = append(out.Manifests, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read manifests: %w", err)
	}
	return out, nil
}
