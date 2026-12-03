// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// UpdateRepoMetadata writes description, primary_language, languages,
// the archived flag and fork lineage to the repos table for a single
// repo: the COLLECTION writer of those columns (Phase 0 and the startup
// backfill). It is distinct from UpsertRepo, the identity writer, whose
// conflict arm leaves description, primary_language and the archived flag
// alone since v0.29.68 (worklist follow-up 8) and only fills an empty
// forked_from (v0.27.78); owner and name are UpsertRepo's and the rename
// path's.
//
// languages is serialized to JSONB. nil/empty map writes '{}' so the
// row column never holds NULL — analytics queries can rely on
// jsonb_each over the column without NULL guards.
//
// COALESCE semantics:
//   - description: written unconditionally (description CAN change as
//     a repo's tagline evolves; staged collector runs every cycle)
//   - primary_language: written unconditionally (same reasoning;
//     dominant language shifts as code is added/removed)
//   - languages: written unconditionally (full breakdown is point-in-time)
//
// This is intentionally NOT a "fill-empty-only" UPDATE — operators want
// the displayed data to reflect the API's current state.
//
// v0.23.0; v0.27.78 adds forkedFrom (callers pass
// model.RepoInfo.ForkedFrom() — the single source of the stored
// representation). Written unconditionally like the other fields:
// the forge's current statement of fork lineage is the truth, and a
// repo detaching from its upstream honestly clears the column.
//
// v0.27.102 adds platformRepoID (model.RepoInfo.PlatformRepoID — the
// forge's numeric repository identity, the rename-proof key UpsertRepo
// dedups on). Written PREFER-NONEMPTY, unlike the fields above: the ID
// never changes for a given repo, and a transport that didn't provide
// it must never clear a captured value. This is the fleet backfill —
// every repo's next Phase 0 cycle fills its platform_repo_id.
//
// v0.27.104 adds createdAt (FILL-EMPTY-ONLY — a repository's creation
// date is an immutable fact; repos.created_at was 0% populated) and
// updatedAt (prefer-new, nil-safe — the forge's last-updated timestamp,
// also 0% populated). Zero time.Time values are nil-safe no-ops.
// private (0.29.140) is the forge's visibility of the repository as Phase 0 saw
// it; it travels with a forge-ID change this call records (an adoption
// resurrects a gone-stamped repository only for a public re-creation).
//
// It gates on the schema stamp before its first write (RequireMigrated;
// Copilot PR #252, fifteenth review): the non-migrating backfill-repo-metadata
// and collect reach it, and on a database behind the binary it committed the
// metadata and then failed to record a forge-ID change on the missing
// observed_private column — a refresh counted as done without the identity
// record. serve's verified store pays one atomic load.
func (s *PostgresStore) UpdateRepoMetadata(ctx context.Context, repoID int64, description, primaryLanguage string, languages map[string]int, archived bool, forkedFrom, platformRepoID string, createdAt, updatedAt time.Time, private bool) error {
	if err := s.RequireMigrated(ctx); err != nil {
		return err
	}
	langJSON := []byte("{}")
	if len(languages) > 0 {
		b, err := json.Marshal(languages)
		if err != nil {
			return err
		}
		langJSON = b
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		var storedForgeID string
		err := s.pool.QueryRow(ctx, `
			UPDATE aveloxis_data.repos
			SET repo_description = $2,
			    primary_language = $3,
			    languages        = $4::jsonb,
			    -- v0.27.50: propagate the forge's archived status so
			    -- repos.repo_archived stops disagreeing with the
			    -- accurate repo_info.status (17,665 forge-archived
			    -- repos had the flag false). Both directions: an
			    -- un-archived repo flips back to false. prelim's
			    -- dead-repo SidelineRepo path is unaffected — those
			    -- repos are dequeued and never reach Phase 0.
			    repo_archived    = $5,
			    -- v0.27.78: fork lineage from the forge (upstream
			    -- owner/name, model.UnknownForkParent for a fork with
			    -- a deleted upstream, '' for a non-fork). The showcase
			    -- fork filter and future GUI fork badges read this.
			    forked_from      = $6,
			    -- v0.27.117: forge numeric ID backfill — FILL-EMPTY-ONLY
			    -- (prefer the STORED value). The ID never changes for a
			    -- given repo; a DIFFERENT incoming ID means an upstream
			    -- delete-and-recreate under the same URL, and this
			    -- "backfill" overwriting the stored value would erase the
			    -- exact mismatch signal SetPlatformRepoIDIfEmptySeen surfaces.
			    -- The RETURNING below makes Phase 0 the fleet-wide
			    -- detector instead.
			    platform_repo_id = COALESCE(NULLIF(repos.platform_repo_id, ''), $7),
			    -- v0.27.104: creation date is immutable — fill-empty-only;
			    -- updated_at refreshes from the forge (nil-safe).
			    created_at = COALESCE(repos.created_at, $8),
			    -- 0.29.123 (round 1 finding 1): created_at is the last arm
			    -- of every chart's first-activity floor, and the metadata
			    -- backfill fills it outside any job — stamp the cache state
			    -- when this statement fills it, never otherwise.
			    data_changed_at = CASE WHEN repos.created_at IS NULL AND $8::timestamptz IS NOT NULL THEN NOW() ELSE repos.data_changed_at END,
			    -- v0.27.122: GREATEST (see UpsertRepo) — an out-of-order
			    -- older response must not regress the forge timestamp.
			    updated_at = GREATEST(COALESCE($9, repos.updated_at), COALESCE(repos.updated_at, $9)),
			    data_collection_date = NOW()
			WHERE repo_id = $1
			RETURNING COALESCE(platform_repo_id, '')`,
			repoID, description, primaryLanguage, langJSON, archived, forkedFrom, platformRepoID,
			NullTime(createdAt), NullTime(updatedAt)).Scan(&storedForgeID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// v0.27.117 (Copilot round 11, active): identity-conflict
		// detection on the Phase 0 path — fires within one collection
		// cycle for every affected repo, fleet-wide. OBSERVATION-ONLY
		// (the house never-auto-mutate rule); same message class as
		// SetPlatformRepoIDIfEmptySeen's scan-time detector.
		if storedForgeID != "" && platformRepoID != "" && storedForgeID != platformRepoID {
			s.logger.Error(forgeIDMismatchMsg,
				"repo_id", repoID, "stored_forge_id", storedForgeID, "observed_forge_id", platformRepoID,
				"remediation", forgeIDMismatchRemediation)
			// Recorded like the org scan's detector (PR #212 review: a repo
			// reached only by Phase 0 never reached the Adopt list). Still
			// observation-only: the stored ID is untouched.
			if rerr := s.recordForgeIDObservation(ctx, repoID, storedForgeID, platformRepoID, createdAt, private); rerr != nil {
				if errors.Is(rerr, context.Canceled) {
					return rerr
				}
				s.logger.Error("recording the forge-ID change failed — the next Phase 0 pass records it", "repo_id", repoID, "error", rerr)
			}
		}
		return nil
	})
}

// ReposNeedingMetadataBackfill returns repo IDs whose description AND
// primary_language are both empty. Used by the startup backfill task.
// Capped at `limit` to avoid pulling 100K rows into memory; the caller
// pages with a keyset cursor, passing the highest repo_id it has seen as
// afterRepoID (0 to start). v0.29.56: a plain LIMIT re-served every repo
// whose fetch had failed, because nothing is stamped on failure — the
// re-fetched cohort grew page by page (197 → 238 → 279 in two hours of the
// 2026-09-17 log), each repo costing an API call and a second of pacing on
// every later page. The cursor drains the candidate set monotonically;
// failures are retried on the next restart.
//
// v0.29.69 (worklist 69): rows the backfill got an answer for within
// cooldown are left out (metadata_backfill_attempted_at, stamped by
// MarkMetadataBackfillAttempted). Without it a repo whose forge answer
// really is empty was written back empty and stayed a candidate forever, and
// a 404 was retried forever: production re-fetched the same ~5,600 repos at
// every serve start (3-4 h each), 546 of 594 failures the same 404s. The
// caller passes the collection recollect interval
// (collection.days_until_recollect): Phase 0 of every collection cycle
// already refreshes a queued repo's metadata on that cadence
// (StagedCollector's UpdateRepoMetadata), so the backfill asking sooner
// learns nothing a collection would not. A NULL stamp (never answered) is a
// candidate; a stamp exactly cooldown old is a candidate again (<=).
//
// Filters archived repos out — archived projects' descriptions rarely
// matter and we don't want to spend API budget on them. Operators can
// remove the filter manually if needed.
//
// v0.23.0.
func (s *PostgresStore) ReposNeedingMetadataBackfill(ctx context.Context, afterRepoID int64, limit int, cooldown time.Duration) ([]RepoMetadataBackfillTarget, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT repo_id, repo_owner, repo_name, platform_id, repo_git
		FROM aveloxis_data.repos
		WHERE repo_id > $1
		  -- Only the API-backed platforms, as GetReposForMetadataRefresh
		  -- below has always done: generic git (3) has nothing to ask, so
		  -- the scheduler skips such a row WITHOUT stamping either field
		  -- and it stays a candidate — re-read and re-counted as a failure
		  -- on every restart (v0.29.57).
		  AND platform_id IN (1, 2)
		  AND COALESCE(repo_description, '') = ''
		  AND COALESCE(primary_language, '') = ''
		  AND COALESCE(repo_archived, FALSE) = FALSE
		  AND COALESCE(repo_owner, '') != ''
		  AND COALESCE(repo_name, '') != ''
		  AND (metadata_backfill_attempted_at IS NULL
		       OR metadata_backfill_attempted_at <= NOW() - make_interval(secs => $3))
		ORDER BY repo_id
		LIMIT $2`, afterRepoID, limit, cooldown.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepoMetadataBackfillTarget
	for rows.Next() {
		var t RepoMetadataBackfillTarget
		if err := rows.Scan(&t.RepoID, &t.Owner, &t.Name, &t.PlatformID, &t.GitURL); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// MarkMetadataBackfillAttempted stamps repos.metadata_backfill_attempted_at
// with the current time: the startup backfill asked the forge about this
// repo and got an answer (metadata written, an honestly empty description
// and language written back, or an error platform.IsDefinitiveAnswer
// accepts, such as a 404/gone), so
// ReposNeedingMetadataBackfill leaves the row alone until its cooldown has
// passed. The caller decides what counts as an answer; this only stamps.
// v0.29.69 (worklist 69).
func (s *PostgresStore) MarkMetadataBackfillAttempted(ctx context.Context, repoID int64) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			UPDATE aveloxis_data.repos
			SET metadata_backfill_attempted_at = NOW()
			WHERE repo_id = $1`, repoID)
		return err
	})
}

// RepoMetadataBackfillTarget is one row from ReposNeedingMetadataBackfill.
type RepoMetadataBackfillTarget struct {
	RepoID     int64
	Owner      string
	Name       string
	PlatformID int16
	// GitURL is repo_git: the host guard (platform.GitLabRepoHostCheck,
	// summary/77) asks a GitLab repository's host before its forge is.
	GitURL string
}

// GetReposForMetadataRefresh pages the WHOLE forge-backed fleet
// (GitHub + GitLab; generic git has no API to ask) by repo_id keyset
// for the operator-driven `aveloxis backfill-repo-metadata` sweep.
// Unlike ReposNeedingMetadataBackfill this does NOT filter on empty
// fields — the sweep's point is refreshing values that cannot be
// distinguished from absent (forked_from = "" means both "not a fork"
// and "never checked"), so every repo gets one visit. Archived repos
// are INCLUDED: they appear in public collections and their fork
// status matters there.
//
// v0.27.79.
func (s *PostgresStore) GetReposForMetadataRefresh(ctx context.Context, afterRepoID int64, limit int) ([]RepoMetadataBackfillTarget, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, `
		SELECT repo_id, repo_owner, repo_name, platform_id, repo_git
		FROM aveloxis_data.repos
		WHERE repo_id > $1
		  AND platform_id IN (1, 2)
		  AND COALESCE(repo_owner, '') != ''
		  AND COALESCE(repo_name, '') != ''
		ORDER BY repo_id
		LIMIT $2`, afterRepoID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RepoMetadataBackfillTarget
	for rows.Next() {
		var t RepoMetadataBackfillTarget
		if err := rows.Scan(&t.RepoID, &t.Owner, &t.Name, &t.PlatformID, &t.GitURL); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
