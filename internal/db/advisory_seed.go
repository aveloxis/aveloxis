// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The migrate's part of the advisory store (0.29.237; summary/70, 5.1):
// the lookup index on the findings' advisory identifier, the seed of the
// store from the copies every finding carries, and the foreign key that
// makes a finding without an advisory impossible.
//
// Order, and why: the index first (the seed's windows and the key both
// read it); the seed; an orphan pass (a finding written by a running serve
// since its window was seeded); the key, NOT VALID, from which moment the
// database rejects a new orphan; the orphan pass again; VALIDATE, which
// cannot then fail.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
)

// advisorySeedWindowRows is how many finding rows one seed window covers.
// A window never splits an advisory (its upper bound is an identifier and
// is inclusive), so the best-known-value rule is applied whole.
const advisorySeedWindowRows = 10000

// advisoryFindingsFK is the foreign key from a finding to its advisory.
const advisoryFindingsFK = "fk_repo_deps_vulnerabilities_advisory"

// advisoryCopyVariantSQL is the displayed form of ONE finding's copy (row
// alias v), with the keys and types of advisoryVariantSQL, so that a copy
// can be compared with a stored advisory's form and with its history.
const advisoryCopyVariantSQL = `jsonb_build_object(
		'source', COALESCE(v.source, ''), 'cve_id', COALESCE(v.cve_id, ''), 'severity', COALESCE(NULLIF(v.severity, ''), 'UNKNOWN'),
		'cvss_score', COALESCE(v.cvss_score, 0)::double precision, 'cvss_vector', COALESCE(v.cvss_vector, ''),
		'summary', COALESCE(v.summary, ''), 'details', COALESCE(v.details, ''),
		'references', COALESCE(v.vuln_references, '[]'::jsonb),
		'aliases', to_jsonb(COALESCE(v.aliases, '{}'::text[])))`

// advisoryCopyHasContentSQL says whether a finding's copy carries anything
// (row alias v), by the writer's own emptiness rule: an empty string,
// severity UNKNOWN, score 0, an empty array or list, NULL.
const advisoryCopyHasContentSQL = `(COALESCE(v.cve_id, '') <> '' OR COALESCE(v.severity, '') NOT IN ('', 'UNKNOWN')
		OR COALESCE(v.cvss_score, 0) > 0 OR COALESCE(v.cvss_vector, '') <> '' OR COALESCE(v.summary, '') <> ''
		OR COALESCE(v.details, '') <> '' OR COALESCE(array_length(v.aliases, 1), 0) > 0
		OR (v.vuln_references IS NOT NULL AND v.vuln_references <> '[]'::jsonb))`

// advisorySeedBestCopyOrderSQL orders one advisory's copies (row alias v)
// so that the first is the copy the seed takes the un-voted columns from:
// the copy with the most filled columns (a failed detail fetch leaves a
// copy with none), and among equals the most recently seen. The seed's
// advisory statement and its alias statement both use it, so a seeded
// advisory's aliases are those of the copy its text came from.
const advisorySeedBestCopyOrderSQL = `v.vuln_id,
		((COALESCE(v.summary, '') <> '')::int + (COALESCE(v.details, '') <> '')::int + (COALESCE(v.cvss_vector, '') <> '')::int
		 + (COALESCE(array_length(v.aliases, 1), 0) > 0)::int
		 + (v.vuln_references IS NOT NULL AND v.vuln_references <> '[]'::jsonb)::int) DESC,
		v.last_seen_at DESC NULLS LAST, v.vuln_id_seq DESC`

// The seed's advisory statement, in three pieces around its row source (a
// sub-select of finding rows, which appears twice). It inserts one advisory
// per identifier in the source rows, state 'seeded', and never touches an
// advisory that exists.
//
// Its values are the best-known across the identifier's copies, by a
// FROZEN copy of the rule the package views used when this release was
// written: the CVE is the greatest non-empty one, the severity the
// highest-ranked label, the score the greatest. The columns that rule never
// voted on (source, vector, summary, details, references) come from one
// copy, the first by advisorySeedBestCopyOrderSQL. Whatever copy a value
// came from, every distinct copy is recorded whole by the variants
// statement below, so nothing a finding displayed is lost.
//
// The best copy is found by a sort (DISTINCT ON), not by aggregating the
// copies' text into arrays: one advisory can have a hundred thousand
// copies of two kilobytes each, and a sort spills to disk where an
// aggregate does not.
//
// malicious is decided here as the store's own writers decide it (the
// identifier or an alias is a MAL- record); a database-tier test holds the
// two equal. Without it the fleet's malware findings would have no flag
// until the drain reached them.
const seedAdvisoriesHeadSQL = `
	INSERT INTO aveloxis_data.advisories
		(vuln_id, fill_state, source, cve_id, severity, cvss_score, cvss_vector, summary, details, vuln_references, malicious)
	SELECT g.vuln_id, 'seeded', r.source, g.cve_id,
	       CASE g.sev_rank WHEN 4 THEN 'CRITICAL' WHEN 3 THEN 'HIGH' WHEN 2 THEN 'MEDIUM' WHEN 1 THEN 'LOW' ELSE 'UNKNOWN' END,
	       g.cvss_score, r.cvss_vector, r.summary, r.details, r.refs,
	       (g.vuln_id LIKE 'MAL-%' OR EXISTS (SELECT 1 FROM unnest(r.aliases) AS mal(alias) WHERE mal.alias LIKE 'MAL-%'))
	FROM (
		SELECT v.vuln_id,
		       COALESCE(MAX(v.cve_id), '') AS cve_id,
		       MAX(CASE upper(COALESCE(v.severity, '')) WHEN 'CRITICAL' THEN 4 WHEN 'HIGH' THEN 3 WHEN 'MEDIUM' THEN 2 WHEN 'MODERATE' THEN 2 WHEN 'LOW' THEN 1 ELSE 0 END) AS sev_rank,
		       COALESCE(MAX(v.cvss_score), 0)::double precision AS cvss_score
		FROM `

const seedAdvisoriesMidSQL = ` AS v
		GROUP BY v.vuln_id
	) AS g
	JOIN (
		SELECT DISTINCT ON (v.vuln_id) v.vuln_id,
		       COALESCE(v.source, '') AS source, COALESCE(v.cvss_vector, '') AS cvss_vector,
		       COALESCE(v.summary, '') AS summary, COALESCE(v.details, '') AS details,
		       COALESCE(v.vuln_references, '[]'::jsonb) AS refs, COALESCE(v.aliases, '{}'::text[]) AS aliases
		FROM `

const seedAdvisoriesTailSQL = ` AS v
		ORDER BY ` + advisorySeedBestCopyOrderSQL + `
	) AS r ON r.vuln_id = g.vuln_id
	ON CONFLICT (vuln_id) DO NOTHING`

// seedAdvisoryAliasesHeadSQL gives a seeded advisory the aliases of the
// copy its row was seeded from, in that copy's order. Only for an advisory
// that is still 'seeded' and has no alias yet: a fetched record's aliases
// are never touched.
const seedAdvisoryAliasesHeadSQL = `
	INSERT INTO aveloxis_data.advisory_aliases (vuln_id, alias, ordinal)
	SELECT b.vuln_id, u.alias, MIN(u.ord)::int
	FROM (
		SELECT DISTINCT ON (v.vuln_id) v.vuln_id, COALESCE(v.aliases, '{}'::text[]) AS aliases
		FROM `

const seedAdvisoryAliasesTailSQL = ` AS v
		ORDER BY ` + advisorySeedBestCopyOrderSQL + `
	) AS b
	JOIN aveloxis_data.advisories a ON a.vuln_id = b.vuln_id AND a.fill_state = 'seeded'
	CROSS JOIN LATERAL unnest(b.aliases) WITH ORDINALITY AS u(alias, ord)
	WHERE u.alias <> '' AND u.alias <> b.vuln_id
	  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.advisory_aliases x WHERE x.vuln_id = b.vuln_id)
	GROUP BY b.vuln_id, u.alias
	ON CONFLICT (vuln_id, alias) DO NOTHING`

// seedAdvisoryVariantsHeadSQL records every distinct copy of an advisory
// that carries anything, as a history variant. The proof for dropping the
// copies (data-verify) explains a copy that differs from the store by
// finding it here.
const seedAdvisoryVariantsHeadSQL = `
	INSERT INTO aveloxis_data.advisory_history (vuln_id, variant, variant_digest)
	SELECT d.vuln_id, d.variant, md5(d.variant::text)
	FROM (
		SELECT DISTINCT v.vuln_id, ` + advisoryCopyVariantSQL + ` AS variant
		FROM `

const seedAdvisoryVariantsTailSQL = ` AS v
		WHERE ` + advisoryCopyHasContentSQL + `
	) AS d
	WHERE EXISTS (SELECT 1 FROM aveloxis_data.advisories a WHERE a.vuln_id = d.vuln_id)
	ON CONFLICT (vuln_id, variant_digest) DO NOTHING`

// The two row sources of the seed's statements.
const (
	// advisorySeedWindowSourceSQL: the findings of one window, ($1, $2] over
	// the identifier; $2 NULL is "to the end".
	advisorySeedWindowSourceSQL = `(SELECT * FROM aveloxis_data.repo_deps_vulnerabilities w
		WHERE w.vuln_id > $1 AND ($2::text IS NULL OR w.vuln_id <= $2))`
	// advisoryOrphanSourceSQL: every finding whose advisory the store does
	// not hold.
	advisoryOrphanSourceSQL = `(SELECT * FROM aveloxis_data.repo_deps_vulnerabilities w
		WHERE NOT EXISTS (SELECT 1 FROM aveloxis_data.advisories a WHERE a.vuln_id = w.vuln_id))`
	// advisoryOrphanSeededSourceSQL: the findings of the advisories the
	// orphan pass has just inserted, $1 (a text array).
	advisoryOrphanSeededSourceSQL = `(SELECT * FROM aveloxis_data.repo_deps_vulnerabilities w
		WHERE w.vuln_id = ANY($1::text[]))`
)

const (
	seedAdvisoriesWindowSQL      = seedAdvisoriesHeadSQL + advisorySeedWindowSourceSQL + seedAdvisoriesMidSQL + advisorySeedWindowSourceSQL + seedAdvisoriesTailSQL
	seedAdvisoryAliasesWindowSQL = seedAdvisoryAliasesHeadSQL + advisorySeedWindowSourceSQL + seedAdvisoryAliasesTailSQL
	seedAdvisoryVariantWindowSQL = seedAdvisoryVariantsHeadSQL + advisorySeedWindowSourceSQL + seedAdvisoryVariantsTailSQL
	seedAdvisoriesOrphanSQL      = seedAdvisoriesHeadSQL + advisoryOrphanSourceSQL + seedAdvisoriesMidSQL + advisoryOrphanSourceSQL + seedAdvisoriesTailSQL
	seedAdvisoryAliasesOrphanSQL = seedAdvisoryAliasesHeadSQL + advisoryOrphanSeededSourceSQL + seedAdvisoryAliasesTailSQL
)

// advisorySeedNextBoundSQL finds a window's upper bound: the identifier of
// the finding advisorySeedWindowRows rows after $1 in identifier order. No
// row means the window runs to the end.
const advisorySeedNextBoundSQL = `
	SELECT vuln_id FROM aveloxis_data.repo_deps_vulnerabilities
	WHERE vuln_id > $1 ORDER BY vuln_id OFFSET $2 LIMIT 1`

// ensureAdvisoryFindingsIndex builds the lookup index on the findings'
// advisory identifier, CONCURRENTLY and not in schema.sql (SR-2: the
// findings table is fleet-scale). It is also the foreign key's child index.
func ensureAdvisoryFindingsIndex(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_deps_vulns_vuln_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_deps_vulns_vuln_id
		 ON aveloxis_data.repo_deps_vulnerabilities (vuln_id)`)
}

// seedAdvisoryStoreStep is the ledgered seed, as a migrate step.
func seedAdvisoryStoreStep(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	if err := seedAdvisoriesFromFindings(ctx, pg, logger, advisorySeedWindowRows); err != nil {
		logger.Error("schema migration error", "step", "seed the advisory store", "error", err)
		*errs = append(*errs, fmt.Errorf("seed the advisory store: %w", err))
	}
}

// ensureAdvisoryForeignKey adds the findings' foreign key to the advisory
// store and validates it, with an orphan pass on each side of the add. All
// of it runs only until the key is validated, so a later migrate pays for
// none of it.
func ensureAdvisoryForeignKey(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	validated, exists, err := advisoryFindingsFKState(ctx, pg)
	if err != nil {
		logger.Error("schema migration error", "step", "advisory foreign key: read its state", "error", err)
		*errs = append(*errs, fmt.Errorf("advisory foreign key: reading its state: %w", err))
		return
	}
	if validated {
		return
	}
	if err := seedOrphanAdvisories(ctx, pg, logger, "before the foreign key"); err != nil {
		*errs = append(*errs, err)
		return
	}
	if !exists {
		// NOT VALID: existing rows are not checked here (the second pass
		// and VALIDATE do that), new rows are. DEFERRABLE INITIALLY
		// DEFERRED like every key of the schema.
		before := len(*errs)
		execMigrationStep(ctx, pg, logger, errs, "add "+advisoryFindingsFK+" (not valid)",
			`ALTER TABLE aveloxis_data.repo_deps_vulnerabilities
			 ADD CONSTRAINT `+advisoryFindingsFK+` FOREIGN KEY (vuln_id)
			 REFERENCES aveloxis_data.advisories(vuln_id) DEFERRABLE INITIALLY DEFERRED NOT VALID`)
		if len(*errs) > before {
			return
		}
	}
	if err := seedOrphanAdvisories(ctx, pg, logger, "after the foreign key"); err != nil {
		*errs = append(*errs, err)
		return
	}
	execMigrationStep(ctx, pg, logger, errs, "validate "+advisoryFindingsFK,
		`ALTER TABLE aveloxis_data.repo_deps_vulnerabilities VALIDATE CONSTRAINT `+advisoryFindingsFK)
}

// advisoryFindingsFKState reports whether the findings' foreign key to the
// advisory store exists and whether it is validated. A read error is an
// error, never "absent" (SR-5).
func advisoryFindingsFKState(ctx context.Context, pg *PostgresStore) (validated, exists bool, err error) {
	err = pg.pool.QueryRow(ctx, `
		SELECT c.convalidated FROM pg_constraint c
		WHERE c.conname = $1 AND c.conrelid = 'aveloxis_data.repo_deps_vulnerabilities'::regclass`,
		advisoryFindingsFK).Scan(&validated)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	return validated, true, nil
}

// seedAdvisoriesFromFindings walks the findings in windows over the
// advisory identifier and seeds the store from their copies.
func seedAdvisoriesFromFindings(ctx context.Context, pg *PostgresStore, logger *slog.Logger, windowRows int) error {
	var (
		lo                         string
		advisories, variants, wins int64
	)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var hi *string
		var bound string
		err := pg.pool.QueryRow(ctx, advisorySeedNextBoundSQL, lo, windowRows-1).Scan(&bound)
		switch {
		case err == nil:
			hi = &bound
		case errors.Is(err, pgx.ErrNoRows):
			// The last window: to the end.
		default:
			return fmt.Errorf("finding the window after %q: %w", lo, err)
		}
		err = retryOnDeadlock(ctx, logger, "seed the advisory store", func() error {
			tx, err := pg.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			tag, err := tx.Exec(ctx, seedAdvisoriesWindowSQL, lo, hi)
			if err != nil {
				return err
			}
			n := tag.RowsAffected()
			if _, err := tx.Exec(ctx, seedAdvisoryAliasesWindowSQL, lo, hi); err != nil {
				return err
			}
			tag, err = tx.Exec(ctx, seedAdvisoryVariantWindowSQL, lo, hi)
			if err != nil {
				return err
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			advisories += n
			variants += tag.RowsAffected()
			return nil
		})
		if err != nil {
			return fmt.Errorf("window after %q: %w", lo, err)
		}
		wins++
		if hi == nil {
			break
		}
		lo = *hi
	}
	logger.Info("advisory store seeded from the finding copies",
		"windows", wins, "advisories", advisories, "history_variants", variants)
	return nil
}

// seedOrphanAdvisories inserts an advisory, by the seed's rule, for every
// finding that has none.
func seedOrphanAdvisories(ctx context.Context, pg *PostgresStore, logger *slog.Logger, when string) error {
	label := "advisory orphan pass " + when
	var n int64
	err := retryOnDeadlock(ctx, logger, label, func() error {
		tx, err := pg.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		rows, err := tx.Query(ctx, seedAdvisoriesOrphanSQL+` RETURNING vuln_id`)
		if err != nil {
			return err
		}
		inserted, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		if len(inserted) > 0 {
			if _, err := tx.Exec(ctx, seedAdvisoryAliasesOrphanSQL, inserted); err != nil {
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		n = int64(len(inserted))
		return nil
	})
	if err != nil {
		logger.Error("schema migration error", "step", label, "error", err)
		return fmt.Errorf("%s: %w", label, err)
	}
	if n > 0 {
		logger.Info("advisories inserted for findings that had none", "pass", when, "advisories", n)
	}
	return nil
}
