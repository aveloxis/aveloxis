// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// Repositories declaring a package (0.29.253; summary/70, 8.5): the count,
// per package key, of repositories whose inventory names the package,
// whether or not it has an advisory. It counts direct declarations only
// (the inventory is the manifests), so a package reached only through
// lockfiles has 0 here beside its repositories with findings.
//
// The third supply-chain view, explorer_package_usage, holds one row per
// package key with the count. The plan described one row per key and
// repository and named this shape as its fallback, to be chosen by a
// measurement on production of the fleet list with the usage join. That
// measurement cannot be run from a development machine, so the smaller
// shape is the one built: the list joins one row per package, never a
// row per package and repository. Its cost is NOT known by construction
// (this comment said so until review round 1 measured otherwise): what
// holds the plans is TestTheFleetPackageStatementsDoNotMaterializeTheViews,
// and a list page with an ecosystem filter still reads this view whole
// (it has no index on ecosystem).
//
// A cohort's answer and the fleet's fallback run the same body live over
// the inventory, as the other two views do. The view is independent of the
// other two and joined to them at read time: no view is defined over
// another.

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

// packageUsageBodySQL is the view's body. %s is the repo filter. A
// declaration whose key could not be computed is left out. ecosystem is
// the inventory's own spelling of the package manager, which is the
// spelling the findings table stores (a finding's ecosystem is its
// dependency's package manager), so a declared-only row is selected by the
// ecosystem filter and the profile route as the others are.
const packageUsageBodySQL = `
	SELECT d.package_key, MIN(d.package_manager) AS ecosystem, COUNT(DISTINCT d.repo_id)::int AS repos_declaring
	  FROM aveloxis_data.repo_deps_libyear d
	 WHERE d.package_key IS NOT NULL AND d.package_key <> '' AND COALESCE(d.package_manager, '') <> ''%s
	 GROUP BY d.package_key`

const usageCohortFilter = " AND d.repo_id = ANY($1)"

// PackageUsageMatviewSQL is the body of explorer_package_usage.
func PackageUsageMatviewSQL() string { return fmt.Sprintf(packageUsageBodySQL, "") }

// supplyChainUsageKeyedMarker says the fleet's views were built or
// refreshed after the package keys of the findings and the inventory were
// all filled, so a view row can be matched to its declarations. Until it
// is set the fleet list is in the window: "declaring" is not known and no
// row comes from the usage view.
const supplyChainUsageKeyedMarker = "supply-chain-usage-keyed"

// packageKeysFilledForUsage reports whether the fills of the two tables
// the declaring count joins have run to their end. A lookup error is an
// error, never "not filled" (SR-5).
func (s *PostgresStore) packageKeysFilledForUsage(ctx context.Context) (bool, error) {
	for _, table := range []PackageKeyFillTable{PackageKeyFillInventory, PackageKeyFillFindings} {
		p, err := s.GetPackageKeyFillProgress(ctx, table)
		if err != nil {
			return false, err
		}
		if !p.Complete {
			return false, nil
		}
	}
	return true, nil
}

// fleetUsageKeyed reads the fleet views' mark.
func (s *PostgresStore) fleetUsageKeyed(ctx context.Context) (bool, error) {
	var keyed bool
	err := s.pool.QueryRow(ctx, `SELECT completed_at IS NOT NULL FROM aveloxis_ops.program_markers WHERE marker = $1`,
		supplyChainUsageKeyedMarker).Scan(&keyed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return keyed, err
}

// SupplyChainViewsKeyed reports the fleet views' mark, for the scheduler:
// when the key fills are complete and the views are not keyed, it asks
// for a refresh.
func (s *PostgresStore) SupplyChainViewsKeyed(ctx context.Context) (bool, error) {
	return s.fleetUsageKeyed(ctx)
}

// setFleetUsageKeyed writes the mark after every view was built or
// refreshed without error: set when the keys were all filled BEFORE that
// began, cleared when they were not (a view rebuilt before the fills
// finished holds rows with no key, so an earlier mark no longer holds).
//
// Two refreshes can race (review round 1, C6, declined): an `aveloxis
// refresh-views` from the CLI that read the fills as incomplete, finishing
// after serve's refresh that read them complete, writes false last and
// leaves the mark unset over views that are in fact keyed. That is the safe
// side: an unset mark reads "not known" (the declaring counts are not
// matched to the views), serve's next start finds the fills complete and
// the mark unset and asks for a refresh, and any later refresh that reads
// the fills complete sets it. A lock held from the read of the fills
// through this write would serialise two builds of hours for that gap.
func (s *PostgresStore) setFleetUsageKeyed(ctx context.Context, keyed bool) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.program_markers AS m (marker, completed_at) VALUES ($1, CASE WHEN $2 THEN NOW() END)
			ON CONFLICT (marker) DO UPDATE SET completed_at = EXCLUDED.completed_at, updated_at = NOW()
			-- Written only when the state CHANGES. Every migrate and every
			-- refresh comes through here, and a second migrate must leave
			-- the database as the first did (the snapshot data test of
			-- 0.29.273 found this row's time moving on a rerun).
			WHERE (m.completed_at IS NOT NULL) IS DISTINCT FROM $2::boolean`,
			supplyChainUsageKeyedMarker, keyed)
		return err
	})
}

// exposureColumns are the columns of a package row, as the exposure body
// and its view produce them, in order, each with the value a declared-only
// row has: the ecosystem and the name from the usage row, 0 for a count,
// NULL where the package has no figure, the empty string for a text.
var exposureColumns = []struct{ name, declaredOnly string }{
	{"ecosystem", "u.ecosystem"},
	{"package_name", "substring(u.package_key FROM position('|' IN u.package_key) + 1)"},
	{"cohort_repos", "0"}, {"repos_unresolved", "0"}, {"findings", "0"}, {"findings_unresolved", "0"},
	{"pct_unresolved", "NULL"}, {"pct_transitive", "NULL"}, {"median_days_open", "NULL"}, {"max_cvss", "NULL"},
	{"worst_severity", "NULL"}, {"n_advisories", "0"},
	{"distinct_versions_in_use", "0"}, {"repos_with_known_versions", "0"}, {"modal_version", "''"}, {"modal_version_share_pct", "NULL"},
	{"lead_advisory", "''"}, {"lead_cve", "''"}, {"lead_severity", "''"}, {"lead_fixed_version", "''"}, {"lead_advisory_repos", "0"},
	{"closed_with_reason", "0"},
	{"malicious_repos", "0"}, {"malicious_repos_undetermined", "0"}, {"exploited_repos", "0"}, {"exploited_repos_undetermined", "0"},
	{"top_probability", "NULL"}, {"top_probability_percentile", "NULL"}, {"top_probability_date", "NULL"}, {"top_probability_cve", "''"},
	{"exposed_in_use", "0"}, {"exposed_lowest_allowed", "0"}, {"exposed_floating_ref", "0"}, {"exposed_not_classified", "0"},
	{"urgent_advisory", "''"}, {"urgent_tier", "''"}, {"urgent_cve", "''"}, {"urgent_severity", "''"}, {"urgent_fixed_version", "''"},
	{"urgent_advisory_repos", "0"},
	{"urgent_published_at", "NULL"}, {"urgent_first_detected", "NULL"}, {"lead_published_at", "NULL"}, {"lead_first_detected", "NULL"},
	{"package_key", "u.package_key"},
}

func exposureColumnList(prefix string, declaredOnly bool) string {
	parts := make([]string, 0, len(exposureColumns))
	for _, c := range exposureColumns {
		if declaredOnly {
			parts = append(parts, c.declaredOnly)
		} else {
			parts = append(parts, prefix+c.name)
		}
	}
	return strings.Join(parts, ", ")
}

// declaredOnlyNameSQL is a declared-only row's package name: the folded
// name, which is the part of its key after the first '|'.
const declaredOnlyNameSQL = `substring(u.package_key FROM position('|' IN u.package_key) + 1)`

// declaringOfSQL is the declaring count of an exposure row x joined to a
// usage row u: not known for a finding row that could not be keyed; 0 for
// a keyed one with no declaration (reached through a lockfile).
const declaringOfSQL = `CASE WHEN x.package_key = '' THEN NULL ELSE COALESCE(u.repos_declaring, 0) END AS repos_declaring`

// packageRowsSQL is the package rows of a source, as a parenthesised
// query: the exposure rows, each with its declaring count, and (when the
// keys are filled) one row for every package that is declared and has no
// exposure row of its key or of its name. A cohort's repositories are $1
// in both halves.
//
// keyed false is the window: every row is an exposure row, the count is
// NULL ("not known", never 0), and nothing is read from the inventory, so
// no package is listed twice.
//
// How it is written decides what it costs (review round 1, C1: the first
// form put both halves in WITH queries that were each referenced twice,
// which PostgreSQL materializes, so every fleet request read both views
// whole whatever its filter):
//
//   - The fleet's VIEWS are named directly, with no WITH query between
//     them and the planner: the join and the anti-joins are over the two
//     views' own rows and indexes, and a filter of the request (an
//     ecosystem, a name) reaches each branch of the UNION ALL.
//   - A cohort's and the live fleet's halves are aggregates. Each is
//     computed once, in a WITH query, because each is read twice and
//     computing it again would double the request's whole cost.
//
// The cost that remains is the listing's own: the set is every declared
// package in scope, sorted for each page that the 60-second response cache
// does not serve. That has not been measured on production.
func packageRowsSQL(source int, keyed bool) (string, error) {
	var x, u string
	switch source {
	case exposureFromView:
		x = "aveloxis_data.explorer_package_exposure"
		u = "aveloxis_data.explorer_package_usage"
	case exposureFromCohort:
		x = "(" + packageExposureSQL(cohortFilter) + ") e"
		u = "(" + fmt.Sprintf(packageUsageBodySQL, usageCohortFilter) + ") d"
	case exposureFromLiveFleet:
		x = "(" + packageExposureSQL("") + ") e"
		u = "(" + PackageUsageMatviewSQL() + ") d"
	default:
		return "", fmt.Errorf("package rows: unknown source %d", source)
	}
	cols := exposureColumnList("", false)
	if !keyed {
		return "(SELECT " + cols + ", NULL::int AS repos_declaring FROM " + x + ")", nil
	}
	with, xs, us := "", x+" x", u+" u"
	if source != exposureFromView {
		with = "WITH xa AS (SELECT " + cols + " FROM " + x + "),\n\t      ua AS (SELECT package_key, ecosystem, repos_declaring FROM " + u + ")\n\t "
		xs, us = "xa x", "ua u"
	}
	x2 := strings.TrimSuffix(xs, " x") + " x2"
	return "(" + with + `SELECT ` + exposureColumnList("x.", false) + `,
	        ` + declaringOfSQL + `
	   FROM ` + xs + ` LEFT JOIN ` + us + ` ON x.package_key <> '' AND u.package_key = x.package_key
	 UNION ALL
	 SELECT ` + exposureColumnList("", true) + `, u.repos_declaring
	   FROM ` + us + `
	  WHERE NOT EXISTS (SELECT 1 FROM ` + x2 + ` WHERE x2.package_key = u.package_key)
	    -- A finding row that could not be keyed still names its package:
	    -- a declaration of that name is not a second row (review round 1, C5).
	    AND NOT EXISTS (SELECT 1 FROM ` + x2 + ` WHERE x2.ecosystem = u.ecosystem AND x2.package_name = ` + declaredOnlyNameSQL + `))`, nil
}

// packageOneRowSQL is one package's row of a source, by its ecosystem and
// name exactly as stored, and, when no exposure row in scope holds the
// request's KEY, its declared-only row by that key. Arguments: a cohort's
// repositories first when there is one, then the ecosystem, the name and,
// when keyed, the key (pkgid.Key of the two, computed by the caller).
//
// It looks the package up FIRST and its declarations by key second, so
// that from the fleet's views it is index lookups, as the profile was
// before the declaring count existed (review round 1, C1: wrapped around
// packageRowsSQL it read both views whole for one package).
func packageOneRowSQL(source int, keyed bool) (string, error) {
	cols := exposureColumnList("", false)
	at := 1
	var with, xall, usageOfKey string
	switch source {
	case exposureFromView:
		xall = "aveloxis_data.explorer_package_exposure"
		usageOfKey = `(SELECT package_key, ecosystem, repos_declaring FROM aveloxis_data.explorer_package_usage WHERE package_key = %s)`
	case exposureFromCohort:
		at = 2
		with = "WITH xa AS (SELECT " + cols + " FROM (" + packageExposureSQL(cohortFilter) + ") e) "
		xall = "xa"
		usageOfKey = "(" + fmt.Sprintf(packageUsageBodySQL, usageCohortFilter+" AND d.package_key = %s") + ")"
	case exposureFromLiveFleet:
		with = "WITH xa AS (SELECT " + cols + " FROM (" + packageExposureSQL("") + ") e) "
		xall = "xa"
		usageOfKey = "(" + fmt.Sprintf(packageUsageBodySQL, " AND d.package_key = %s") + ")"
	default:
		return "", fmt.Errorf("package row: unknown source %d", source)
	}
	eco, name, key := fmt.Sprintf("$%d", at), fmt.Sprintf("$%d", at+1), fmt.Sprintf("$%d", at+2)
	if !keyed {
		return with + "SELECT " + cols + ", NULL::int AS repos_declaring FROM " + xall + " x WHERE x.ecosystem = " + eco + " AND x.package_name = " + name, nil
	}
	return with + `SELECT ` + exposureColumnList("x.", false) + `,
	        ` + declaringOfSQL + `
	   FROM ` + xall + ` x LEFT JOIN LATERAL ` + fmt.Sprintf(usageOfKey, "x.package_key") + ` u ON x.package_key <> ''
	  WHERE x.ecosystem = ` + eco + ` AND x.package_name = ` + name + `
	 UNION ALL
	 SELECT ` + exposureColumnList("", true) + `, u.repos_declaring
	   FROM ` + fmt.Sprintf(usageOfKey, key+"::text") + ` u
	  WHERE u.ecosystem = ` + eco + ` AND ` + declaredOnlyNameSQL + ` = ` + name + `
	    AND NOT EXISTS (SELECT 1 FROM ` + xall + ` x2 WHERE x2.package_key = u.package_key)
	    AND NOT EXISTS (SELECT 1 FROM ` + xall + ` x2 WHERE x2.ecosystem = u.ecosystem AND x2.package_name = ` + declaredOnlyNameSQL + `)`, nil
}
