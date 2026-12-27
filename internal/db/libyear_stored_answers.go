// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"

	"github.com/aveloxis/aveloxis/internal/model"
)

// libyearRegistryAnswerSource is repo_deps_libyear.data_source on a row a
// registry answered for with a package: the value libyearDataSource gives a
// resolved row. It is taken from that function, so what the replace writes
// and what RepoLibyearNamesARegistryAnswered reads are one decision.
var libyearRegistryAnswerSource = libyearDataSource(model.LibyearResolved)

// RepoLibyearNamesARegistryAnswered returns, for each of the given package
// managers, the dependency names in the repository's stored inventory that a
// registry answered for with a package, each name once, in no particular
// order. A manager with no such row has no entry.
//
// Which rows those are is the replace's own record, the row's data_source
// (libyearDataSource): a row whose status is resolved, no_version or
// no_release_date. A row that holds only what the manifest declares is not
// one: not on the registry, built in the repository, cannot be asked, lookup
// failed, no timeline.
//
// The stored inventory is the previous analysis's until ReplaceRepoLibyear
// runs, so an analysis that reads this before its replace reads what the
// registries answered the last time.
//
// A row written before 0.29.162 has no status and counts: until that release
// only a dependency its registry answered for had a row. The GitHub Actions
// rows of that time carry the same data source though no registry was asked;
// a caller has no reason to ask for that manager.
//
// An error is not "no names": the caller makes no claim on one.
func (s *PostgresStore) RepoLibyearNamesARegistryAnswered(ctx context.Context, repoID int64, managers []string) (map[string][]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT package_manager, name
		  FROM aveloxis_data.repo_deps_libyear
		 WHERE repo_id = $1 AND package_manager = ANY($2) AND data_source = $3`,
		repoID, managers, libyearRegistryAnswerSource)
	if err != nil {
		return nil, fmt.Errorf("names a registry answered for in repository %d: %w", repoID, err)
	}
	defer rows.Close()
	out := map[string][]string{}
	for rows.Next() {
		var manager, name string
		if err := rows.Scan(&manager, &name); err != nil {
			return nil, fmt.Errorf("names a registry answered for in repository %d: scan: %w", repoID, err)
		}
		out[manager] = append(out[manager], name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("names a registry answered for in repository %d: %w", repoID, err)
	}
	return out, nil
}
