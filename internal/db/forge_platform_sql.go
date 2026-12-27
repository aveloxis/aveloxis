// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"fmt"

	"github.com/aveloxis/aveloxis/internal/model"
)

// ForgePlatformPredicate returns the SQL predicate "col is a forge platform"
// — GitHub or any GitLab instance — the SQL twin of model.Platform.IsForge
// (pinned id-by-id by TestForgePlatformPredicateMatchesModel). Forge repos
// resolve owner/repo case-insensitively and have an API; generic git (3)
// stays byte-exact. The forge-instances release: every site that used to spell
// `platform_id IN (1, 2)` goes through here, so a GitLab instance id is
// never left out (TestNoLiteralGitLabPlatformPredicates, which arrives with
// the forge-instances release).
//
// Ported unchanged from feat/gitlab-multitenancy (summary/77 §1, item 3).
// On this release the contributor rules read it (through
// rowIDForgeIsAForgeSQL); the repository-level `platform_id IN (1, 2)`
// sites move onto it with the forge-instances release, which registers the instances.
func ForgePlatformPredicate(col string) string {
	return fmt.Sprintf("(%s IN (%d, %d) OR %s)", col, model.PlatformGitHub, model.PlatformGitLab, gitLabInstancePlatformPredicate(col))
}

// gitLabInstancePlatformPredicate is "col is a non-historical GitLab
// instance" — the partial predicate of uq_repos_repo_git_ci_gitlab_instances.
func gitLabInstancePlatformPredicate(col string) string {
	return fmt.Sprintf("%s BETWEEN %d AND %d", col, model.GitLabInstanceIDMin, model.GitLabInstanceIDMax)
}

// The family predicates the contributor fragments of forge_user.go carry,
// as constants: the fragments are constants, and so is every statement
// built from them. Each is the output of its function above, written out
// once; TestTheConstantFamilyPredicatesAreThePredicateFunctions fails when
// they differ, so the range has one source (model) and no second spelling.
//
//   - rowIDForgeIsAForgeSQL: byte 0 of the row's id (contributorRowIDForgeSQL)
//     is a forge, GitHub or a GitLab server: ForgePlatformPredicate of it.
//   - obsPlatformIsAGitLabServerSQL: the observed platform is a GitLab
//     server, the SQL twin of model.Platform.IsGitLab: 2 or
//     gitLabInstancePlatformPredicate("obs.platform_id") (the test's
//     gitLabFamilyPlatformPredicate, pinned id by id against IsGitLab).
//   - identityPlatformIsAForgeSQL: the identity row named ci is of a forge:
//     ForgePlatformPredicate("ci.platform_id"). The SQL twin of the layout
//     derives an id only under it (identityDerivedIDSQL), as Go derives one
//     only for a forge (forgeUser.identified), and the id migration and the
//     collision merge take no other identity row (0.29.310, review round 2,
//     ID2-F1: one rule for "a forge platform" in Go and SQL, SR-17).
const (
	rowIDForgeIsAForgeSQL         = `(` + contributorRowIDForgeSQL + ` IN (1, 2) OR ` + contributorRowIDForgeSQL + ` BETWEEN 100 AND 199)`
	obsPlatformIsAGitLabServerSQL = `(obs.platform_id = 2 OR obs.platform_id BETWEEN 100 AND 199)`
	identityPlatformIsAForgeSQL   = `(ci.platform_id IN (1, 2) OR ci.platform_id BETWEEN 100 AND 199)`
)
