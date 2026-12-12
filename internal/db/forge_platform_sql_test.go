// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"fmt"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// gitLabFamilyPlatformPredicate is "col is a GitLab server", the historical
// one or an instance: the SQL twin of model.Platform.IsGitLab, pinned id by
// id beside ForgePlatformPredicate (TestForgePlatformPredicateMatchesModel).
// Production carries it as the constant obsPlatformIsAGitLabServerSQL.
func gitLabFamilyPlatformPredicate(col string) string {
	return fmt.Sprintf("(%s = %d OR %s)", col, model.PlatformGitLab, gitLabInstancePlatformPredicate(col))
}

// The family predicates the contributor fragments carry are constants (the
// fragments are constants, and so are the statements built from them), so
// each is spelled out once beside the function it must equal. These pins
// are what make the constant the function's output and not a second
// spelling of the family (L18): a change to the range in model reaches the
// function, and this test then fails until the constant follows.
func TestTheConstantFamilyPredicatesAreThePredicateFunctions(t *testing.T) {
	for _, c := range []struct{ name, constant, want string }{
		{"rowIDForgeIsAForgeSQL", rowIDForgeIsAForgeSQL, ForgePlatformPredicate(contributorRowIDForgeSQL)},
		{"obsPlatformIsAGitLabServerSQL", obsPlatformIsAGitLabServerSQL, gitLabFamilyPlatformPredicate("obs.platform_id")},
		{"identityPlatformIsAForgeSQL", identityPlatformIsAForgeSQL, ForgePlatformPredicate("ci.platform_id")},
	} {
		if c.constant != c.want {
			t.Errorf("%s =\n  %s\nwant the predicate function's output\n  %s", c.name, c.constant, c.want)
		}
	}
}
