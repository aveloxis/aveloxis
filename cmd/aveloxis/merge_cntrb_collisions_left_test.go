// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Review 28, F4. The pairs the command leaves (the loser is also another
// account's row) are counted in the plan line, which every run prints
// before the dry run and before "nothing to merge", and in the closing
// line; and the help no longer says the command moves the loser's identity
// rows.
func TestTheMergeCommandReportsTheLeftPairsOnEveryPath(t *testing.T) {
	body := srctest.PackageFunc(t, "cmd/aveloxis", "func runMergeCntrbCollisions(")
	plan := strings.Index(body, `"v0.22.3 cntrb_id collision merge plan"`)
	nothing := strings.Index(body, "if count == 0 {")
	dry := strings.Index(body, "if dryRun {")
	if plan < 0 || nothing < 0 || dry < 0 {
		t.Fatalf("the plan line, the nothing-to-merge branch or the dry-run branch moved: plan %d, nothing %d, dry %d", plan, nothing, dry)
	}
	planLine := body[plan:nothing]
	if !strings.Contains(planLine, `"left_loser_carries_another_account", pairsLeft(`) || plan > nothing || plan > dry {
		t.Errorf("the plan line, before the dry run and the nothing-to-merge branch, does not count the pairs left")
	}
	if !strings.Contains(body[strings.Index(body, `"v0.22.3 cntrb_id collision merge complete"`):], `"left_loser_carries_another_account", pairsLeft(`) {
		t.Errorf("the closing line does not count the pairs left")
	}
	help := srctest.PackageFunc(t, "cmd/aveloxis", "func mergeCntrbCollisionsCmd(")
	if strings.Contains(help, "Move loser's contributor_identities rows") || !strings.Contains(help, "Move the pair's contributor_identities row") {
		t.Errorf("the help still says the command moves the loser's identity rows")
	}
}
