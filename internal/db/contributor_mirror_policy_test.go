// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/aveloxis/aveloxis/internal/testdb/writejudge"
)

// Every per-forge mirror column of contributors has ONE registered write
// policy (SR-11; summary/77 §1, item 5, under the forge-instances release's mirror rule: gh_*
// mirror github.com, gl_* every GitLab server, gl_id server 2). The mirror
// columns are read from the table's DDL, every gh_* and gl_* column but the
// ones of the activity sweep and the history backfill, which describe no
// identity and are listed with their reason; a new mirror column then fails
// here until it is registered.
func TestEveryContributorMirrorColumnHasAWritePolicy(t *testing.T) {
	src, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	ddl := string(src)
	start := strings.Index(ddl, "CREATE TABLE IF NOT EXISTS aveloxis_data.contributors (")
	if start < 0 {
		t.Fatal("schema.sql: no CREATE TABLE for aveloxis_data.contributors; this test no longer reads it")
	}
	end := strings.Index(ddl[start:], ");")
	body := ddl[start : start+end]
	// Not mirrors of an identity: the activity sweep's and the history
	// backfill's own columns (written by those passes, each with its rule).
	notMirrors := map[string]string{
		"gh_public_contribs_year":     "the activity sweep's count",
		"gh_restricted_contribs_year": "the activity sweep's count",
		"gh_last_contribution_year":   "the activity sweep's year",
		"gh_activity_class":           "the activity sweep's class",
		"gh_activity_checked_at":      "the activity sweep's stamp",
		"gh_history_backfilled_at":    "the history backfill's stamp",
		"gh_history_failed_at":        "the history backfill's stamp",
		"gh_history_failures":         "the history backfill's count of failed fetches in a row",
	}
	registered := map[string]bool{}
	for _, p := range writejudge.Policies {
		if p.Table == "aveloxis_data.contributors" {
			registered[p.Column] = true
		}
	}
	column := regexp.MustCompile(`(?m)^\s*((?:gh|gl)_\w+)\s`)
	examined := 0
	for _, m := range column.FindAllStringSubmatch(body, -1) {
		col := m[1]
		if _, skip := notMirrors[col]; skip {
			continue
		}
		examined++
		if !registered[col] {
			t.Errorf("aveloxis_data.contributors.%s is a mirror column with no registered write policy (internal/testdb/writejudge/registry.go)", col)
		}
	}
	// gh_user_id .. gh_state (19) and the six gl_* columns.
	srctest.MinCount(t, "mirror columns examined", examined, 25)
}
