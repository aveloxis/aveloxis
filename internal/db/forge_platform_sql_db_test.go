// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The shared predicate agrees with model.Platform.IsForge for every id in
// the one-byte platform namespace and around it (ported unchanged from
// feat/gitlab-multitenancy, summary/77 §1 item 3), and its GitLab half with
// model.Platform.IsGitLab.
func TestForgePlatformPredicateMatchesModel(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	rows, err := store.pool.Query(ctx, `SELECT platform_id, `+ForgePlatformPredicate("platform_id")+`, `+gitLabFamilyPlatformPredicate("platform_id")+`
		FROM generate_series(-1, 260) AS platform_id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id int
		var forge, gitLab bool
		if err := rows.Scan(&id, &forge, &gitLab); err != nil {
			t.Fatal(err)
		}
		n++
		if want := model.Platform(id).IsForge(); forge != want {
			t.Errorf("platform_id %d: SQL predicate = %v, model IsForge = %v", id, forge, want)
		}
		if want := model.Platform(id).IsGitLab(); gitLab != want {
			t.Errorf("platform_id %d: SQL GitLab predicate = %v, model IsGitLab = %v", id, gitLab, want)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 262 {
		t.Fatalf("examined %d ids, want 262", n)
	}
}
