// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
)

// ensureContributor names the contributor row by the id the store derives
// for the GitHub account (db.GitHubUserContributorID, the one derivation).
// An account with no positive number derives none: nothing is written for
// it, and it is counted and logged as a write that failed. The second
// derivation this file spelled gave such an account an id all the same (the
// id of "GitHub user 0"), and the store then made that row.
func TestEnsureContributorWritesNothingForAnAccountWithNoNumber(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	ctx := context.Background()
	pool, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	var logs bytes.Buffer
	lg := slog.New(slog.NewTextHandler(&logs, nil))
	store, err := db.NewPostgresStore(ctx, dsn, lg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const login = "_avtest_cr_no_number"
	cleanup := func() {
		_, _ = pool.Exec(ctx, `DELETE FROM aveloxis_data.contributors WHERE gh_login = $1 OR cntrb_login = $1`, login)
	}
	cleanup()
	t.Cleanup(cleanup)
	r := &CommitResolver{store: store, logger: lg}
	for _, number := range []int64{0, -5} {
		var res ResolveResult
		r.ensureContributor(ctx, login, number, "someone@example.org", &res)
		if res.Errors != 1 || res.WriteFailed != 1 || res.ContribsCreated != 0 || res.ContribsUpdated != 0 {
			t.Errorf("number %d: Errors=%d WriteFailed=%d ContribsCreated=%d ContribsUpdated=%d, want 1, 1, 0, 0",
				number, res.Errors, res.WriteFailed, res.ContribsCreated, res.ContribsUpdated)
		}
		var rows int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE gh_login = $1 OR cntrb_login = $1`, login).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows != 0 {
			t.Errorf("number %d: %d contributor rows were written for an account with no number", number, rows)
		}
	}
	if !strings.Contains(logs.String(), "no contributor id derives for the resolved GitHub account") {
		t.Errorf("the refusal was not logged:\n%s", logs.String())
	}

	// With a number, the row is the one at the store's derived id.
	const number = int64(424242777)
	want, err := db.GitHubUserContributorID(number)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, want)
	})
	var res ResolveResult
	r.ensureContributor(ctx, login, number, "", &res)
	var id string
	if err := pool.QueryRow(ctx, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE gh_login = $1`, login).Scan(&id); err != nil {
		t.Fatalf("the numbered account's row: %v", err)
	}
	if id != want || res.ContribsCreated != 1 {
		t.Errorf("the numbered account's row is %s (ContribsCreated %d), want the derived id %s, created once", id, res.ContribsCreated, want)
	}
}
