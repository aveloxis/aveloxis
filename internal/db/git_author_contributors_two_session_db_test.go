// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"strings"
	"testing"
)

// Two sessions that both find an address held by nobody and both go on to
// make its contributor: the per-address advisory lock of the one writer
// lets one make it and the other find it. The order is made certain
// without a seam and without a sleep deciding it (the comment at the top
// of contributor_observed_two_session_db_test.go): the test holds the
// address's advisory lock, so both writers, each past its unlocked read,
// stop at the lock; the test sees both waiting in pg_stat_activity and
// only then lets go.
func TestTwoSessionsMakeOneGitAuthorContributor(t *testing.T) {
	type writer func(s *PostgresStore, f gitAuthorFixture, shared string) error
	batchWith := func(other string) writer {
		return func(s *PostgresStore, f gitAuthorFixture, shared string) error {
			_, err := s.EnsureGitAuthorContributors(context.Background(), []GitAuthor{
				{Email: f.address(other), FullName: f.tag + " " + other},
				{Email: shared, FullName: f.tag + " Shared"},
			})
			return err
		}
	}
	// The same address in capitals: one lock key, and a row the first
	// writer made is found by the read inside the lock whatever its case.
	capitals := func(w writer) writer {
		return func(s *PostgresStore, f gitAuthorFixture, shared string) error {
			return w(s, f, strings.ToUpper(shared))
		}
	}
	single := func(s *PostgresStore, _ gitAuthorFixture, shared string) error {
		_, err := s.CreateEmailOnlyContributor(context.Background(), shared)
		return err
	}
	cases := []struct {
		name          string
		first, second writer
		wantRows      int64
	}{
		// Each batch also brings an address of its own.
		{"two batches", batchWith("first"), batchWith("second"), 3},
		{"two batches, two letter cases", batchWith("first"), capitals(batchWith("second")), 3},
		{"two batches, two letter cases, the other order", capitals(batchWith("first")), batchWith("second"), 3},
		// The single form (a mailing-list sender) takes the same lock.
		{"a batch and the single form", batchWith("first"), single, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newGitAuthorFixture(t, "gatwosess")
			shared := f.address("shared")

			release := holdRowUntilReleased(t, f.store, `SELECT pg_advisory_xact_lock($1, $2)`,
				emailContributorLockClass, emailContributorLockObj(shared))
			results := make(chan error, 2)
			ended := make(chan struct{})
			for _, w := range []writer{c.first, c.second} {
				s, _ := sessionStore(t, f.store)
				go func() { results <- w(s, f, shared) }()
			}
			if !awaitLockWaiters(t, f.store, "pg_advisory_xact_lock", 2, ended) {
				t.Fatal("a writer returned before both were waiting for the address's lock")
			}
			if n := f.rows(shared); n != 0 {
				t.Fatalf("%d rows for the shared address while both writers wait for its lock, want 0", n)
			}
			release()
			for range 2 {
				if err := awaitResult(t, "a writer of the shared address", results); err != nil {
					t.Errorf("a writer returned an error: %v", err)
				}
			}

			if n := f.rows(shared); n != 1 {
				t.Errorf("%d contributor rows for the address two sessions wrote at once, want 1", n)
			}
			if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases a
				JOIN aveloxis_data.contributors c ON c.cntrb_id = a.cntrb_id
				WHERE LOWER(a.alias_email) = LOWER($1) AND LOWER(c.cntrb_email) = LOWER($1) AND COALESCE(c.cntrb_deleted, 0) = 0`, shared); n != 1 {
				t.Errorf("%d alias rows point the address, in any letter case, at its one live row, want 1", n)
			}
			if n := f.mine(); n != c.wantRows {
				t.Errorf("%d contributor rows in all, want %d", n, c.wantRows)
			}
		})
	}
}
