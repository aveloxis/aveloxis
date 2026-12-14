// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// linkWhileAMergeTakes runs LinkMailingListSender while the test holds row
// held, runs merge in the holding transaction, commits, and returns the
// link's answer.
func linkWhileAMergeTakes(t *testing.T, store *PostgresStore, held string, sender, login string, n int64, merge func(exec func(string, ...any))) (string, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, lockContributorRowSQL, held); err != nil {
		t.Fatal(err)
	}
	type res struct {
		id  string
		err error
	}
	done, ended := make(chan res, 1), make(chan struct{})
	go func() {
		id, err := store.LinkMailingListSender(ctx, sender, login, n)
		done <- res{id, err}
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "aveloxis_data.contributors", 1, ended) {
		r := <-done
		t.Fatalf("the link did not wait for the held row: (%q, %v)", r.id, r.err)
	}
	merge(func(sql string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	})
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	r := awaitResult(t, "the link", done)
	return r.id, r.err
}

// Review 36, R36-1. A sender known by its login alone (no forge number)
// whose live row a merge takes while the link waits: retried at the next
// tick (ErrSenderRowMergedAway), not cooled down; and the next tick links it
// to the row the merge kept.
func TestALoginOnlySenderWhoseRowIsMergedMidLinkIsRetried(t *testing.T) {
	store := openTestStore(t)
	tag := pathsTag("r36-loginonly")
	l, w := uuid.New().String(), uuid.New().String()
	seedRow(t, store, l, tag, tag+"@example.org", 0, nil, nil, tag, "")
	removeContributors(t, store, w)
	sender := tag + "-sender@example.org"
	_, err := linkWhileAMergeTakes(t, store, l, sender, tag, 0, func(exec func(string, ...any)) {
		exec(`UPDATE aveloxis_data.contributors SET cntrb_deleted = 1, gh_login = '' WHERE cntrb_id = $1::uuid`, l)
		exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, w, tag)
	})
	if !errors.Is(err, ErrSenderRowMergedAway) || errors.Is(err, ErrNoStableIdentity) {
		t.Errorf("the link returned %v, want ErrSenderRowMergedAway", err)
	}
	if id, err := store.LinkMailingListSender(context.Background(), sender, tag, 0); err != nil || id != w {
		t.Errorf("the next tick linked (%q, %v), want the row the merge kept (%s)", id, err, w)
	}
}

// Review 36, R36-2: the derived-id half of the live-home test. The
// account's identity row is on a live row O; a merge of the legacy shape
// soft-deletes O while the link waits, without moving the identity row,
// and the row at the account's derived id is live. The link is retried,
// and the next tick links the derived-id row.
func TestASenderWhoseAccountHasALiveDerivedRowIsRetried(t *testing.T) {
	store := openTestStore(t)
	tag, n := pathsTag("r36-derived"), smallUserID()
	o, d := uuid.New().String(), detID(1, n)
	seedRow(t, store, o, tag+"-o", tag+"-o@example.org", 0, n, nil, tag, "")
	seedIdentity(t, store, o, model.PlatformGitHub, n, tag, "")
	removeContributors(t, store, d)
	sender := tag + "-sender@example.org"
	_, err := linkWhileAMergeTakes(t, store, o, sender, tag, n, func(exec func(string, ...any)) {
		exec(`UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, o)
		exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, d, tag)
	})
	if !errors.Is(err, ErrSenderRowMergedAway) {
		t.Errorf("the link returned %v, want ErrSenderRowMergedAway", err)
	}
	if id, err := store.LinkMailingListSender(context.Background(), sender, tag, n); err != nil || id != d {
		t.Errorf("the next tick linked (%q, %v), want the derived-id row %s", id, err, d)
	}
}
