// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// Review 34, R34-1. A sender whose account's derived-id row is ALREADY
// soft-deleted (a legacy loser that kept the identity row), with no live
// row holding the account: every link answers the same, so it is the
// stable answer (ErrNoStableIdentity, the cooldown), not the retry of a
// merge that happened during the link.
func TestASenderOfAnAccountWithNoLiveRowCoolsDown(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, withIdentity := range []bool{true, false} {
		tag, n := pathsTag("r34-persist"), smallUserID()
		d := detID(1, n)
		seedRow(t, store, d, tag, tag+"@example.org", 1, n, nil, tag, "")
		if withIdentity {
			seedIdentity(t, store, d, model.PlatformGitHub, n, tag, "")
		}
		_, err := store.LinkMailingListSender(ctx, tag+"-sender@example.org", tag, n)
		if !errors.Is(err, ErrNoStableIdentity) || errors.Is(err, ErrSenderRowMergedAway) {
			t.Errorf("identity row %v: the link returned %v, want ErrNoStableIdentity", withIdentity, err)
		}
	}
}

// Review 34, R34-5. The canonical address is written onto live rows only.
// The fast path of an alias write answers during an in-flight merge (the
// alias moved, the row soft-deleted, not yet committed); the canonical write
// that follows waits for the merge and then writes nothing to the dead row.
// A row already soft-deleted answers ErrContributorRowIsDeleted.
func TestTheCanonicalAddressIsWrittenOntoLiveRowsOnly(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := pathsTag("r34-canonical")
	x, w := uuid.New().String(), uuid.New().String()
	seedRow(t, store, x, tag+"-x", tag+"-x@example.org", 0, nil, nil, "", "")
	seedRow(t, store, w, tag+"-w", tag+"-w@example.org", 0, nil, nil, "", "")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_canonical = NULL WHERE cntrb_id = $1::uuid`, x)
	addr := tag + "-alias@example.org"
	if err := store.EnsureContributorAlias(ctx, x, addr, "test", "test"); err != nil {
		t.Fatal(err)
	}
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	for _, q := range []string{
		`SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id IN ($1::uuid, $2::uuid) FOR UPDATE`,
		`UPDATE aveloxis_data.contributors_aliases SET cntrb_id = $2::uuid WHERE cntrb_id = $1::uuid`,
		`UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid AND $2::uuid IS NOT NULL`,
	} {
		if _, err := held.Exec(ctx, q, x, w); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.EnsureContributorAlias(ctx, x, addr, "test", "test"); err != nil {
		t.Fatalf("the fast path during the merge: %v", err)
	}
	done, ended := make(chan error, 1), make(chan struct{})
	go func() {
		done <- store.SetContributorCanonical(ctx, x, addr)
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "aveloxis_data.contributors", 1, ended) {
		t.Fatalf("the canonical write did not wait for the merge: %v", <-done)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitResult(t, "the canonical write", done); err != nil && !errors.Is(err, ErrContributorRowIsDeleted) {
		t.Fatal(err)
	}
	if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid AND cntrb_canonical = $2`, x, addr); k != 0 {
		t.Errorf("the canonical address was written onto the soft-deleted row")
	}
	// Already soft-deleted when the write begins: the typed answer.
	start := time.Now()
	if err := store.SetContributorCanonical(ctx, x, addr); !errors.Is(err, ErrContributorRowIsDeleted) {
		t.Errorf("a write onto a soft-deleted row returned %v (after %s), want ErrContributorRowIsDeleted", err, time.Since(start))
	}
	// A live row with no canonical still gets one; a filled one keeps it.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_canonical = NULL WHERE cntrb_id = $1::uuid`, w)
	for _, a := range []string{tag + "-first@example.org", tag + "-second@example.org"} {
		if err := store.SetContributorCanonical(ctx, w, a); err != nil {
			t.Fatal(err)
		}
	}
	if got := pathsText(t, store, `SELECT COALESCE(cntrb_canonical,'') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, w); got != tag+"-first@example.org" {
		t.Errorf("the live row's canonical is %q, want the first address kept", got)
	}
}
