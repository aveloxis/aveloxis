// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
)

// The three parent lookups the staged processor resolves events, messages
// and review comments through answered (0, nil) for EVERY error. Their
// callers read 0 as "the parent is not stored" and dropped the row, so a
// statement timeout or a lost connection during a drain lost that row for
// good, silently, with the batch marked processed (SR-5; 0.29.335). Only "no
// row" is "not stored"; a failed lookup is returned as itself.
func TestParentLookupsReturnAStoreError(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)

	// A repository id no fixture uses, so no parent exists under it.
	const noRepo, noNumber = int64(-4242), int64(987654321)
	lookups := map[string]func(context.Context) (int64, error){
		"FindIssueDBID":  func(c context.Context) (int64, error) { return store.FindIssueDBID(c, noRepo, noNumber) },
		"FindPRDBID":     func(c context.Context) (int64, error) { return store.FindPRDBID(c, noRepo, noNumber) },
		"FindReviewDBID": func(c context.Context) (int64, error) { return store.FindReviewDBID(c, noRepo, noNumber) },
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for name, find := range lookups {
		if id, err := find(ctx); err != nil || id != 0 {
			t.Errorf("%s for an absent parent = (%d, %v); want (0, nil)", name, id, err)
		}
		if id, err := find(canceled); err == nil {
			t.Errorf("%s on a cancelled context = (%d, nil); want the store's failure, not \"not stored\"", name, id)
		}
	}
}
