// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/mailinglist"
	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 28, F2. The mailing-list drain's sender cache lives across every
// batch of a list. After the first batch a merge soft-deletes the row the
// sender was cached with (the epoch moves; the address now resolves to the
// winner): the next batch checks the cache, drops the sender and writes
// the later messages with the winner, never with the dead row.
func TestTheMailingListSenderCacheIsCheckedEachBatch(t *testing.T) {
	st := &fakeProcStore{
		primaryRepoID: 1, primaryRepoOK: true,
		resolvable: map[string]string{"dev@example.org": "loser-row"},
		chunk:      1,
	}
	st.afterResolve = func() {
		if st.resolveCalls["dev@example.org"] == 1 {
			st.epoch++
			st.deadIDs = map[string]bool{"loser-row": true}
			st.resolvable["dev@example.org"] = "winner-row"
		}
	}
	for i := int64(1); i <= 3; i++ {
		rg := int64(3)
		st.rows = append(st.rows, db.StagedMailingListRow{MlsID: i, RepoGroupID: &rg, Message: model.MailingListStagedMessage{
			MessageID: fmt.Sprintf("m%d@x", i), SenderEmail: "dev@example.org", ListAddress: "dev@lists.example.org",
			SentAt: time.Now(), Body: "hi", Subject: "s", MsgClass: mailinglist.ClassDiscuss,
		}})
	}
	p := NewMailingListProcessor(st, "apache_ponymail", "full", false, nil)
	if _, err := p.DrainList(context.Background(), 7); err != nil {
		t.Fatalf("drain: %v", err)
	}
	want := []string{"loser-row", "winner-row", "winner-row"}
	if fmt.Sprint(st.bodySenders) != fmt.Sprint(want) {
		t.Errorf("the messages were written with %v, want %v", st.bodySenders, want)
	}
	if st.resolveCalls["dev@example.org"] != 2 {
		t.Errorf("the sender was looked up %d times, want 2 (once, then once after the merge)", st.resolveCalls["dev@example.org"])
	}
}

// F5 in the drain, and review 31 (R31-1): past one batch's worth of
// DISTINCT contributor ids, a moved epoch drops the senders that carry an
// id; senders cached with no contributor are never dropped and never
// counted toward the bound (many of them do not make a small cache of ids
// look large).
func TestAMovedEpochDropsALargeSenderCacheWhole(t *testing.T) {
	ctx := context.Background()
	p := NewMailingListProcessor(&fakeProcStore{epoch: 1}, "apache_ponymail", "full", false, nil)
	fill := func(withID, without int, sameID bool) map[string]*string {
		cache := map[string]*string{}
		for i := 0; i < withID; i++ {
			id := fmt.Sprintf("row-%d", i)
			if sameID {
				id = "row-shared"
			}
			cache[fmt.Sprintf("a%d@example.org", i)] = &id
		}
		for i := 0; i < without; i++ {
			cache[fmt.Sprintf("n%d@example.org", i)] = nil
		}
		return cache
	}
	// More distinct ids than the bound: every sender with an id goes, the
	// ones with none stay.
	cache := fill(db.MergeEpochRevalidateMax+1, 7, false)
	var guard db.MergeEpochGuard
	p.checkSenderCache(ctx, 7, cache, &guard)
	if len(cache) != 7 {
		t.Errorf("%d senders left, want the 7 cached with no contributor", len(cache))
	}
	// Many senders with no contributor and many entries naming ONE row:
	// under the bound, so checked, and none is dead.
	cache = fill(db.MergeEpochRevalidateMax+1, db.MergeEpochRevalidateMax+1, true)
	guard = db.MergeEpochGuard{}
	p.checkSenderCache(ctx, 7, cache, &guard)
	if len(cache) != 2*(db.MergeEpochRevalidateMax+1) {
		t.Errorf("%d senders left of %d: entries with no id or one shared id were dropped as a large cache", len(cache), 2*(db.MergeEpochRevalidateMax+1))
	}
}
