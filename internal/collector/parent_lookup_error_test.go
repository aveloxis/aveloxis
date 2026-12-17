// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// closedStore is a real store whose pool is closed: every statement fails,
// under a LIVE context, which is what a lost connection or a statement
// timeout looks like to the processor (a cancelled context would be read as
// a shutdown).
func closedStore(t *testing.T) *db.PostgresStore {
	t.Helper()
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	store, err := db.NewPostgresStore(context.Background(), dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
	return store
}

// An event or a message whose PARENT LOOKUP fails is not a row with no
// parent. Each of these four returned nil ("parent not in DB
// — skip silently") for a lookup error, so the row was dropped and its
// batch marked processed, with no log line and no count (0.29.335). The
// lookup's failure comes back as errParentLookup.
func TestAFailedParentLookupIsAnErrorNotAnAbsentParent(t *testing.T) {
	p := NewProcessor(closedStore(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx := context.Background()
	for name, tc := range map[string]struct{ entity, payload string }{
		"issue event":   {EntityIssueEvent, `{"PlatformIssueID": 7}`},
		"pr event":      {EntityPREvent, `{"PlatformPRID": 7}`},
		"issue message": {EntityMessage, `{"Message": {}, "IssueRef": {"PlatformIssueNumber": 7}}`},
		"pr message":    {EntityMessage, `{"Message": {}, "PRRef": {"PlatformPRNumber": 7}}`},
	} {
		t.Run(name, func(t *testing.T) {
			err := p.processOne(ctx, 1, 1, tc.entity, []byte(tc.payload))
			if !errors.Is(err, errParentLookup) {
				t.Fatalf("processOne = %v; want errParentLookup (the row must not be dropped as parentless)", err)
			}
		})
	}
}

// A review comment can be stored without its review, and the previous
// release did store it when the review lookup failed. It still does, and
// the missing link is counted and said, AFTER the comment is written. On
// this closed store the write fails too: that is one failed staged row, not
// also a child write, and nothing claims the comment was stored. The
// stored-and-counted path needs a lookup that fails beside a write that
// succeeds, which no real store gives, so its order is pinned at the
// function.
func TestAFailedReviewLookupDoesNotDropOrDoubleCountTheComment(t *testing.T) {
	var logs bytes.Buffer
	p := NewProcessor(closedStore(t), slog.New(slog.NewTextHandler(&logs, nil)))
	err := p.processOne(context.Background(), 1, 1, EntityReviewComment, []byte(`{"Message": {}, "Comment": {"PlatformReviewID": 7}}`))
	if err == nil || errors.Is(err, errParentLookup) {
		t.Errorf("processOne = %v; want the failed write's own error (the lookup's failure does not drop the comment)", err)
	}
	if p.FailedChildWrites() != 0 || strings.Contains(logs.String(), "stored without its review link") {
		t.Errorf("a comment that was not written is counted or logged as stored unlinked: %d child writes\n%s", p.FailedChildWrites(), logs.String())
	}
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (p *Processor) processStagedReviewComment("))
	write, count := strings.Index(body, "p.store.UpsertReviewCommentBatch("), strings.Index(body, "p.childErrors++")
	if write < 0 || count < 0 || count < write {
		t.Errorf("the missing link is counted before the comment is written (write at %d, count at %d)", write, count)
	}
}

// And the batch: the row is a FAILED ROW, logged and counted, and the batch
// goes on. It is not dropped without a count (before 0.29.335), and it does
// not fail the batch (the first cut of 0.29.335: the job then failed, the
// next job purged the staged rows, and one transient lookup failure cost a
// whole collection).
func TestAFailedParentLookupIsACountedFailedRow(t *testing.T) {
	var logs bytes.Buffer
	p := NewProcessor(closedStore(t), slog.New(slog.NewTextHandler(&logs, nil)))
	rows := []db.StagedRow{
		{ID: 1, RepoID: 1, Payload: []byte(`{"PlatformIssueID": 7}`)},
		{ID: 2, RepoID: 1, Payload: []byte(`{"PlatformIssueID": 8}`)},
	}
	if err := p.processBatch(context.Background(), 1, 1, EntityIssueEvent, rows); err != nil {
		t.Fatalf("processBatch = %v; a failed lookup must not fail the batch", err)
	}
	if got := p.FailedRows(); got != 2 {
		t.Errorf("FailedRows() = %d, want 2: each row whose parent could not be looked up is a failed row", got)
	}
	if n := strings.Count(logs.String(), "failed to process staged row"); n != 2 {
		t.Errorf("%d WARN lines for 2 failed rows:\n%s", n, logs.String())
	}
}

// A parent the lookup ANSWERED as not stored is skipped and counted apart:
// it is not a failed row.
func TestAnAbsentParentIsCountedAndIsNotAFailedRow(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	store, err := db.NewPostgresStore(context.Background(), dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	p := NewProcessor(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	const noRepo = int64(-4243) // no fixture uses it: no parent exists under it
	rows := []db.StagedRow{
		{ID: 1, RepoID: noRepo, Payload: []byte(`{"PlatformIssueID": 7}`)},
		{ID: 2, RepoID: noRepo, Payload: []byte(`{"PlatformIssueID": 8}`)},
	}
	if err := p.processBatch(context.Background(), noRepo, 1, EntityIssueEvent, rows); err != nil {
		t.Fatal(err)
	}
	if p.absentParents != 2 || p.FailedRows() != 0 {
		t.Errorf("absentParents %d, FailedRows %d; want 2 and 0", p.absentParents, p.FailedRows())
	}
}

// The counters' wiring (review round 1: deleting any one increment passed
// the suite). Twelve child-write arms count into childErrors, and the three
// places a processor's counts are handed to the job's result do so.
func TestProcessorCountsReachTheJobResult(t *testing.T) {
	collectorSrc := srctest.StripGoComments(srctest.PackageSource(t, "internal/collector", 20))
	if n := strings.Count(collectorSrc, "p.childErrors++"); n != 14 {
		t.Errorf("%d child-write arms count a failure, the reviewed count is 14 (twelve child upserts, the review link and the approvals)", n)
	}
	if n := strings.Count(collectorSrc, "p.absentParents++"); n != 6 {
		t.Errorf("%d absent-parent sites, the reviewed count is 6 (0.29.337: an event that names no parent is counted too)", n)
	}
	both := collectorSrc + srctest.StripGoComments(srctest.PackageSource(t, "internal/scheduler", 10))
	for _, field := range []string{"result.FailedRows += proc.FailedRows()", "result.FailedChildWrites += proc.FailedChildWrites()"} {
		if n := strings.Count(both, field); n != 3 {
			t.Errorf("%q appears %d times, the reviewed count is 3 (the early metadata processor, the one-shot collector, the scheduler)", field, n)
		}
	}
}
