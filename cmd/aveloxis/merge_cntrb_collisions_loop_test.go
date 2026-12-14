// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// errSampledAgain is what the test's batch answers when the loop asks for a
// batch after the answers it was given: the loop sampled again.
var errSampledAgain = errors.New("the loop asked for another batch after a batch that merged nothing")

// mergeAnswer is one batch's answer.
type mergeAnswer struct {
	merged  int
	skipped []db.CntrbIDCollision
}

// scriptedMergeBatch answers the loop's batches in order and counts them.
func scriptedMergeBatch(answers []mergeAnswer, calls *int) mergeBatch {
	return func(_ context.Context, _ int) (int, []db.CntrbIDCollision, error) {
		*calls++
		if *calls > len(answers) {
			return 0, nil, errSampledAgain
		}
		a := answers[*calls-1]
		return a.merged, a.skipped, nil
	}
}

// merge-cntrb-collisions ends at the first batch that merges nothing
// (0.29.310, review round 2, ID2-F1). Before, it went on while a batch
// skipped any pair, on the reading that a skipped pair "is not sampled
// again"; a pair that is skipped for a reason that does not go away (the
// pair of a git-only host's number: mergeWinner names no winner for it)
// is sampled at every batch, and the command never ended. A batch that
// merges nothing would sample the same pairs again, so the loop stops
// there and reports the pairs that batch skipped, with a WARN.
func TestTheMergeLoopEndsAtABatchThatMergesNothing(t *testing.T) {
	stuck := db.CntrbIDCollision{LoserID: "l-id", LoserLogin: "stuck-loser", WinnerID: "w-id", WinnerLogin: "stuck-winner", PlatformID: 3, PlatformUserID: 7}
	gone := db.CntrbIDCollision{LoserID: "l2-id", LoserLogin: "raced-loser", WinnerID: "w2-id", WinnerLogin: "raced-winner", PlatformID: 1, PlatformUserID: 8}
	for _, c := range []struct {
		name       string
		answers    []mergeAnswer
		limit      int
		wantCalls  int
		wantMerged int
		wantLeft   []string // the loser logins the stop reports
		wantSkips  int
	}{
		{name: "a batch of skips only", answers: []mergeAnswer{{0, []db.CntrbIDCollision{stuck}}},
			wantCalls: 1, wantLeft: []string{"stuck-loser"}, wantSkips: 1},
		{name: "merges, then skips only", answers: []mergeAnswer{{2, []db.CntrbIDCollision{stuck, gone}}, {0, []db.CntrbIDCollision{stuck}}},
			wantCalls: 2, wantMerged: 2, wantLeft: []string{"stuck-loser"}, wantSkips: 3},
		{name: "drained", answers: []mergeAnswer{{3, nil}, {1, []db.CntrbIDCollision{gone}}, {0, nil}},
			wantCalls: 3, wantMerged: 4, wantSkips: 1},
		{name: "the cap", answers: []mergeAnswer{{2, nil}, {2, nil}}, limit: 4,
			wantCalls: 2, wantMerged: 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			calls := 0
			merged, skips, left, err := mergeCollisionBatches(context.Background(), logger, scriptedMergeBatch(c.answers, &calls), 2, c.limit)
			if err != nil {
				t.Fatalf("the loop: %v (after %d batches); the log:\n%s", err, calls, logs.String())
			}
			if calls != c.wantCalls || merged != c.wantMerged || skips != c.wantSkips {
				t.Errorf("batches %d, merged %d, skips %d; want %d, %d, %d", calls, merged, skips, c.wantCalls, c.wantMerged, c.wantSkips)
			}
			var leftLogins []string
			for _, p := range left {
				leftLogins = append(leftLogins, p.LoserLogin)
			}
			if fmt.Sprint(leftLogins) != fmt.Sprint(c.wantLeft) {
				t.Errorf("the pairs reported left are %v, want %v", leftLogins, c.wantLeft)
			}
			for _, login := range c.wantLeft {
				if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), login) {
					t.Errorf("the pair of %s is not reported with a WARN; the log:\n%s", login, logs.String())
				}
			}
			if len(c.wantLeft) == 0 && strings.Contains(logs.String(), "level=WARN") {
				t.Errorf("a run that left no pair warned:\n%s", logs.String())
			}
		})
	}
}

// The command runs the loop over the store's batch, and reports what it
// returns (pinned by source: the command needs a configuration and a
// database to run).
func TestTheMergeCommandRunsTheLoopOverTheStoresBatch(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runMergeCntrbCollisions("))
	for _, want := range []string{"db.MergeCntrbIDCollisionsBatch(", "mergeCollisionBatches("} {
		if !strings.Contains(body, want) {
			t.Errorf("runMergeCntrbCollisions does not call %s", want)
		}
	}
}

// The pair of a git-only host's number, run through the command's loop over
// the real batch (0.29.310, review round 2, ID2-F1; the reviewer's probe
// made a test): the loop ends, and the pair is not merged, nor reported as
// a merge plan's. Before the two fixes the batch sampled the pair and
// skipped it, every batch.
func TestTheMergeLoopEndsOverAPairOfAGitOnlyNumber(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	uid := int64(3_000_000_000) + int64(uuid.New().ID()%1_000_000_000)
	winner, loser := db.PlatformUUID(int(model.PlatformGenericGit), uid).String(), uuid.NewString()
	tag := "zzmergeloop-" + loser[:8]
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id = ANY($1::uuid[])`, []string{winner, loser})
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors_aliases WHERE cntrb_id = ANY($1::uuid[])`, []string{winner, loser})
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[])`, []string{winner, loser})
	})
	for _, row := range [][2]string{{winner, tag + "-w"}, {loser, tag + "-l"}} {
		if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, $2, 0)`, row[0], row[1]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`,
		loser, int16(model.PlatformGenericGit), uid, tag+"-l"); err != nil {
		t.Fatal(err)
	}

	calls := 0
	batch := func(ctx context.Context, n int) (int, []db.CntrbIDCollision, error) {
		calls++
		if calls > 3 {
			return 0, nil, errSampledAgain
		}
		return db.MergeCntrbIDCollisionsBatch(ctx, store, n)
	}
	_, _, left, err := mergeCollisionBatches(ctx, logger, batch, 500, 0)
	if err != nil {
		t.Fatalf("the loop did not end: %v (after %d batches); the log:\n%s", err, calls, logs.String())
	}
	for _, p := range left {
		if p.LoserID == loser {
			t.Errorf("the pair of a git-only number was sampled: %+v", p)
		}
	}
	var deleted int
	var owner string
	if err := pool.QueryRow(ctx, `SELECT COALESCE(c.cntrb_deleted, 0), ci.cntrb_id::text
		FROM aveloxis_data.contributors c JOIN aveloxis_data.contributor_identities ci ON ci.platform_id = $2 AND ci.platform_user_id = $3
		WHERE c.cntrb_id = $1::uuid`, loser, int16(model.PlatformGenericGit), uid).Scan(&deleted, &owner); err != nil {
		t.Fatal(err)
	}
	if deleted != 0 || owner != loser {
		t.Errorf("the pair was merged: loser deleted=%d, the identity row on %s", deleted, owner)
	}
}
