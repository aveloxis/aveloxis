// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"testing"
	"time"
)

// prResponseTimesSelect is the view's own SELECT, read from matviews.sql, so
// the test runs the shipped definition over seeded rows without building a
// materialized view in the shared test database.
func prResponseTimesSelect(t *testing.T) string {
	t.Helper()
	const head = "CREATE MATERIALIZED VIEW IF NOT EXISTS aveloxis_data.explorer_pr_response_times AS"
	i := strings.Index(matviewsSQL, head)
	if i < 0 {
		t.Fatal("explorer_pr_response_times is not defined in matviews.sql")
	}
	body := matviewsSQL[i+len(head):]
	j := strings.Index(body, ";\n")
	if j < 0 {
		t.Fatal("explorer_pr_response_times has no terminating semicolon")
	}
	return body[:j]
}

// The view counts a pull request's events once each, whatever its message
// count, and counts the events of a pull request with no message (0.30.3,
// external review of PR #270, finding 5). Joined to the messages before
// counting, as Augur's migration 26 did, one merge with three messages
// counted 3, and a pull request with no message had NULL for every event
// count. The message columns keep their formulas.
func TestPRResponseTimesCountsEachEventOnce(t *testing.T) {
	store, ctx := retentionConnect(t)
	t.Cleanup(store.Close)
	seed := newRetentionSeed(ctx, t, store)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_message_ref WHERE repo_id = $1`, seed.repoID)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_events WHERE repo_id = $1`, seed.repoID)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.messages WHERE repo_id = $1`, seed.repoID)
	})
	author := seed.contributor("_avret_prrt_author", "User", 0)
	t0 := time.Date(2026, 3, 2, 10, 0, 0, 0, time.UTC)

	talked := seed.pr(author, t0)                     // two events, three messages
	quiet := seed.pr(author, t0.Add(time.Hour))       // two events, no message
	chatOnly := seed.pr(author, t0.Add(2*time.Hour))  // no event, two messages
	untouched := seed.pr(author, t0.Add(3*time.Hour)) // neither
	event := func(pr int64, action string) {
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.pull_request_events (pull_request_id, repo_id, platform_id, platform_event_id, action)
			VALUES ($1, $2, 1, $3, $4)`, pr, seed.repoID, seed.next(), action)
	}
	message := func(pr int64, at time.Time) {
		var msg int64
		if err := store.pool.QueryRow(ctx, `
			INSERT INTO aveloxis_data.messages (repo_id, platform_msg_id, platform_id, msg_timestamp)
			VALUES ($1, $2, 1, $3) RETURNING msg_id`, seed.repoID, seed.next(), at).Scan(&msg); err != nil {
			t.Fatalf("seed message: %v", err)
		}
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.pull_request_message_ref (pull_request_id, repo_id, msg_id) VALUES ($1, $2, $3)`,
			pr, seed.repoID, msg)
	}
	event(talked, "merged")
	event(talked, "labeled")
	for i := 1; i <= 3; i++ {
		message(talked, t0.Add(time.Duration(i)*time.Minute))
	}
	event(quiet, "merged")
	event(quiet, "closed")
	message(chatOnly, t0.Add(2*time.Hour+time.Minute))
	message(chatOnly, t0.Add(2*time.Hour+3*time.Minute))

	rows, err := store.pool.Query(ctx, `
		SELECT pr_src_id, merged_count, labeled_count, closed_count, comment_count, first_response_time
		  FROM (`+prResponseTimesSelect(t)+`) v
		 WHERE repo_id = $1`, seed.repoID)
	if err != nil {
		t.Fatalf("run the view's SELECT: %v", err)
	}
	type got struct {
		merged, labeled, closed, comments sql.NullInt64
		first                             sql.NullTime
	}
	byPR := map[int64]got{}
	var platformIDs = map[int64]int64{}
	for rows.Next() {
		var src int64
		var g got
		if err := rows.Scan(&src, &g.merged, &g.labeled, &g.closed, &g.comments, &g.first); err != nil {
			t.Fatalf("scan: %v", err)
		}
		byPR[src] = g
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	for _, pr := range []int64{talked, quiet, chatOnly, untouched} {
		var src int64
		if err := store.pool.QueryRow(ctx, `SELECT platform_pr_id FROM aveloxis_data.pull_requests WHERE pull_request_id = $1`, pr).Scan(&src); err != nil {
			t.Fatalf("platform id: %v", err)
		}
		platformIDs[pr] = src
	}
	n := func(v sql.NullInt64) string {
		if !v.Valid {
			return "NULL"
		}
		return strconv.FormatInt(v.Int64, 10)
	}

	if g := byPR[platformIDs[talked]]; n(g.merged) != "1" || n(g.labeled) != "1" || n(g.comments) != "3" {
		t.Errorf("one merge, one label, three messages: merged %s, labeled %s, comments %s; want 1, 1, 3",
			n(g.merged), n(g.labeled), n(g.comments))
	}
	if g := byPR[platformIDs[talked]]; !g.first.Valid || !g.first.Time.Equal(t0.Add(time.Minute)) {
		t.Errorf("first response = %v; want the first message's time", g.first)
	}
	if g := byPR[platformIDs[quiet]]; n(g.merged) != "1" || n(g.closed) != "1" || n(g.labeled) != "0" || n(g.comments) != "NULL" {
		t.Errorf("events with no message: merged %s, closed %s, labeled %s, comments %s; want 1, 1, 0, NULL",
			n(g.merged), n(g.closed), n(g.labeled), n(g.comments))
	}
	if g := byPR[platformIDs[chatOnly]]; n(g.merged) != "NULL" || n(g.comments) != "2" {
		t.Errorf("messages with no event: merged %s, comments %s; want NULL, 2", n(g.merged), n(g.comments))
	}
	if g, ok := byPR[platformIDs[untouched]]; !ok || n(g.merged) != "NULL" || n(g.comments) != "NULL" {
		t.Errorf("a pull request with neither: present %v, merged %s, comments %s; want a row with NULLs", ok, n(g.merged), n(g.comments))
	}
}
