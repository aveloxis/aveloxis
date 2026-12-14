// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// Review 34, R34-1, at the pass. A noreply sender whose GitHub account's
// derived-id row is already soft-deleted, with no live row holding the
// account. Three ticks: the first answers that there is no stable identity
// and stamps the cooldown; the next two do not pick the sender again, so
// the dead row is not written again and nothing is searched again. Before,
// the answer was "merged away, retry next tick", never stamped: the dead
// row was written at every tick and such senders took the whole batch.
func TestTheSenderPassCoolsDownASenderWhoseAccountHasNoLiveRow(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	n := time.Now().UnixNano()%100_000_000 + 400_000_000
	login := "avdeadpass" + strconv.FormatInt(n, 10)
	email := strconv.FormatInt(n, 10) + "+" + login + "@users.noreply.github.com"
	id := db.GithubUUID(n).String()
	pool := store.Pool()
	clean := func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, email)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.mailing_list_sender_resolve WHERE sender_email = $1`, email)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.email_message WHERE sender_email = $1`, email)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	}
	clean()
	t.Cleanup(clean)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted, gh_user_id, gh_login, data_collection_date)
		VALUES ($1::uuid, $2, $3, 1, $4, $2, NOW() - interval '1 day')`, id, login, login+"@example.org", n)
	exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, id, n, login)
	for i := 0; i < mailingListSenderResolveMinMessages+1; i++ {
		exec(`INSERT INTO aveloxis_data.email_message (message_id_header, sender_email, data_source, platform_id, ml_system)
			VALUES ($1, $2, 'dev@_avdeadpass.invalid', 6, 'apache_ponymail') ON CONFLICT (message_id_header) DO NOTHING`,
			email+"-"+strconv.Itoa(i), email)
	}
	cands, err := store.GetMailingListSenderResolveCandidates(ctx, mailingListSenderResolveMinMessages, mailingListSenderResolveCooldown.Seconds(), mailingListSenderResolveBatch)
	if err != nil {
		t.Fatal(err)
	}
	picked := false
	for _, c := range cands {
		picked = picked || c.SenderEmail == email
	}
	if !picked {
		t.Fatalf("the sender is not among the %d candidates: the fixture is not the case", len(cands))
	}
	count := func(sql string) int {
		t.Helper()
		var k int
		if err := pool.QueryRow(ctx, sql, email, id).Scan(&k); err != nil {
			t.Fatal(err)
		}
		return k
	}
	s := &Scheduler{store: store, logger: logger}
	for tick := 0; tick < 3; tick++ {
		s.senderResolvePass(ctx)
		stamped := count(`SELECT COUNT(*) FROM aveloxis_ops.mailing_list_sender_resolve WHERE sender_email = $1 AND $2::text IS NOT NULL`)
		written := count(`SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $2::uuid AND data_collection_date > NOW() - interval '1 minute' AND $1::text IS NOT NULL`)
		if stamped != 1 {
			t.Errorf("tick %d: the sender has %d resolve rows, want 1 (the cooldown stamped)", tick, stamped)
		}
		if tick > 0 && written != 0 {
			t.Errorf("tick %d: the dead row was written again: the sender was picked again", tick)
		}
		exec(`UPDATE aveloxis_data.contributors SET data_collection_date = NOW() - interval '1 day' WHERE cntrb_id = $1::uuid`, id)
	}
}
