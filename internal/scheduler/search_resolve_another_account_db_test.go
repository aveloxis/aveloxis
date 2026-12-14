// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// addressSearch is a GitHub client of which only the user search by address
// answers: with the account the test gave for an address, after running the
// hook the test gave for it; with no hit for any other address.
type addressSearch struct {
	platform.Client
	mu      sync.Mutex
	answers map[string]searchAnswer
	asked   []string
}

type searchAnswer struct {
	login  string
	id     int64
	before func()
}

func (a *addressSearch) SearchUserByEmail(_ context.Context, email string) (string, int64, error) {
	a.mu.Lock()
	a.asked = append(a.asked, email)
	ans, ok := a.answers[email]
	a.mu.Unlock()
	if !ok {
		return "", 0, nil
	}
	if ans.before != nil {
		ans.before()
	}
	return ans.login, ans.id, nil
}

// The address search, end to end with the real store and the real loop.
//
// A person is observed as an issue author: the resolver makes the row at
// the person's derived id. GitHub's user search by address returns the FIRST
// account with that public address, of any type, and an organisation the
// person owns has the same one. Before the login rules the person's row was
// a candidate (its gh_user_id was empty), the organisation was returned for
// it, and the link wrote the organisation's number and login into the
// person's row and gave it a second GitHub identity row.
//
// Now: the person's row is not asked about at all. And a row that becomes
// another account's between the candidate query and the link (the hook
// below attaches a numbered identity while the search is out) is refused by
// the store, which the loop counts and reports in one line.
func TestTheAddressSearchLoopNeverLinksAnAccountToAnotherAccountsRow(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := store.Pool().Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	text := func(sql string, args ...any) string {
		t.Helper()
		var s *string
		if err := store.Pool().QueryRow(ctx, sql, args...).Scan(&s); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if s == nil {
			return ""
		}
		return *s
	}

	// Numbers and names nobody else in the test database has.
	base := time.Now().UnixNano()%1_000_000_000 + 3_000_000_000
	person, organisation, raced, other := base, base+1, base+2, base+3
	tag := fmt.Sprintf("zzsearch-%d", base)
	personAddr, racedAddr := tag+"-person@example.org", tag+"-raced@example.org"
	const gh = int(model.PlatformGitHub)
	personRow := db.PlatformUUID(gh, person).String()
	racedRow := "00000000-0000-4000-8000-" + fmt.Sprintf("%012d", base)
	t.Cleanup(func() {
		c := context.Background()
		ids := []string{personRow, racedRow, db.PlatformUUID(gh, organisation).String(), db.PlatformUUID(gh, other).String()}
		for _, table := range []string{"contributors_aliases", "contributor_login_history", "contributor_identities", "contributors"} {
			_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.`+table+` WHERE cntrb_id = ANY($1::uuid[])`, ids)
		}
	})

	// (1) The person, as the collection of an issue makes it.
	if got, err := db.NewContributorResolver(store).Resolve(ctx, int16(gh), person, tag, "A Person", personAddr, "", "", "N", "User"); err != nil || got != personRow {
		t.Fatalf("Resolve = (%s, %v), want the row at the derived id, %s", got, err, personRow)
	}
	// An email-only row, which IS a candidate.
	exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, racedRow, racedAddr)

	search := &addressSearch{answers: map[string]searchAnswer{
		// (3) An organisation with the person's public address.
		personAddr: {login: tag + "-org", id: organisation},
		// While the search for this row is out, another session makes it
		// the row of a numbered GitHub account.
		racedAddr: {login: tag + "-other", id: other, before: func() {
			exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, racedRow, raced, tag+"-raced")
		}},
	}}
	var logs bytes.Buffer
	s := &Scheduler{store: store, ghClient: search, logger: slog.New(slog.NewTextHandler(&logs, nil)),
		ghKeys: platform.NewKeyPool([]string{"k"}, slog.New(slog.NewTextHandler(io.Discard, nil)))}

	// (2)-(4) One cycle of the loop. The two rows are the newest in the
	// table, so they are inside its batch.
	s.runSearchResolve(ctx)

	asked := strings.Join(search.asked, " ")
	if strings.Contains(asked, personAddr) {
		t.Errorf("the loop searched GitHub for the address of a row that already is a numbered GitHub user (%s)", personRow)
	}
	if !strings.Contains(asked, racedAddr) {
		t.Fatalf("the loop did not search for the email-only row's address: it is not in this cycle's batch, the test proves nothing (asked: %d addresses)", len(search.asked))
	}
	mirror := func(id string) string {
		return text(`SELECT COALESCE(gh_user_id::text, 'NULL') || '|' || gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	}
	if got, want := mirror(personRow), fmt.Sprintf("%d|%s", person, tag); got != want {
		t.Errorf("the person's row has the GitHub mirror %q, want its own account, %q", got, want)
	}
	owners := func(uid int64) string {
		return text(`SELECT (SELECT cntrb_id::text FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1)`, uid)
	}
	if got := owners(organisation); got != "" {
		t.Errorf("the organisation's identity row was made, on %s: it was not observed doing anything", got)
	}
	// The row that became another account's during the search.
	if got := mirror(racedRow); got != "NULL|" {
		t.Errorf("the row that became account %d's has the mirror %q after the link of account %d, want it untouched", raced, got, other)
	}
	if got := owners(other); got != "" {
		t.Errorf("account %d's identity row was made, on %s", other, got)
	}
	if got := text(`SELECT (cntrb_last_search_attempted_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, racedRow); got != "true" {
		t.Errorf("the refused link left no attempt stamp")
	}
	refusals := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "belongs to another numbered GitHub account") {
			refusals++
			if !strings.Contains(line, "refused=1") || !strings.Contains(line, racedRow) {
				t.Errorf("the refusal line does not carry the count and the first row: %s", line)
			}
		}
	}
	if refusals != 1 {
		t.Errorf("%d log lines report the refused link, want the one aggregate line:\n%s", refusals, logs.String())
	}
	if strings.Contains(logs.String(), "failed to link contributor") {
		t.Errorf("the refused link was logged as a failure:\n%s", logs.String())
	}
}
