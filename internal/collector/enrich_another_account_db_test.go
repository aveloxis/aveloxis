// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/google/uuid"
)

// profilesByLogin is the GitHub profile lookup of the enrichment, answered
// from a table. A login it has no answer for fails WITHOUT an answer (the
// test database holds other thin contributors, which stay unmarked).
type profilesByLogin struct {
	platform.Client
	answers map[string]model.Contributor
	// gone: logins the forge answers about with "no such user".
	gone  map[string]bool
	asked []string
}

var errNotThisTestsLogin = errors.New("not a login of this test")

func (p *profilesByLogin) EnrichContributor(_ context.Context, login string) (*model.Contributor, error) {
	if p.gone[login] {
		p.asked = append(p.asked, login)
		return nil, fmt.Errorf("GET /users/%s: %w", login, platform.ErrNotFound)
	}
	a, ok := p.answers[login]
	if !ok {
		return nil, errNotThisTestsLogin
	}
	p.asked = append(p.asked, login)
	return &a, nil
}

// gitHubAnswer is what GET /users/{login} gives for an account.
func gitHubAnswer(number int64, login, company, email string) model.Contributor {
	return model.Contributor{Login: login, Company: company, Email: email, Canonical: email,
		Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: number, Login: login, Email: email}}}
}

// The GitHub profile enrichment asks GitHub by a row's cntrb_login, and a
// login is not an identity ("Login is not identity",
// docs/architecture/contributor-resolution.md): GitHub hands a freed login
// to the next account that asks. When the answer is ANOTHER account than
// the offered row carries, nothing of it is written anywhere (the account
// was never observed acting, and the row is not its), the row is stamped so
// that it is not asked again before the cooldown, and the pass says how
// many such answers it had. No contributors row is ever MADE by the
// enrichment. A row that carries no GitHub number takes the answer as it
// always did.
func TestEnrichmentWritesNothingOfAnAnswerForAnotherAccount(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	ctx := context.Background()
	var logged bytes.Buffer
	lg := slog.New(slog.NewTextHandler(&logged, nil))
	store, err := db.NewPostgresStore(ctx, dsn, lg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	text := func(sql string, args ...any) string {
		t.Helper()
		var s *string
		if err := pool.QueryRow(ctx, sql, args...).Scan(&s); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if s == nil {
			return "(no row)"
		}
		return *s
	}
	tag := fmt.Sprintf("zzenrich-%d", time.Now().UnixNano()%1_000_000_000)
	base := 3_000_000_000 + time.Now().UnixNano()%900_000_000
	number := func(n int64) int64 { return base + n }
	derived := func(n int64) string {
		id, err := db.GitHubUserContributorID(n)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	var ids []string
	t.Cleanup(func() {
		c := context.Background()
		for _, table := range []string{"contributors_aliases", "contributor_login_history", "contributor_identities", "contributors"} {
			if _, err := pool.Exec(c, `DELETE FROM aveloxis_data.`+table+` WHERE cntrb_id = ANY($1::uuid[])
				OR cntrb_id IN (SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login ILIKE $2 || '%' OR gh_login ILIKE $2 || '%')`, ids, tag); err != nil {
				t.Logf("cleanup of %s: %v", table, err)
			}
		}
	})
	// row stores a thin live contributor that the enrichment offers first
	// (the newest data_collection_date), with GitHub evidence for its login.
	row := func(id, login string, mirror any, email string) string {
		ids = append(ids, id)
		exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_user_id, cntrb_email, cntrb_deleted, data_collection_date)
			VALUES ($1::uuid, $2, $2, $3, $4, 0, NOW() + INTERVAL '1 day')`, id, login, mirror, email)
		return id
	}
	identity := func(id string, platformID int16, n int64, login string) {
		exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, id, platformID, n, login)
	}
	everything := func(id string) string {
		return text(`SELECT (SELECT (to_jsonb(c) - 'cntrb_last_enriched_at')::text FROM aveloxis_data.contributors c WHERE c.cntrb_id = $1::uuid)
			|| ' identities ' || COALESCE((SELECT string_agg(platform_id::text || ':' || platform_user_id::text || ':' || login, ',' ORDER BY platform_id, platform_user_id)
			                               FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid), '')
			|| ' aliases ' || (SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid)::text
			|| ' history ' || (SELECT COUNT(*) FROM aveloxis_data.contributor_login_history WHERE cntrb_id = $1::uuid)::text`, id)
	}
	stamped := func(id string) string {
		return text(`SELECT (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	}
	rowsAt := func(id string) string {
		return text(`SELECT COUNT(*)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	}
	identityOwner := func(n int64) string {
		return text(`SELECT (SELECT cntrb_id::text FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1)`, n)
	}
	client := &profilesByLogin{answers: map[string]model.Contributor{}, gone: map[string]bool{}}

	// A login GitHub no longer knows: the forge answered about it, so the
	// ROW that was asked about is stamped, by its id (a second row holds
	// the same letters in another case and is not the one asked about).
	goneLogin := tag + "-gone"
	gone := row(uuid.New().String(), goneLogin, nil, "")
	goneTwin := row(uuid.New().String(), strings.ToUpper(goneLogin), nil, "")
	exec(`UPDATE aveloxis_data.contributors SET cntrb_last_enriched_at = NULL, cntrb_company = 'not thin' WHERE cntrb_id = $1::uuid`, goneTwin)
	client.gone[goneLogin] = true

	// The login changed hands: the offered row carries GitHub number A, in
	// each of the three places a row carries one, and GitHub answers for
	// the login with account B, which has no row.
	type refused struct {
		what   string
		id     string
		before string
		answer int64
	}
	var changedHands []refused
	for i, how := range []string{"in its mirror and an identity row", "in an identity row only", "as its derived id only", "in its mirror only"} {
		own, other := number(int64(10+2*i)), number(int64(11+2*i))
		login := fmt.Sprintf("%s-hands-%d", tag, i)
		var id string
		switch how {
		case "in its mirror and an identity row":
			id = row(derived(own), login, own, "")
			identity(id, 1, own, login)
		case "in an identity row only":
			id = row(uuid.New().String(), login, nil, "")
			identity(id, 1, own, login)
		case "as its derived id only":
			id = row(derived(own), login, nil, "")
		case "in its mirror only":
			id = row(uuid.New().String(), login, own, "")
		}
		ids = append(ids, derived(other))
		client.answers[login] = gitHubAnswer(other, login, "the company of the account that took the login", login+"@taker.example.org")
		changedHands = append(changedHands, refused{how, id, everything(id), other})
	}

	// The answering account HAS a row of its own (it was observed acting,
	// under the login it took). The answer is still not the offered row's,
	// and the enrichment did not ask about that other row: nothing of it
	// is written, there either.
	holderNumber, takerNumber := number(30), number(31)
	takenLogin := tag + "-taken"
	holder := row(derived(holderNumber), takenLogin, holderNumber, "")
	identity(holder, 1, holderNumber, takenLogin)
	taker := derived(takerNumber)
	ids = append(ids, taker)
	exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_user_id, cntrb_deleted, cntrb_company, data_collection_date)
		VALUES ($1::uuid, '', $2, $3, 0, 'its own', NOW() - INTERVAL '1 day')`, taker, takenLogin, takerNumber)
	identity(taker, 1, takerNumber, takenLogin)
	client.answers[takenLogin] = gitHubAnswer(takerNumber, takenLogin, "the taker's company", "")
	holderBefore, takerBefore := everything(holder), everything(taker)

	// A row with NO GitHub number takes the answer, as before: its company,
	// the number in its mirror and the account's identity row.
	plainNumber, plainLogin := number(40), tag+"-plain"
	plain := row(uuid.New().String(), plainLogin, nil, "")
	client.answers[plainLogin] = gitHubAnswer(plainNumber, plainLogin, "the plain company", "")

	// A row that carries the SAME number as the answer takes it too.
	sameNumber, sameLogin := number(41), tag+"-same"
	same := row(derived(sameNumber), sameLogin, sameNumber, "")
	identity(same, 1, sameNumber, sameLogin)
	client.answers[sameLogin] = gitHubAnswer(sameNumber, sameLogin, "the same company", "")

	// Two answers the batch would have MADE a row for, though the offered
	// row carries no GitHub number: GitHub spells the login in another
	// letter case than the row holds it in (the row's login finds no row,
	// so the account's row is made at its derived id), and a row numbered
	// on GitLab whose address is not the answer's (rule 2 refuses the
	// adoption, so the account's own row is made). The enrichment makes no
	// row: nothing is written for either.
	casedNumber, casedLogin := number(50), tag+"-cased"
	cased := row(uuid.New().String(), casedLogin, nil, "")
	client.answers[casedLogin] = gitHubAnswer(casedNumber, strings.ToUpper(casedLogin), "the cased company", "")
	ids = append(ids, derived(casedNumber))
	otherForgeNumber, otherForgeLogin := number(51), tag+"-gitlab"
	otherForge := row(uuid.New().String(), otherForgeLogin, nil, otherForgeLogin+"@gitlab-user.example.org")
	exec(`UPDATE aveloxis_data.contributors SET gl_id = $2, gl_username = $3 WHERE cntrb_id = $1::uuid`, otherForge, number(52), otherForgeLogin)
	client.answers[otherForgeLogin] = gitHubAnswer(otherForgeNumber, otherForgeLogin, "the github company", otherForgeLogin+"@github-user.example.org")
	ids = append(ids, derived(otherForgeNumber))
	casedBefore, otherForgeBefore := everything(cased), everything(otherForge)

	logged.Reset()
	wrote := EnrichThinContributors(ctx, store, db.NewContributorResolver(store), client, lg)

	if len(client.asked) != len(client.answers)+len(client.gone) {
		t.Fatalf("GitHub was asked about %d of this test's %d logins: the fixture rows were not all offered (%v)", len(client.asked), len(client.answers)+len(client.gone), client.asked)
	}
	if got := stamped(gone); got != "true" {
		t.Error("the row whose login GitHub no longer knows was not stamped: it is asked again at every pass")
	}
	if got := stamped(goneTwin); got != "false" {
		t.Error("a row that was not asked about was stamped for the login GitHub no longer knows")
	}
	for _, r := range changedHands {
		if got := everything(r.id); got != r.before {
			t.Errorf("the row that carries its number %s was written from an answer for another account:\n before %s\n after  %s", r.what, r.before, got)
		}
		if got := stamped(r.id); got != "true" {
			t.Errorf("the row that carries its number %s was not stamped: it is asked again at every pass", r.what)
		}
		if got := rowsAt(derived(r.answer)); got != "0" {
			t.Errorf("number %s: a contributors row was made for the answering account, which was never observed acting", r.what)
		}
		if got := identityOwner(r.answer); got != "(no row)" {
			t.Errorf("number %s: an identity row was written for the answering account (on %s)", r.what, got)
		}
	}
	if got := everything(holder); got != holderBefore {
		t.Errorf("the holder of the taken login was written:\n before %s\n after  %s", holderBefore, got)
	}
	if got := stamped(holder); got != "true" {
		t.Error("the holder of the taken login was not stamped")
	}
	if got := everything(taker); got != takerBefore {
		t.Errorf("the answering account's own row was written, though the enrichment asked about another row:\n before %s\n after  %s", takerBefore, got)
	}
	if got := stamped(taker); got != "false" {
		t.Error("the answering account's own row was stamped, though it was not the row asked about")
	}

	if got, want := text(`SELECT cntrb_company || '|' || gh_user_id::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, plain), fmt.Sprintf("the plain company|%d", plainNumber); got != want {
		t.Errorf("the row with no GitHub number reads company|gh_user_id = %q after its answer, want %q", got, want)
	}
	if got := identityOwner(plainNumber); got != plain {
		t.Errorf("the identity row of the account that answered for the row with no number is on %s, want that row, %s", got, plain)
	}
	if got := text(`SELECT cntrb_company FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, same); got != "the same company" {
		t.Errorf("the row whose number is the answer's reads company %q", got)
	}
	for _, id := range []string{plain, same} {
		if got := stamped(id); got != "true" {
			t.Errorf("row %s took its answer and was not stamped", id)
		}
	}

	for _, c := range []struct {
		what, id, before string
		answer           int64
	}{
		{"whose login GitHub spells in another letter case", cased, casedBefore, casedNumber},
		{"numbered on GitLab with another address", otherForge, otherForgeBefore, otherForgeNumber},
	} {
		if got := rowsAt(derived(c.answer)); got != "0" {
			t.Errorf("the row %s: the enrichment MADE a contributors row for the answering account", c.what)
		}
		if got := identityOwner(c.answer); got != "(no row)" {
			t.Errorf("the row %s: an identity row was written for the answering account (on %s)", c.what, got)
		}
		if got := everything(c.id); got != c.before {
			t.Errorf("the row %s was written:\n before %s\n after  %s", c.what, c.before, got)
		}
		if got := stamped(c.id); got != "true" {
			t.Errorf("the row %s was not stamped", c.what)
		}
	}

	if wrote != 2 {
		t.Errorf("EnrichThinContributors = %d, want 2: the two contributors whose answers were written", wrote)
	}
	// One aggregate line for the pass, with the two counts.
	const line = "answers that were not the offered contributor's"
	if n := strings.Count(logged.String(), line); n != 1 {
		t.Fatalf("the pass logged %d lines about answers it did not write, want one:\n%s", n, logged.String())
	}
	for _, want := range []string{"answer_is_another_account=5", "would_make_a_row_for_an_account_never_observed=2"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("the pass's line does not say %s:\n%s", want, logged.String())
		}
	}
}
