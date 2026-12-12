// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/google/uuid"
)

// The profile enrichment's answers (contributor_enrichment_answers.go). The
// collector's own test (internal/collector, TestEnrichmentWritesNothingOf
// AnAnswerForAnotherAccount) drives a whole pass; these hold the store's
// function to what it promises by itself: what it costs, what a number is,
// and that a state that changes under it cannot make it write.

// enrichmentAnswer is what GitHub's profile lookup gives for an account.
func enrichmentAnswer(rowID string, number int64, login, company string) EnrichmentAnswer {
	return EnrichmentAnswer{CntrbID: rowID, Profile: model.Contributor{Login: login, Company: company,
		Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: number, Login: login}}}}
}

// The common pass (every answer is for the account its row carries) costs
// the batch upsert's statements, one stamp by primary key for each answer,
// and ONE statement for the pass: the question whose account each answer
// is. No statement but that one carries a rule.
func TestTheEnrichmentsCommonPassCostsTheBatchAndOneStatement(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	const answers = 3
	var pass []EnrichmentAnswer
	var batch []model.Contributor
	for i := 0; i < answers; i++ {
		f := newCountFixture(t, store, fmt.Sprintf("enrich-cost-%d", i))
		a := enrichmentAnswer(f.id, f.uid, f.login, "a company")
		pass, batch = append(pass, a), append(batch, a.Profile)
	}
	// Once, so that both measured runs meet the same stored state.
	if err := traced.UpsertContributorBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	sent.take()
	if err := traced.UpsertContributorBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	ofTheBatch := sent.takeTexts()
	report, err := traced.RecordEnrichmentAnswers(ctx, pass)
	if err != nil {
		t.Fatal(err)
	}
	if report != (EnrichmentAnswersReport{Written: answers}) {
		t.Errorf("report = %+v, want %d written and nothing else", report, answers)
	}
	got := sent.takeTexts()
	const stamp = "UPDATE aveloxis_data.contributors SET cntrb_last_enriched_at = NOW() WHERE cntrb_id = $1::uuid"
	want := append([]string{oneLine(answersForAnotherAccountSQL)}, ofTheBatch...)
	for i := 0; i < answers; i++ {
		want = append(want, stamp)
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("the pass sent %d statements, want the question, the batch's %d and %d stamps:\n got\n  %s\n want\n  %s",
			len(got), len(ofTheBatch), answers, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	for _, q := range got[1:] {
		if q != oneLine(knownHomesSQL) && len(rulesIn(q)) != 0 {
			t.Errorf("a statement of the common pass carries the rules %v:\n  %s", rulesIn(q), q)
		}
	}
	if len(rulesIn(got[0])) == 0 {
		t.Error("the pass's first statement carries no rule: it is not the question whose account each answer is")
	}
	for i := 0; i < answers; i++ {
		if got := pathsText(t, store, `SELECT cntrb_company || '|' || (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, pass[i].CntrbID); got != "a company|true" {
			t.Errorf("answer %d: its row reads company|stamped = %q", i, got)
		}
	}
	// No answers: nothing is sent.
	if report, err := traced.RecordEnrichmentAnswers(ctx, nil); err != nil || report != (EnrichmentAnswersReport{}) || len(sent.take()) != 0 {
		t.Errorf("no answers = (%+v, %v), want nothing done and nothing sent", report, err)
	}
}

// What counts as a number the offered row carries: a POSITIVE one, in the
// mirror, in an identity row, or as the row's own derived id. A mirror of 0
// (stored for "no number" before 0.29.215), a negative one or NULL is none,
// and so is a number of the other forge.
func TestAnEnrichmentAnswerIsAnotherAccountsOnlyByAPositiveNumberOfItsForge(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	examined := 0
	for _, c := range []struct {
		what    string
		id      func(own int64) string
		mirror  func(own int64) any
		glID    any
		another bool
	}{
		{"mirror NULL, a random id", nil, func(int64) any { return nil }, nil, false},
		{"mirror 0", nil, func(int64) any { return int64(0) }, nil, false},
		{"mirror negative", nil, func(int64) any { return int64(-7) }, nil, false},
		{"mirror holding the answer's number", nil, func(own int64) any { return own }, nil, false},
		{"mirror holding another number", nil, func(own int64) any { return own + 1 }, nil, true},
		{"a GitLab number only", nil, func(int64) any { return nil }, int64(77), false},
		{"at the derived id of another GitHub number", func(own int64) string { return detID(1, own+1) }, func(int64) any { return nil }, nil, true},
		{"at the derived id of a GitLab number", func(own int64) string { return detID(2, own+1) }, func(int64) any { return nil }, nil, false},
		{"at the answer's own derived id", func(own int64) string { return detID(1, own) }, func(int64) any { return nil }, nil, false},
	} {
		own, login := smallUserID(), pathsTag("enrich-number")
		id := uuid.New().String()
		if c.id != nil {
			id = c.id(own)
		}
		removeContributors(t, store, detID(1, own), detID(1, own+1), detID(2, own+1))
		seedRow(t, store, id, login, "", 0, c.mirror(own), c.glID, login, "")
		t.Cleanup(func() { removeCountRows(store, login) })
		report, err := store.RecordEnrichmentAnswers(ctx, []EnrichmentAnswer{enrichmentAnswer(id, own, login, "answered")})
		if err != nil {
			t.Fatalf("%s: %v", c.what, err)
		}
		want, wantCompany := EnrichmentAnswersReport{Written: 1}, "answered"
		if c.another {
			want, wantCompany = EnrichmentAnswersReport{AnotherAccount: 1}, ""
		}
		if report != want {
			t.Errorf("%s: report = %+v, want %+v", c.what, report, want)
		}
		if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != wantCompany+"|true" {
			t.Errorf("%s: the row reads company|stamped = %q, want %q", c.what, got, wantCompany+"|true")
		}
		if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid AND cntrb_id <> $2::uuid`, detID(1, own), id); n != 0 {
			t.Errorf("%s: a row was made for the answering account", c.what)
		}
		examined++
	}
	// An identity row of another GitHub number, and one of another forge.
	for _, c := range []struct {
		what     string
		platform model.Platform
		another  bool
	}{
		{"an identity row of another GitHub number", model.PlatformGitHub, true},
		{"an identity row of a GitLab number", model.PlatformGitLab, false},
	} {
		own, login := smallUserID(), pathsTag("enrich-ident")
		id := uuid.New().String()
		removeContributors(t, store, detID(1, own))
		seedRow(t, store, id, login, "", 0, nil, nil, login, "")
		seedIdentity(t, store, id, c.platform, own+1, login, "")
		t.Cleanup(func() { removeCountRows(store, login) })
		report, err := store.RecordEnrichmentAnswers(ctx, []EnrichmentAnswer{enrichmentAnswer(id, own, login, "answered")})
		if err != nil {
			t.Fatalf("%s: %v", c.what, err)
		}
		if (report.AnotherAccount == 1) != c.another || report.Written+report.AnotherAccount != 1 {
			t.Errorf("%s: report = %+v, want another account = %v", c.what, report, c.another)
		}
		examined++
	}
	// A row that carries TWO GitHub numbers (its own in the mirror, and the
	// identity row of a second account an earlier release attached): an
	// answer for either differs from a number the row carries, and nothing
	// of it is written. Such a row is not filled by the enrichment at all.
	for _, answersFor := range []string{"the mirror's account", "the attached account"} {
		own, login := smallUserID(), pathsTag("enrich-two")
		id := detID(1, own)
		removeContributors(t, store, detID(1, own+1))
		seedRow(t, store, id, login, "", 0, own, nil, login, "")
		seedIdentity(t, store, id, model.PlatformGitHub, own, login, "")
		seedIdentity(t, store, id, model.PlatformGitHub, own+1, login, "")
		t.Cleanup(func() { removeCountRows(store, login) })
		number := own
		if answersFor == "the attached account" {
			number = own + 1
		}
		report, err := store.RecordEnrichmentAnswers(ctx, []EnrichmentAnswer{enrichmentAnswer(id, number, login, "answered")})
		if err != nil {
			t.Fatal(err)
		}
		if want := (EnrichmentAnswersReport{AnotherAccount: 1}); report != want {
			t.Errorf("a row with two GitHub numbers, an answer for %s: report = %+v, want %+v", answersFor, report, want)
		}
		if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != "|true" {
			t.Errorf("a row with two GitHub numbers, an answer for %s: the row reads company|stamped = %q, want nothing written and the stamp", answersFor, got)
		}
		examined++
	}
	srctest.MinCount(t, "rows examined", examined, 13)
}

// Several answers in one pass, some for another account: each answer is
// judged against ITS row (the question is one statement over all of them,
// and its positions must come back to the right answers), an answer with
// no number in between takes no part in the question, and only the rows
// whose answer was theirs are written.
func TestAPassJudgesEachEnrichmentAnswerAgainstItsOwnRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	type offered struct {
		id, login string
		another   bool
	}
	var rows []offered
	var pass []EnrichmentAnswer
	for i, kind := range []string{"own", "another", "no number", "own", "another", "own"} {
		own, login := smallUserID(), pathsTag(fmt.Sprintf("enrich-pass-%d", i))
		id := detID(1, own)
		seedRow(t, store, id, login, "", 0, own, nil, login, "")
		seedIdentity(t, store, id, model.PlatformGitHub, own, login, "")
		t.Cleanup(func() { removeCountRows(store, login) })
		answer := enrichmentAnswer(id, own, login, "answered")
		switch kind {
		case "another":
			removeContributors(t, store, detID(1, own+1))
			answer = enrichmentAnswer(id, own+1, login, "answered")
		case "no number":
			answer = EnrichmentAnswer{CntrbID: id, Profile: model.Contributor{Login: login, Company: "answered"}}
		}
		rows, pass = append(rows, offered{id, login, kind == "another"}), append(pass, answer)
	}
	report, err := store.RecordEnrichmentAnswers(ctx, pass)
	if err != nil {
		t.Fatal(err)
	}
	if want := (EnrichmentAnswersReport{Written: 4, AnotherAccount: 2}); report != want {
		t.Errorf("report = %+v, want %+v", report, want)
	}
	for i, r := range rows {
		want := "answered|true"
		if r.another {
			want = "|true"
		}
		if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, r.id); got != want {
			t.Errorf("answer %d (another account's: %v): its row reads company|stamped = %q, want %q", i, r.another, got, want)
		}
	}
}

// An answer that names no account by number is written as a login alone
// always was (to the row that holds the login), and makes no row when
// nobody holds it.
func TestAnEnrichmentAnswerWithNoNumberMakesNoRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	login, id := pathsTag("enrich-nonumber"), uuid.New().String()
	seedRow(t, store, id, login, "", 0, nil, nil, login, "")
	t.Cleanup(func() { removeCountRows(store, login) })
	t.Cleanup(func() { removeCountRows(store, strings.ToUpper(login)) })
	held := EnrichmentAnswer{CntrbID: id, Profile: model.Contributor{Login: login, Company: "by login"}}
	free := EnrichmentAnswer{CntrbID: id, Profile: model.Contributor{Login: strings.ToUpper(login), Company: "nobody's"}}
	report, err := store.RecordEnrichmentAnswers(ctx, []EnrichmentAnswer{held, free})
	if err != nil {
		t.Fatal(err)
	}
	if want := (EnrichmentAnswersReport{Written: 1, NotObserved: 1}); report != want {
		t.Errorf("report = %+v, want %+v", report, want)
	}
	if got := pathsText(t, store, `SELECT cntrb_company FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != "by login" {
		t.Errorf("the row that holds the login reads company %q", got)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_login = $1`, strings.ToUpper(login)); n != 0 {
		t.Errorf("a row was made for a login nobody held")
	}
}

// The question whose account an answer is is asked ONCE, before the batch,
// and its answer can go stale: here the offered row carries no GitHub
// number when the question is asked, and takes ANOTHER account's number
// before the batch's write reaches it. The batch's own rules then refuse
// the row (decided with the row locked), the account's own row is the only
// place left for the answer, and the enrichment makes no row: nothing is
// written, and the answer is counted as one for an account never observed.
func TestAStaleEnrichmentQuestionCannotWriteOrMakeARow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	login, id := pathsTag("enrich-stale"), uuid.New().String()
	answering, taker := smallUserID(), smallUserID()
	seedRow(t, store, id, login, "", 0, nil, nil, login, "")
	t.Cleanup(func() { removeCountRows(store, login) })
	removeContributors(t, store, detID(1, answering))

	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, lockContributorRowSQL, id); err != nil {
		t.Fatal(err)
	}
	session, logged := sessionStore(t, store)
	type outcome struct {
		report EnrichmentAnswersReport
		err    error
	}
	result, ended := make(chan outcome, 1), make(chan struct{})
	go func() {
		report, err := session.RecordEnrichmentAnswers(ctx, []EnrichmentAnswer{enrichmentAnswer(id, answering, login, "the answer")})
		result <- outcome{report, err}
		close(ended)
	}()
	if !awaitLockWaiters(t, store, contributorInsertText, 1, ended) {
		t.Fatalf("the pass returned without waiting for the offered row: the fixture is not the case (%+v)", <-result)
	}
	if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET gh_user_id = $2 WHERE cntrb_id = $1::uuid`, id, taker); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := awaitResult(t, "the enrichment pass", result)
	if got.err != nil {
		t.Fatal(got.err)
	}
	if want := (EnrichmentAnswersReport{NotObserved: 1}); got.report != want {
		t.Errorf("report = %+v, want %+v", got.report, want)
	}
	if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || gh_user_id::text || '|' || (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != fmt.Sprintf("|%d|true", taker) {
		t.Errorf("the offered row reads company|gh_user_id|stamped = %q, want nothing of the answer on it, the other account's number, and the stamp", got)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, detID(1, answering)); n != 0 {
		t.Error("a contributors row was made for the answering account")
	}
	if owner := ownerOf(t, store, model.PlatformGitHub, answering); owner != "" {
		t.Errorf("an identity row was written for the answering account, on %s", owner)
	}
	if !strings.Contains(logged.String(), "would_make_a_row_for_an_account_never_observed=1") {
		t.Errorf("the pass did not say what it left unwritten:\n%s", logged.String())
	}
}

// A pass whose first statement fails writes and stamps nothing, and says so
// with an error: the next pass asks again.
func TestAnEnrichmentPassThatFailsStampsNothing(t *testing.T) {
	store := openTestStore(t)
	f := newCountFixture(t, store, "enrich-fails")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.RecordEnrichmentAnswers(cancelled, []EnrichmentAnswer{enrichmentAnswer(f.id, f.uid, f.login, "a company")}); err == nil {
		t.Fatal("RecordEnrichmentAnswers on a cancelled context = nil error")
	}
	if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || (cntrb_last_enriched_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, f.id); got != "|false" {
		t.Errorf("after a failed pass the row reads company|stamped = %q, want it untouched", got)
	}
}
