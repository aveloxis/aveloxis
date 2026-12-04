// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

type fakeGitLabEnrichStore struct {
	thin     []db.ThinGitLabContributor
	limit    int
	recorded []string
	failFor  string
}

func (f *fakeGitLabEnrichStore) GetThinGitLabContributors(_ context.Context, limit int) ([]db.ThinGitLabContributor, error) {
	f.limit = limit
	return f.thin, nil
}

func (f *fakeGitLabEnrichStore) RecordGitLabProfile(_ context.Context, cntrbID string, gitLabID int64, company, location string) (int64, error) {
	if cntrbID == f.failFor {
		return 0, fmt.Errorf("writing %s: %w", cntrbID, platform.ErrTransient)
	}
	f.recorded = append(f.recorded, fmt.Sprintf("%s|%d|%s|%s", cntrbID, gitLabID, company, location))
	return 1, nil
}

type fakeGitLabProfiles struct {
	asked   []int64
	answers map[int64]func() (*model.Contributor, error)
}

func (f *fakeGitLabProfiles) UserProfileByID(_ context.Context, id int64) (*model.Contributor, error) {
	f.asked = append(f.asked, id)
	return f.answers[id]()
}

func gitLabProfile(id int64, company, location string) func() (*model.Contributor, error) {
	return func() (*model.Contributor, error) {
		return &model.Contributor{Login: "someone", FullName: "Some One", Email: "leak@example.org", Company: company, Location: location,
			Identities: []model.ContributorIdentity{{Platform: model.PlatformGitLab, UserID: id, Login: "someone"}}}, nil
	}
}

// The GitLab half of the enrichment (0.29.283): each offered contributor is
// asked for by its GitLab id; a profile fills the row; "no such user" and
// an answer for another id stamp the cooldown and write nothing else; a
// write that fails is reported and the rest go on. Only the company and the
// location ever reach the store. A lookup with no answer stamps nothing,
// rests that contributor and does NOT end the pass (0.29.287); two in a row
// do, and what is behind them is not asked.
func TestEnrichThinGitLabContributors(t *testing.T) {
	transient := func(id int64) func() (*model.Contributor, error) {
		return func() (*model.Contributor, error) { return nil, fmt.Errorf("%w: /users/%d", platform.ErrTransient, id) }
	}
	store := &fakeGitLabEnrichStore{thin: []db.ThinGitLabContributor{
		{CntrbID: "a", GitLabID: 1}, {CntrbID: "c", GitLabID: 3}, {CntrbID: "b", GitLabID: 2}, {CntrbID: "d", GitLabID: 4},
		{CntrbID: "e", GitLabID: 5}, {CntrbID: "f", GitLabID: 6}, {CntrbID: "h", GitLabID: 8}, {CntrbID: "i", GitLabID: 9}, {CntrbID: "g", GitLabID: 7},
	}, failFor: "f"}
	client := &fakeGitLabProfiles{answers: map[int64]func() (*model.Contributor, error){
		1: gitLabProfile(1, "Example Co", "Lisbon"),
		2: func() (*model.Contributor, error) { return nil, fmt.Errorf("%w: /users/2", platform.ErrNotFound) },
		3: transient(3),
		4: gitLabProfile(999, "Someone Else Co", "Elsewhere"),
		5: gitLabProfile(5, "", ""),
		6: gitLabProfile(6, "Unwritten Co", ""),
		7: gitLabProfile(7, "Never Asked Co", ""),
		8: transient(8),
		9: transient(9),
	}}
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	rests := NewLookupRests(func() time.Time { return clock })
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	filled := EnrichThinGitLabContributors(context.Background(), store, client, rests, logger)
	if filled != 1 {
		t.Errorf("%d contributors filled, want 1 (only the first has a company or location that was written)", filled)
	}
	if store.limit != GitLabEnrichBatchSize {
		t.Errorf("asked the store for %d, want the batch size %d", store.limit, GitLabEnrichBatchSize)
	}
	if want := []int64{1, 3, 2, 4, 5, 6, 8, 9}; !reflect.DeepEqual(client.asked, want) {
		t.Errorf("ids asked %v, want %v: one lookup with no answer (3) does not end the pass, two in a row (8, 9) do", client.asked, want)
	}
	want := []string{"a|1|Example Co|Lisbon", "b|2||", "d|4||", "e|5||"}
	if !reflect.DeepEqual(store.recorded, want) {
		t.Errorf("recorded %v, want %v: nothing for a lookup with no answer (c, h, i), the one not reached (g) or the failed write (f), and nothing of another user's answer (d)", store.recorded, want)
	}
	out := logged.String()
	for _, need := range []string{"failed without an answer", "unanswered=3", "not_reached=1", "resting_and_skipped=0", "another user id", "answers=1", "could not be written", "failed=1 "} {
		if !strings.Contains(out, need) {
			t.Errorf("the log lacks %q:\n%s", need, out)
		}
	}
	if strings.Contains(out, "leak@example.org") || strings.Contains(out, "Some One") {
		t.Errorf("the log carries the profile's address or name:\n%s", out)
	}
	if n := strings.Count(out, "level=WARN"); n != 3 {
		t.Errorf("%d WARN lines, want 3 (one per kind, not one per contributor):\n%s", n, out)
	}

	// The next tick, inside the rests: the three that got no answer are NOT
	// asked again (the operator, 2026-11-29: not "recalling every time").
	// The one that was not reached is asked.
	client.asked, store.recorded, store.failFor = nil, nil, ""
	clock = clock.Add(30 * time.Minute)
	EnrichThinGitLabContributors(context.Background(), store, client, rests, logger)
	for _, id := range client.asked {
		if id == 3 || id == 8 || id == 9 {
			t.Errorf("contributor with GitLab id %d was asked again %s after a lookup with no answer; it rests for %s", id, 30*time.Minute, db.AdvisoryFetchBackoffUnit)
		}
	}
	if !slices.Contains(client.asked, int64(7)) {
		t.Errorf("the contributor the first pass did not reach was not asked in the second: asked %v", client.asked)
	}
	// After the rest it is asked again; a second failure rests it four
	// times as long, and an answer forgets it.
	clock = clock.Add(db.AdvisoryFetchBackoffUnit)
	client.asked = nil
	client.answers[3] = gitLabProfile(3, "Back Co", "")
	EnrichThinGitLabContributors(context.Background(), store, client, rests, logger)
	if !slices.Contains(client.asked, int64(3)) {
		t.Errorf("a rested contributor was not asked once its rest was over: asked %v", client.asked)
	}
	if rests.Resting("c") {
		t.Error("a contributor whose lookup was answered is still resting")
	}
}

// limitedGitLabEnrichStore answers GetThinGitLabContributors as the store
// does: the first limit rows of a fixed order.
type limitedGitLabEnrichStore struct {
	fakeGitLabEnrichStore
	all []db.ThinGitLabContributor
}

func (f *limitedGitLabEnrichStore) GetThinGitLabContributors(_ context.Context, limit int) ([]db.ThinGitLabContributor, error) {
	f.limit = limit
	return f.all[:min(limit, len(f.all))], nil
}

// A page the store serves whose rows all rest asks nobody, and the store
// serves the same rows at every tick (0.29.309, review round 1, IC-1): with
// a full batch of resting contributors at the head of the order, nobody
// behind them was ever asked until the rests ran out. The tick asks the
// store past the resting rows, asks at most the batch size, and says in
// the log when every row it was given rested.
func TestEnrichThinGitLabContributorsReadsPastTheRestingRows(t *testing.T) {
	clock := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	rests := NewLookupRests(func() time.Time { return clock })
	behind := 7
	store := &limitedGitLabEnrichStore{}
	client := &fakeGitLabProfiles{answers: map[int64]func() (*model.Contributor, error){}}
	for i := 1; i <= GitLabEnrichBatchSize+behind; i++ {
		id := int64(i)
		store.all = append(store.all, db.ThinGitLabContributor{CntrbID: fmt.Sprintf("c%d", i), GitLabID: id})
		client.answers[id] = gitLabProfile(id, "Co", "")
		if i <= GitLabEnrichBatchSize {
			rests.Unanswered(fmt.Sprintf("c%d", i)) // a whole batch at the head rests
		}
	}
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo}))
	filled := EnrichThinGitLabContributors(context.Background(), store, client, rests, logger)
	if filled != behind || len(client.asked) != behind {
		t.Errorf("asked %d and filled %d of the %d contributors behind a batch of resting ones, want all of them: the tick read only the resting batch", len(client.asked), filled, behind)
	}
	if want := GitLabEnrichBatchSize + GitLabEnrichBatchSize; store.limit != want {
		t.Errorf("asked the store for %d rows, want the batch size plus the %d resting: %d", store.limit, GitLabEnrichBatchSize, want)
	}

	// No more than a batch is asked in one tick, however many the store
	// gives past the resting rows: here the rests are of rows the store no
	// longer offers, so every row it gives is asked for, up to a batch.
	clock = clock.Add(db.AdvisoryFetchBackoffCap)
	client.asked = nil
	store.recorded = nil
	for i := range behind {
		rests.Unanswered(fmt.Sprintf("no-longer-thin-%d", i))
	}
	EnrichThinGitLabContributors(context.Background(), store, client, rests, logger)
	if want := GitLabEnrichBatchSize + behind; store.limit != want {
		t.Errorf("asked the store for %d rows, want %d: the batch plus the %d rests that have not run out (the first batch's have)", store.limit, want, behind)
	}
	if len(client.asked) != GitLabEnrichBatchSize {
		t.Errorf("one tick asked %d lookups, want the batch size %d: the store had more than a batch past the resting rows, and a tick asks no more than one", len(client.asked), GitLabEnrichBatchSize)
	}

	// Every row the store has rests: nobody is asked, and the log says so.
	only := &limitedGitLabEnrichStore{all: store.all[:3]}
	all := NewLookupRests(func() time.Time { return clock })
	for _, c := range only.all {
		all.Unanswered(c.CntrbID)
	}
	logged.Reset()
	client.asked = nil
	EnrichThinGitLabContributors(context.Background(), only, client, all, logger)
	if len(client.asked) != 0 {
		t.Errorf("asked %v while every contributor rests", client.asked)
	}
	if out := logged.String(); !strings.Contains(out, "every contributor offered is resting") || !strings.Contains(out, "resting=3") {
		t.Errorf("the log does not say that the whole page rested:\n%s", out)
	}
}

// The rest grows with the failures in a row, by the program's backoff, and
// is capped.
func TestLookupRestsBackOff(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	r := NewLookupRests(func() time.Time { return clock })
	if r.Resting("x") {
		t.Fatal("a key never seen is resting")
	}
	for failures, want := range []time.Duration{db.AdvisoryFetchBackoffUnit, 4 * db.AdvisoryFetchBackoffUnit, 9 * db.AdvisoryFetchBackoffUnit} {
		if got := r.Unanswered("x"); got != want {
			t.Errorf("failure %d rests %s, want %s", failures+1, got, want)
		}
		clock = clock.Add(want - time.Second)
		if !r.Resting("x") {
			t.Errorf("failure %d: not resting one second before its rest ends", failures+1)
		}
		clock = clock.Add(time.Second)
		if r.Resting("x") {
			t.Errorf("failure %d: still resting when its rest has ended", failures+1)
		}
	}
	for i := 0; i < 1000; i++ {
		r.Unanswered("y")
	}
	if got := r.Unanswered("y"); got != db.AdvisoryFetchBackoffCap {
		t.Errorf("after many failures the rest is %s, want the cap %s", got, db.AdvisoryFetchBackoffCap)
	}
	r.Answered("y")
	if r.Resting("y") || r.Unanswered("y") != db.AdvisoryFetchBackoffUnit {
		t.Error("an answer did not forget the failures")
	}
	if NewLookupRests(nil).Resting("z") {
		t.Error("the wall-clock form rests a key never seen")
	}
}

// A stop ends the pass: nothing more is asked, and nothing is logged as a
// failure.
func TestEnrichThinGitLabContributorsStopsAtAShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := &fakeGitLabEnrichStore{thin: []db.ThinGitLabContributor{{CntrbID: "a", GitLabID: 1}, {CntrbID: "b", GitLabID: 2}}}
	client := &fakeGitLabProfiles{answers: map[int64]func() (*model.Contributor, error){
		1: func() (*model.Contributor, error) { cancel(); return nil, fmt.Errorf("asking: %w", context.Canceled) },
		2: gitLabProfile(2, "X", "Y"),
	}}
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	rests := NewLookupRests(nil)
	EnrichThinGitLabContributors(ctx, store, client, rests, logger)
	if len(client.asked) != 1 || len(store.recorded) != 0 {
		t.Errorf("after a stop: asked %v, recorded %v; want one lookup and nothing written", client.asked, store.recorded)
	}
	if logged.Len() != 0 {
		t.Errorf("a stop was logged as a failure:\n%s", logged.String())
	}
	if rests.Resting("a") {
		t.Error("the lookup a stop ended was rested as if the user's lookup had failed")
	}
}
