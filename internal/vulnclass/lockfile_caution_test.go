// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The lockfile caution (0.29.214; operator, 2026-11-20): a repository whose
// lockfiles went unread at the last analysis says so on its pages, in one of
// two sentences; every other repository says nothing.
func TestTheLockfileCautionIsSaidInTwoCasesAndNoOther(t *testing.T) {
	read := time.Date(2026, 11, 2, 9, 30, 0, 0, time.UTC)
	view := func(at *time.Time, reason string, hasRow bool) *CoverageView {
		// Analysed and scanned later than the lockfiles were read: neither
		// date is the lockfiles'.
		later := read.Add(48 * time.Hour)
		v := Coverage(CoverageInputs{HasRow: hasRow, ScanStamp: &later,
			Coverage: model.DependencyCoverage{AnalysedAt: &later, ScanAttemptAt: &later, LockfilesLastRead: at, LockfilesUnreadReason: reason}})
		return &v
	}
	// Behind: lockfile rows are stored, read on that date.
	v := view(&read, model.InventoryAttemptReadMemoryLimit, true)
	if v.LockfilesUnread == nil || v.LockfilesUnread.Reason != model.InventoryAttemptReadMemoryLimit || v.LockfilesUnread.LastReadAt == nil || !v.LockfilesUnread.LastReadAt.Equal(read) {
		t.Fatalf("behind: %+v", v.LockfilesUnread)
	}
	if got, want := CoverageLockfileCaution(v), "Lockfiles last read 2026-11-02; the latest read did not finish (reading them took more memory than allowed). Versions and transitive dependencies may be out of date."; got != want {
		t.Errorf("behind:\n got %q\nwant %q", got, want)
	}
	// Never read.
	v = view(nil, model.InventoryAttemptReadCPULimit, true)
	if got, want := CoverageLockfileCaution(v), "Lockfiles could not be read (reading them took more processor time than allowed). Transitive dependencies are not checked."; got != want {
		t.Errorf("never read:\n got %q\nwant %q", got, want)
	}
	if v.LockfilesUnread == nil || v.LockfilesUnread.LastReadAt != nil {
		t.Errorf("never read: %+v; want a reason and no date", v.LockfilesUnread)
	}
	// Nothing otherwise: read at the last analysis; no record at all; no
	// lockfiles; a nil view; a reason on a row the reader says it has not.
	for name, v := range map[string]*CoverageView{
		"read":            view(&read, "", true),
		"nothing known":   view(nil, "", true),
		"no record":       view(&read, model.InventoryAttemptReadFailed, false),
		"nil":             nil,
		"an older answer": {},
	} {
		if got := CoverageLockfileCaution(v); got != "" {
			t.Errorf("%s: a caution where none applies: %q", name, got)
		}
		if v != nil && v.LockfilesUnread != nil {
			t.Errorf("%s: the view carries %+v", name, v.LockfilesUnread)
		}
	}
}

// Every reason the store accepts has words of its own, about lockfiles
// ("them"), and none is shown as its stored value. A reason this release
// does not know is shown as written.
func TestEveryLockfileUnreadReasonHasItsWording(t *testing.T) {
	if len(model.LockfileUnreadReasons()) != 8 {
		t.Fatalf("model lists %d reasons", len(model.LockfileUnreadReasons()))
	}
	seen := map[string]bool{}
	for _, r := range model.LockfileUnreadReasons() {
		w := LockfileUnreadReasonWording(r)
		if w == "" || w == r || seen[w] {
			t.Errorf("reason %q has no wording of its own: %q", r, w)
		}
		if strings.Contains(w, "manifest") {
			t.Errorf("reason %q is worded for manifests: %q", r, w)
		}
		seen[w] = true
	}
	// Each reason reads as a sentence inside both cautions, and neither
	// caution says the same thing twice (round 8: "Lockfiles could not be
	// read (they could not be read).").
	read := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	for _, r := range model.LockfileUnreadReasons() {
		for _, at := range []*time.Time{nil, &read} {
			got := CoverageLockfileCaution(&CoverageView{LockfilesUnread: &LockfilesUnread{Reason: r, LastReadAt: at}})
			inside := got[strings.Index(got, "(")+1 : strings.Index(got, ")")]
			if inside != LockfileUnreadReasonWording(r) || strings.Contains(strings.ToLower(got[:strings.Index(got, "(")]), strings.ToLower(inside)) {
				t.Errorf("reason %q: the caution repeats itself or lost its reason: %q", r, got)
			}
		}
	}
	if got, want := CoverageLockfileCaution(&CoverageView{LockfilesUnread: &LockfilesUnread{Reason: model.InventoryAttemptReadFailed}}), "Lockfiles could not be read (the reader failed). Transitive dependencies are not checked."; got != want {
		t.Errorf("never read, the reader failed:\n got %q\nwant %q", got, want)
	}
	if got, want := CoverageLockfileCaution(&CoverageView{LockfilesUnread: &LockfilesUnread{Reason: model.LockfileUnreadNotReached, LastReadAt: &read}}), "Lockfiles last read 2026-11-02; the latest read did not finish (the reader was stopped before it reached them). Versions and transitive dependencies may be out of date."; got != want {
		t.Errorf("behind, not reached:\n got %q\nwant %q", got, want)
	}
	if LockfileUnreadReasonWording("later_reason") != "later_reason" {
		t.Error("an unknown reason must be shown as written")
	}
	if got := CoverageLockfileCaution(&CoverageView{LockfilesUnread: &LockfilesUnread{Reason: "later_reason"}}); got != "Lockfiles could not be read (later_reason). Transitive dependencies are not checked." {
		t.Errorf("unknown reason: %q", got)
	}
}

// The date is the day in UTC, on the page and in the API, whatever zone the
// time arrived in (the database driver hands times in the local zone): 23:30
// in New York on the 1st is the 2nd.
func TestTheLockfileCautionDatesInUTC(t *testing.T) {
	ny := time.FixedZone("EST", -5*3600)
	local := time.Date(2026, 11, 1, 23, 30, 0, 0, ny)
	later := local.Add(48 * time.Hour)
	v := Coverage(CoverageInputs{HasRow: true, ScanStamp: &later,
		Coverage: model.DependencyCoverage{AnalysedAt: &later, ScanAttemptAt: &later, LockfilesLastRead: &local, LockfilesUnreadReason: model.InventoryAttemptReadTimedOut}})
	if got := CoverageLockfileCaution(&v); !strings.HasPrefix(got, "Lockfiles last read 2026-11-02;") {
		t.Errorf("the date is not the UTC day: %q", got)
	}
	// And a view built elsewhere (an API client's, a test's) with a local
	// time: the sentence still prints the UTC day.
	if got := CoverageLockfileCaution(&CoverageView{LockfilesUnread: &LockfilesUnread{Reason: "x", LastReadAt: &local}}); !strings.HasPrefix(got, "Lockfiles last read 2026-11-02;") {
		t.Errorf("the sentence's date is not the UTC day: %q", got)
	}
	body, err := json.Marshal(v.LockfilesUnread)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), `{"reason":"manifest_read_timed_out","last_read_at":"2026-11-02T04:30:00Z","lockfiles":null}`; got != want {
		t.Errorf("the API object:\n got %s\nwant %s", got, want)
	}
}

// last_read_at is ALWAYS sent: null when no lockfile row is stored. A
// client tells the two cautions apart by it, so an absent key and a null
// must not be two things.
func TestTheLockfilesUnreadObjectAlwaysCarriesItsDate(t *testing.T) {
	body, err := json.Marshal(LockfilesUnread{Reason: model.InventoryAttemptReadFailed})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(body), `{"reason":"manifest_read_failed","last_read_at":null,"lockfiles":null}`; got != want {
		t.Errorf("never read:\n got %s\nwant %s", got, want)
	}
	// And the view always carries the key, null when there is no caution.
	whole, err := json.Marshal(CoverageView{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(whole), `"lockfiles_unread":null`) {
		t.Errorf("a view with no caution does not send lockfiles_unread: %s", whole)
	}
}

// The lockfiles too large to read, with their sizes (0.29.306): listed for
// the reason that says some were, from the record's failed lockfiles that
// carry a size; null when none does (a record from before 0.29.306) and
// under every other reason (the row limit's included: that reading stored
// nothing, so the failed lockfiles on the record are an earlier reading's).
func TestTheLockfilesTooLargeAreListedForTheirReasonOnly(t *testing.T) {
	read := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	big, small := int64(300<<20), int64(0)
	failed := []model.ManifestFailure{
		{Path: "web/yarn.lock", Kind: "yarn.lock", Reason: model.ManifestFailedRead, RowsCarried: 4,
			TooLarge: &model.FileTooLarge{SizeBytes: &big, LimitBytes: 146 << 20}},
		{Path: "bad/Cargo.lock", Kind: "Cargo.lock", Reason: model.ManifestFailedParse, RowsCarried: 2},
		{Path: "unread/go.sum", Kind: "go.sum", Reason: model.ManifestFailedRead},
		{Path: "grew/pnpm-lock.yaml", Kind: "pnpm-lock.yaml", Reason: model.ManifestFailedRead, TooLarge: &model.FileTooLarge{LimitBytes: 0}},
		{Path: "empty/yarn.lock", Kind: "yarn.lock", Reason: model.ManifestFailedRead, TooLarge: &model.FileTooLarge{SizeBytes: &small}},
	}
	view := func(reason string, failed []model.ManifestFailure) CoverageView {
		in := covCase{outcome: model.ScanSent, stamp: true, analysed: true}.inputs()
		in.Coverage.LockfilesUnreadReason, in.Coverage.LockfilesLastRead, in.Coverage.LockfilesFailed = reason, &read, failed
		return Coverage(in)
	}
	v := view(model.LockfileUnreadTooLarge, failed)
	body, err := json.Marshal(v.LockfilesUnread)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"reason":"lockfiles_too_large","last_read_at":"2026-11-02T00:00:00Z","lockfiles":[` +
		`{"path":"web/yarn.lock","size_bytes":314572800,"limit_bytes":153092096},` +
		`{"path":"grew/pnpm-lock.yaml","size_bytes":null,"limit_bytes":0},` +
		`{"path":"empty/yarn.lock","size_bytes":0,"limit_bytes":0}]}`
	if string(body) != want {
		t.Errorf("too large:\n got %s\nwant %s", body, want)
	}
	// The sentence is the reason's, with no paths in it: the list is for
	// a client to draw.
	if got := CoverageLockfileCaution(&v); strings.Contains(got, "yarn.lock") || !strings.HasPrefix(got, "Some lockfiles could not be read (") {
		t.Errorf("the caution: %q", got)
	}
	// The list is the view's own: the record's failures are not shared.
	*v.LockfilesUnread.Lockfiles[0].SizeBytes = 1
	if big != 300<<20 {
		t.Error("the view's list writes through to the record")
	}
	for name, c := range map[string]struct {
		reason string
		failed []model.ManifestFailure
	}{
		"no size on the record":          {model.LockfileUnreadTooLarge, failed[1:3]},
		"no failed lockfile":             {model.LockfileUnreadTooLarge, nil},
		"the row limit":                  {model.LockfileUnreadRowsOverLimit, failed},
		"the memory limit":               {model.InventoryAttemptReadMemoryLimit, failed},
		"a reason this release lacks":    {"later_reason", failed},
		"the reader stopped before them": {model.LockfileUnreadNotReached, failed},
	} {
		v := view(c.reason, c.failed)
		body, _ := json.Marshal(v.LockfilesUnread)
		if v.LockfilesUnread == nil || v.LockfilesUnread.Lockfiles != nil || !strings.Contains(string(body), `"lockfiles":null`) {
			t.Errorf("%s: %s; want the caution with lockfiles null", name, body)
		}
	}
	// No caution, no list: the record's failures alone say nothing.
	if v := view("", failed); v.LockfilesUnread != nil {
		t.Errorf("no reason: %+v", v.LockfilesUnread)
	}
}

// The row limit's reason (0.29.306): its own words, and the sentences every
// reason but lockfiles_too_large has. That reading stored nothing, so it is
// dated as for any other reason (by the last reading that completed, or,
// when none is recorded, by when the stored rows were written): the dated
// sentence, where lockfiles_too_large can name no date.
func TestTheRowLimitsReasonHasItsWordsAndTheDatedSentence(t *testing.T) {
	read := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	words := LockfileUnreadReasonWording(model.LockfileUnreadRowsOverLimit)
	if words == model.LockfileUnreadRowsOverLimit || words == LockfileUnreadReasonWording(model.LockfileUnreadTooLarge) || strings.Contains(words, "memory") {
		t.Fatalf("the row limit's words: %q", words)
	}
	for _, c := range []struct {
		at   *time.Time
		want string
	}{
		{&read, "Lockfiles last read 2026-11-02; the latest read did not finish (" + words + "). Versions and transitive dependencies may be out of date."},
		{nil, "Lockfiles could not be read (" + words + "). Transitive dependencies are not checked."},
	} {
		in := covCase{outcome: model.ScanSent, stamp: true, analysed: true}.inputs()
		in.Coverage.LockfilesUnreadReason, in.Coverage.LockfilesLastRead = model.LockfileUnreadRowsOverLimit, c.at
		v := Coverage(in)
		if got := CoverageLockfileCaution(&v); got != c.want {
			t.Errorf("stored rows dated %v:\n got %q\nwant %q", c.at, got, c.want)
		}
		if v.CleanResult {
			t.Error("clean with the lockfiles refused for their rows")
		}
	}
}
