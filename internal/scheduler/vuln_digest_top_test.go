// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

func topFinding(repo int64, vuln, pkg string, mut func(*db.TopDigestFinding)) db.TopDigestFinding {
	f := db.TopDigestFinding{Key: db.DigestKey{RepoID: repo, VulnID: vuln, PackageKey: pkg}, Mailable: true}
	f.RepoID, f.VulnID, f.Class = repo, vuln, "exposure"
	mut(&f)
	return f
}

func malicious(f *db.TopDigestFinding) { f.Malicious = true }

func exploitedBy(sources ...string) func(*db.TopDigestFinding) {
	return func(f *db.TopDigestFinding) { f.Exploited, f.ExploitedSources = true, sources }
}

// applyTopPlan is what a run that sent would leave: the state the next run
// reads. It lets a test follow several runs.
func applyTopPlan(st db.DigestTopState, plan topDigestPlan) db.DigestTopState {
	next := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true,
		MarkedSources: append(append([]string{}, st.MarkedSources...), plan.commit.MarkSources...), SourcesOver: st.SourcesOver}
	for k := range st.Sent {
		next.Sent[k] = true
	}
	for _, k := range plan.commit.Delete {
		delete(next.Sent, k)
	}
	for _, k := range append(append([]db.DigestKey{}, plan.commit.Mailed...), plan.commit.Recorded...) {
		next.Sent[k] = true
	}
	return next
}

func mailedIDs(plan topDigestPlan) []string {
	var out []string
	for _, f := range plan.mail {
		out = append(out, f.VulnID)
	}
	return out
}

// The red tests of summary/70, 5.4, on the plan alone.
func TestTopSectionIsMailedOnceByRecord(t *testing.T) {
	// The first run after the deploy, with flagged findings: none mailed,
	// all recorded.
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, Admitted: []db.TopDigestFinding{
		topFinding(1, "MAL-1", "npm|evil", malicious), topFinding(1, "ADV-KEV", "npm|lib", exploitedBy("kev"))},
		MarkedSources: []string{"kev"}}
	plan := planTopSection(st, 0)
	if len(plan.mail) != 0 || len(plan.commit.Recorded) != 2 || !plan.commit.Baseline {
		t.Fatalf("the baseline run: mail %v, recorded %v, baseline %v; want nothing mailed, both recorded", mailedIDs(plan), plan.commit.Recorded, plan.commit.Baseline)
	}
	st = applyTopPlan(st, plan)
	st.Admitted = []db.TopDigestFinding{
		topFinding(1, "MAL-1", "npm|evil", malicious), topFinding(1, "ADV-KEV", "npm|lib", exploitedBy("kev")),
		// Its advisory became exploited after the finding was detected.
		topFinding(2, "ADV-LATE", "npm|lib", exploitedBy("kev")),
		// A flagged finding with no determined version, detected after the baseline.
		topFinding(2, "MAL-2", "npm|any", func(f *db.TopDigestFinding) { f.Malicious, f.Class = true, "version_not_determined" }),
		// Two locked versions of one package: two findings, one key, one mail.
		topFinding(3, "MAL-3", "npm|twice", malicious), topFinding(3, "MAL-3", "npm|twice", malicious),
	}
	plan = planTopSection(st, 0)
	if got, want := mailedIDs(plan), []string{"ADV-LATE", "MAL-2", "MAL-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the next run mails %v, want %v: once each, and not the backlog", got, want)
	}
	if plan.commit.Baseline {
		t.Error("a second run takes the baseline again")
	}
	// And not again on the run after that.
	st2 := applyTopPlan(st, plan)
	st2.Admitted = st.Admitted
	if plan = planTopSection(st2, 0); len(plan.mail) != 0 || len(plan.commit.Recorded) != 0 || len(plan.commit.Delete) != 0 {
		t.Errorf("a run with nothing new: mail %v, recorded %v, deleted %v; want nothing", mailedIDs(plan), plan.commit.Recorded, plan.commit.Delete)
	}

	// A fact cleared and set again across two runs: mailed twice.
	st3 := st2
	st3.Admitted = st.Admitted[:2] // ADV-LATE, MAL-2 and MAL-3 are no longer admitted
	plan = planTopSection(st3, 0)
	if len(plan.commit.Delete) != 3 || len(plan.mail) != 0 {
		t.Fatalf("after the facts cleared: deleted %v, mail %v; want the three rows deleted", plan.commit.Delete, mailedIDs(plan))
	}
	st4 := applyTopPlan(st3, plan)
	st4.Admitted = st.Admitted
	if got := mailedIDs(planTopSection(st4, 0)); len(got) != 3 {
		t.Errorf("after the facts were set again: mail %v, want the three mailed a second time", got)
	}

	// A failed send records nothing, so the next run mails it. (The plan
	// is the same from the same state: nothing was committed but deletes.)
	if got := mailedIDs(planTopSection(st4, 0)); len(got) != 3 {
		t.Errorf("the run after a failed send mails %v, want the same three", got)
	}
}

// A repository that is gone or out of the queue: recorded, never mailed,
// also after it returns.
func TestTopSectionDoesNotMailAGoneRepositorysFindings(t *testing.T) {
	gone := topFinding(9, "MAL-1", "npm|evil", func(f *db.TopDigestFinding) { f.Malicious, f.Mailable = true, false })
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, Admitted: []db.TopDigestFinding{gone}}
	plan := planTopSection(st, 0)
	if len(plan.mail) != 0 || len(plan.commit.Recorded) != 1 {
		t.Fatalf("flagged while gone: mail %v, recorded %v; want recorded and not mailed", mailedIDs(plan), plan.commit.Recorded)
	}
	st = applyTopPlan(st, plan)
	back := gone
	back.Mailable = true
	st.Admitted = []db.TopDigestFinding{back}
	if plan = planTopSection(st, 0); len(plan.mail) != 0 {
		t.Errorf("the repository returned and its old finding was mailed: %v", mailedIDs(plan))
	}
	// One key with a gone and a live finding cannot exist (the key holds
	// the repository), but a key is mailed through a mailable finding
	// when it has one.
	st = db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, Admitted: []db.TopDigestFinding{gone, back}}
	if plan = planTopSection(st, 0); len(plan.mail) != 1 || !plan.mail[0].Mailable {
		t.Errorf("a key with one mailable finding: mail %+v", plan.mail)
	}
}

// A source's first load must not mail the fleet's long-standing exploited
// findings: while a source has no mark, what only it (or it and other
// unmarked sources) admits is recorded. The run that sees its load over
// records once more and then marks it.
func TestTopSectionHoldsBackASourcesFirstLoad(t *testing.T) {
	both := topFinding(1, "ADV-BOTH", "npm|a", exploitedBy("euvd", "kev"))
	onlyNew := topFinding(1, "ADV-EUVD", "npm|b", exploitedBy("euvd"))
	alsoMal := topFinding(1, "MAL-AND-EUVD", "npm|c", func(f *db.TopDigestFinding) {
		f.Malicious, f.Exploited, f.ExploitedSources = true, true, []string{"euvd"}
	})

	// A run between two batches of the first loads of BOTH sources: the
	// advisory both list must not escape because neither is its only source.
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, Admitted: []db.TopDigestFinding{both, onlyNew}}
	plan := planTopSection(st, 0)
	if len(plan.mail) != 0 || len(plan.commit.Recorded) != 2 || plan.heldForFirstLoad != 2 {
		t.Fatalf("two sources in first load: mail %v, recorded %v, counted for the log %d; want both recorded and counted", mailedIDs(plan), plan.commit.Recorded, plan.heldForFirstLoad)
	}
	// One source marked: what it lists is mailed, what only the unmarked
	// one lists is recorded; a malicious package is mailed whatever lists it.
	st = db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, MarkedSources: []string{"kev"},
		Admitted: []db.TopDigestFinding{both, onlyNew, alsoMal}}
	plan = planTopSection(st, 0)
	if got, want := mailedIDs(plan), []string{"ADV-BOTH", "MAL-AND-EUVD"}; !reflect.DeepEqual(got, want) {
		t.Errorf("one source marked: mail %v, want %v", got, want)
	}
	if len(plan.commit.Recorded) != 1 || plan.commit.Recorded[0].VulnID != "ADV-EUVD" {
		t.Errorf("recorded %v, want the finding only the unmarked source admits", plan.commit.Recorded)
	}
	// A first load that started and completed between two runs: this run
	// sees it over, still records under "unmarked", and writes the mark.
	st = db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, MarkedSources: []string{"kev"},
		SourcesOver: []string{"euvd", "kev"}, Admitted: []db.TopDigestFinding{onlyNew}}
	plan = planTopSection(st, 0)
	if len(plan.mail) != 0 || !reflect.DeepEqual(plan.commit.MarkSources, []string{"euvd"}) {
		t.Fatalf("the run that sees the load over: mail %v, marks %v; want nothing mailed and the source marked", mailedIDs(plan), plan.commit.MarkSources)
	}
	// From the next run on, what that source newly lists is mailed.
	st = applyTopPlan(st, plan)
	st.Admitted = []db.TopDigestFinding{onlyNew, topFinding(2, "ADV-EUVD-NEW", "npm|d", exploitedBy("euvd"))}
	if got, want := mailedIDs(planTopSection(st, 0)), []string{"ADV-EUVD-NEW"}; !reflect.DeepEqual(got, want) {
		t.Errorf("after the mark: mail %v, want %v", got, want)
	}
}

// A digest names no more top-section findings than its limit, and a
// finding it does not name is not recorded as mailed: the next digests
// name it (review round 2: it was recorded, and never named in any mail).
func TestTheTopSectionRecordsAsMailedOnlyWhatAMailNames(t *testing.T) {
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("MAL-%d", i)
		st.Admitted = append(st.Admitted, db.TopDigestFinding{
			VulnDigestItem: db.VulnDigestItem{RepoID: 1, VulnID: id, Malicious: true},
			Key:            db.DigestKey{RepoID: 1, VulnID: id, PackageKey: "npm|p"}, Mailable: true})
	}
	named := map[string]int{}
	runs := 0
	for ; runs < 10; runs++ {
		plan := planTopSection(st, 2)
		if len(plan.mail) == 0 {
			break
		}
		if len(plan.commit.Recorded) != 0 {
			t.Fatalf("run %d recorded %v without mailing: a finding left for later must have no record", runs, plan.commit.Recorded)
		}
		if len(plan.mail) > 2 || len(plan.commit.Mailed) != len(plan.mail) {
			t.Fatalf("run %d: %d named, %d recorded as mailed; want at most 2 and the same number", runs, len(plan.mail), len(plan.commit.Mailed))
		}
		if want := 5 - len(named) - len(plan.mail); plan.deferred != want {
			t.Errorf("run %d: %d left for later, want %d", runs, plan.deferred, want)
		}
		for _, f := range plan.mail {
			named[f.VulnID]++
		}
		for _, k := range plan.commit.Mailed {
			st.Sent[k] = true
		}
	}
	if runs != 3 || len(named) != 5 {
		t.Fatalf("%d runs named %d of the five findings; want all five over three runs", runs, len(named))
	}
	for id, n := range named {
		if n != 1 {
			t.Errorf("%s was named %d times, want once", id, n)
		}
	}
	// No limit: all at once, as before.
	st.Sent = map[db.DigestKey]bool{}
	if plan := planTopSection(st, 0); len(plan.mail) != 5 || plan.deferred != 0 {
		t.Errorf("with no limit: %d named, %d left; want 5 and 0", len(plan.mail), plan.deferred)
	}
}

// Past the limit the longest-detected findings are named first, whatever
// their place in the mail's order, so newer findings that sort earlier do
// not keep an older one waiting (review round 3).
func TestTheTopSectionNamesTheOldestFirstPastItsLimit(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true}
	// In the mail's order: a-new, b-new, z-old.
	for i, f := range []struct {
		id  string
		age time.Duration
	}{{"MAL-a-new", 0}, {"MAL-b-new", time.Hour}, {"MAL-z-old", 100 * time.Hour}} {
		st.Admitted = append(st.Admitted, db.TopDigestFinding{
			VulnDigestItem: db.VulnDigestItem{RepoID: int64(i + 1), VulnID: f.id, Malicious: true, FirstDetectedAt: base.Add(-f.age)},
			Key:            db.DigestKey{RepoID: int64(i + 1), VulnID: f.id, PackageKey: "npm|p"}, Mailable: true})
	}
	plan := planTopSection(st, 2)
	if got, want := mailedIDs(plan), []string{"MAL-b-new", "MAL-z-old"}; !reflect.DeepEqual(got, want) || plan.deferred != 1 {
		t.Errorf("named %v with %d waiting; want %v (the two detected longest ago, in the mail's order) and 1", got, plan.deferred, want)
	}
}

// A key waits by its OLDEST finding (review round 4): a second locked
// version detected today, whose row comes first in the mail's order, does
// not send the key to the back of the queue.
func TestAWaitingKeyKeepsItsPlaceWhenItGainsAFinding(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	key := func(i int64, id string) db.DigestKey { return db.DigestKey{RepoID: i, VulnID: id, PackageKey: "npm|p"} }
	row := func(i int64, id, purl string, at time.Time) db.TopDigestFinding {
		return db.TopDigestFinding{VulnDigestItem: db.VulnDigestItem{RepoID: i, VulnID: id, PackagePurl: purl, Malicious: true, FirstDetectedAt: at},
			Key: key(i, id), Mailable: true}
	}
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, Admitted: []db.TopDigestFinding{
		row(1, "MAL-old", "pkg:npm/p@1.10.0", base),                     // detected today, first in order
		row(1, "MAL-old", "pkg:npm/p@1.9.0", base.Add(-1000*time.Hour)), // the key's oldest
		row(2, "MAL-mid", "pkg:npm/p@1.0.0", base.Add(-10*time.Hour)),
		row(3, "MAL-new", "pkg:npm/p@1.0.0", base.Add(-5*time.Hour)),
	}}
	plan := planTopSection(st, 1)
	if got := mailedIDs(plan); len(got) != 1 || got[0] != "MAL-old" || plan.deferred != 2 {
		t.Errorf("named %v with %d waiting; want MAL-old, whose oldest finding is the longest detected, and 2", got, plan.deferred)
	}
}

// Every finding of a key the top section mails is kept out of the ordinary
// section, not only the one the line was drawn from (review round 5).
func TestTheTopSectionHidesEveryFindingOfAKeyItMails(t *testing.T) {
	row := func(repo int64, id, purl string) db.TopDigestFinding {
		return db.TopDigestFinding{VulnDigestItem: db.VulnDigestItem{RepoID: repo, VulnID: id, PackagePurl: purl, Malicious: true},
			Key: db.DigestKey{RepoID: repo, VulnID: id, PackageKey: "npm|p"}, Mailable: true}
	}
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true, Admitted: []db.TopDigestFinding{
		row(1, "MAL-1", "pkg:npm/p@1.0.0"), row(1, "MAL-1", "pkg:npm/p@2.0.0"), row(2, "MAL-2", "pkg:npm/p@1.0.0")}}
	plan := planTopSection(st, 1) // MAL-2 waits
	if len(plan.mail) != 1 {
		t.Fatalf("mailed %d lines, want one line for the key with two findings", len(plan.mail))
	}
	in := topSectionItems(st.Admitted, plan.commit.Mailed)
	for _, f := range st.Admitted[:2] {
		if !in[digestItemKey(f.VulnDigestItem)] {
			t.Errorf("%s of the mailed key would be listed again in the ordinary section", f.PackagePurl)
		}
	}
	if in[digestItemKey(st.Admitted[2].VulnDigestItem)] {
		t.Error("a finding of a key that WAITS is hidden from the ordinary section: nothing would count it in this mail")
	}
}

// The work directories other serve processes left are listed, never this
// process's own, and never anything else in the directory.
func TestOtherEnrichmentWorkDirsAreListed(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"aveloxis-enrich-11", "aveloxis-enrich-7", "aveloxis-enrich-99", "aveloxis-other", "unrelated"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "aveloxis-enrich-download.tmp"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	own := filepath.Join(dir, "aveloxis-enrich-99")
	got := otherEnrichmentWorkDirs(dir, own)
	want := []string{filepath.Join(dir, "aveloxis-enrich-11"), filepath.Join(dir, "aveloxis-enrich-7")}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("listed %v, want %v", got, want)
	}
	if left := otherEnrichmentWorkDirs(t.TempDir(), own); len(left) != 0 {
		t.Errorf("an empty directory lists %v", left)
	}
	for _, p := range want {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s was touched: the directories are reported, never removed (%v)", p, err)
		}
	}
}

// The keys that wait are handed on (0.29.277): the run names their findings
// first in the ordinary section, so a flagged finding that loses its flag
// before its turn in the top section has still been named by a mail.
func TestThePlanSaysWhichKeysWait(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true}
	for i, f := range []struct {
		id  string
		age time.Duration
	}{{"MAL-a-new", 0}, {"MAL-b-new", time.Hour}, {"MAL-z-old", 100 * time.Hour}} {
		st.Admitted = append(st.Admitted, db.TopDigestFinding{
			VulnDigestItem: db.VulnDigestItem{RepoID: int64(i + 1), VulnID: f.id, Malicious: true, FirstDetectedAt: base.Add(-f.age)},
			Key:            db.DigestKey{RepoID: int64(i + 1), VulnID: f.id, PackageKey: "npm|p"}, Mailable: true})
	}
	plan := planTopSection(st, 2)
	if len(plan.waiting) != 1 || plan.waiting[0].VulnID != "MAL-a-new" || plan.deferred != len(plan.waiting) {
		t.Errorf("waiting keys %v with deferred %d; want the one key the mail does not name", plan.waiting, plan.deferred)
	}
	if plan := planTopSection(st, 0); len(plan.waiting) != 0 {
		t.Errorf("with no limit nothing waits, got %v", plan.waiting)
	}
}

// waitingFirst puts the findings of waiting keys ahead of the rest and
// keeps the order inside each part.
func TestWaitingFindingsComeFirstInTheOrdinarySection(t *testing.T) {
	it := func(id string) db.VulnDigestItem {
		return db.VulnDigestItem{RepoID: 1, VulnID: id, PackagePurl: "pkg:npm/" + id}
	}
	items := []db.VulnDigestItem{it("crit-1"), it("waits-b"), it("high-1"), it("waits-a")}
	waiting := map[string]bool{digestItemKey(it("waits-a")): true, digestItemKey(it("waits-b")): true}
	var got []string
	for _, x := range waitingFirst(items, waiting) {
		got = append(got, x.VulnID)
	}
	if want := []string{"waits-b", "waits-a", "crit-1", "high-1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("ordered %v, want %v", got, want)
	}
	if items[0].VulnID != "crit-1" {
		t.Error("the caller's slice was reordered")
	}
	if got := waitingFirst(items, nil); len(got) != 4 || got[0].VulnID != "crit-1" {
		t.Errorf("with nothing waiting the order is kept, got %v", got)
	}
}

// Dead serve processes' work directories are removed and live ones kept
// (0.29.277; the operator's decision of 2026-11-29, which lifts SR-7 for
// this one removal). A directory is removed only when its name carries a
// process id and no process has it.
func TestDeadEnrichmentWorkDirsAreRemoved(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"aveloxis-enrich-11", "aveloxis-enrich-7", "aveloxis-enrich-99", "aveloxis-enrich-x7", "aveloxis-enrich-0", "aveloxis-enrich--5", "aveloxis-enrich-", "unrelated"} {
		if err := os.MkdirAll(filepath.Join(dir, name, "inner"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	download := filepath.Join(dir, "aveloxis-enrich-12345")
	if err := os.WriteFile(download, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	own := filepath.Join(dir, "aveloxis-enrich-99")
	var asked []int
	alive := func(pid int) bool { asked = append(asked, pid); return pid == 7 }
	removed, kept, failed := removeDeadEnrichmentWorkDirs(dir, own, alive)
	if want := []string{filepath.Join(dir, "aveloxis-enrich-11")}; !reflect.DeepEqual(removed, want) {
		t.Errorf("removed %v, want %v", removed, want)
	}
	wantKept := []string{filepath.Join(dir, "aveloxis-enrich-", ""), filepath.Join(dir, "aveloxis-enrich--5"), filepath.Join(dir, "aveloxis-enrich-0"),
		filepath.Join(dir, "aveloxis-enrich-7"), filepath.Join(dir, "aveloxis-enrich-x7")}
	if !reflect.DeepEqual(kept, wantKept) {
		t.Errorf("kept %v, want %v", kept, wantKept)
	}
	if len(failed) != 0 {
		t.Errorf("failures %v", failed)
	}
	if want := []int{11, 7}; !reflect.DeepEqual(asked, want) {
		t.Errorf("process ids asked about: %v, want %v (only a positive number is a process id)", asked, want)
	}
	if _, err := os.Stat(filepath.Join(dir, "aveloxis-enrich-11")); !os.IsNotExist(err) {
		t.Error("the dead process's directory is still there")
	}
	for _, p := range append(wantKept, own, download, filepath.Join(dir, "unrelated")) {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s was removed (%v)", p, err)
		}
	}
}

// The probe the scheduler uses is the pid file's: one rule for "is this
// process running".
func TestDeadWorkDirProbeSeesThisProcess(t *testing.T) {
	if !workDirOwnerAlive(os.Getpid()) {
		t.Error("this process reads as dead")
	}
}

// A link named like a work directory is not a serve's: it is neither
// listed nor removed, and what it points at is untouched (0.29.283).
func TestALinkNamedLikeAWorkDirIsLeftAlone(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(t.TempDir(), "someone-elses")
	if err := os.MkdirAll(filepath.Join(target, "inner"), 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "aveloxis-enrich-11")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	removed, kept, failed := removeDeadEnrichmentWorkDirs(dir, filepath.Join(dir, "aveloxis-enrich-99"), func(int) bool { return false })
	if len(removed)+len(kept)+len(failed) != 0 {
		t.Errorf("a link was treated as a work directory: removed %v, kept %v, failed %v", removed, kept, failed)
	}
	if _, err := os.Lstat(link); err != nil {
		t.Errorf("the link is gone (%v)", err)
	}
	if _, err := os.Stat(filepath.Join(target, "inner")); err != nil {
		t.Errorf("what the link points at was touched (%v)", err)
	}
}

// This process's work directory is one it made itself (0.29.283). What a
// dead serve of the same id left is removed; a name that cannot be removed
// or made anew gives no directory, and the loads fall back to the system's
// temporary files.
func TestFreshEnrichmentWorkDir(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	base := t.TempDir()
	dir := filepath.Join(base, "aveloxis-enrich-42")
	if err := os.MkdirAll(filepath.Join(dir, "left-by-a-dead-serve"), 0o700); err != nil {
		t.Fatal(err)
	}
	if got := freshEnrichmentWorkDir(dir, logger); got != dir {
		t.Fatalf("got %q, want %q", got, dir)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Errorf("the directory holds %d entries (%v), want it empty", len(left), err)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("mode %v (%v), want 0700", info.Mode().Perm(), err)
	}
	// A name under a directory that does not exist cannot be made: Mkdir,
	// unlike MkdirAll, makes no parent.
	if got := freshEnrichmentWorkDir(filepath.Join(base, "no-such-parent", "aveloxis-enrich-42"), logger); got != "" {
		t.Errorf("a directory that could not be made was handed back: %q", got)
	}
	if os.Geteuid() == 0 {
		return // root removes anything: the refusal below cannot be made
	}
	// A name that cannot be removed: it holds something and its parent
	// forbids changes.
	locked := filepath.Join(base, "locked")
	stuck := filepath.Join(locked, "aveloxis-enrich-42")
	if err := os.MkdirAll(filepath.Join(stuck, "inner"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stuck, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(stuck, 0o700) })
	if got := freshEnrichmentWorkDir(stuck, logger); got != "" {
		t.Errorf("a directory that could not be removed was handed back: %q", got)
	}
}

// An exploited fact that names no source cannot be tied to a first load,
// so it is mailed, not held back, even when no source is marked (review
// round 6, R6-15: the arm survived its mutant).
func TestAnExploitedFactWithNoSourceIsNotHeldBack(t *testing.T) {
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true,
		Admitted: []db.TopDigestFinding{topFinding(1, "ADV-NOSOURCE", "npm|a", exploitedBy())}}
	plan := planTopSection(st, 0)
	if got := mailedIDs(plan); len(got) != 1 || got[0] != "ADV-NOSOURCE" || plan.heldForFirstLoad != 0 || len(plan.commit.Recorded) != 0 {
		t.Errorf("an exploited fact with no source: mail %v, held %d, recorded %v; want it mailed", got, plan.heldForFirstLoad, plan.commit.Recorded)
	}
}

// Past the limit, findings detected at the SAME time are named in the
// mail's order (review round 3, R3-2: no fixture had a tie, so the stable
// sort could be any sort). Twenty keys alternate between two detection
// times, the older ten at the even places; a limit of five names the first
// five of the older ten in the order they were read. (An unstable sort of
// this input names others: measured with sort.Slice, which picks places
// 10, 18, 2, 16 and 4.)
func TestTiesPastTheTopSectionsLimitKeepTheMailsOrder(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	st := db.DigestTopState{Sent: map[db.DigestKey]bool{}, BaselineTaken: true}
	var want []string
	for i := range 20 {
		id := fmt.Sprintf("MAL-%02d", i)
		detected := at
		if i%2 == 0 {
			detected = at.Add(-100 * time.Hour)
			if len(want) < 5 {
				want = append(want, id)
			}
		}
		st.Admitted = append(st.Admitted, db.TopDigestFinding{
			VulnDigestItem: db.VulnDigestItem{RepoID: int64(i + 1), VulnID: id, Malicious: true, FirstDetectedAt: detected},
			Key:            db.DigestKey{RepoID: int64(i + 1), VulnID: id, PackageKey: "npm|p"}, Mailable: true})
	}
	plan := planTopSection(st, 5)
	if got := mailedIDs(plan); !reflect.DeepEqual(got, want) || plan.deferred != 15 {
		t.Errorf("named %v with %d waiting; want %v and 15", got, plan.deferred, want)
	}
}
