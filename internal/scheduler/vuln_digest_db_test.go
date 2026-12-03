// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/mailer"
	"github.com/aveloxis/aveloxis/internal/model"
)

// TestRunVulnDigestEndToEnd drives the real runVulnDigest against the
// database with a recording mailer (v0.27.12; the database state and the
// top section since 0.29.248).
func TestRunVulnDigestEndToEnd(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avdigest/tester", Owner: "_avdigest", Name: "tester"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnqueueRepo(ctx, repoID, 100); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.vuln_digest_sent`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.vuln_digest_state`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'DIGEST-%'`)
	}
	clean()
	t.Cleanup(func() {
		clean()
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	finding := func(id, sev string) {
		t.Helper()
		if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{VulnID: id, PackageName: "digestpkg",
			PackagePurl: "pkg:pypi/digestpkg@1.0.0", Ecosystem: "PyPI", Severity: sev, Summary: "digest test finding",
			DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
			t.Fatal(err)
		}
	}
	mine := func(items []db.VulnDigestItem) []string {
		var out []string
		for _, it := range items {
			if it.RepoID == repoID {
				out = append(out, it.VulnID)
			}
		}
		return out
	}
	day := 24 * time.Hour
	// The mailer reads the database's clock as it sends (R3T-3, review
	// round 3 over 0.29.303): a run's stored clock, last_run_at, is the
	// clock its window was read at, so it is never after the send. The
	// source pin on runVulnDigest's readAt is one line; this is its
	// behaviour.
	dbNow := func() time.Time {
		t.Helper()
		now, err := store.DatabaseNow(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return now
	}
	runClockNotAfterSend := func(what string, rec *recordingDigestMailer) {
		t.Helper()
		var ran *time.Time
		if err := pool.QueryRow(ctx, `SELECT last_run_at FROM aveloxis_ops.vuln_digest_state`).Scan(&ran); err != nil {
			t.Fatal(err)
		}
		if rec.sentAt.IsZero() {
			t.Fatalf("%s: premise: the mail was not sent (or not timed)", what)
		}
		if ran == nil || ran.After(rec.sentAt) {
			t.Errorf("%s: the run's stored clock is %v, the mail went at %v; want the clock its window was read at, before the send", what, ran, rec.sentAt)
		}
	}
	rec := &recordingDigestMailer{clock: dbNow}
	// The stamp file of earlier releases, in a directory of this test: a
	// run writes it (review round 1, D1), and it must never be the
	// operator's own.
	stampFile := filepath.Join(t.TempDir(), "vuln-digest-last")
	s := &Scheduler{store: store, logger: logger, digestMailer: rec, digestStampPath: stampFile,
		cfg: Config{Mail: &config.MailConfig{OperatorEmail: "ops@example.com", VulnDigestMinSeverity: "HIGH"}}}
	stampTime := func() time.Time { t.Helper(); return readDigestStamp(stampFile) }
	rewind := func() { // makes the next run due, keeping the record
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = NOW() - interval '25 hours', last_run_at = NOW() - interval '25 hours'`); err != nil {
			t.Fatal(err)
		}
	}

	// 1. A new critical finding and a long-standing malicious package. The
	// first run is the baseline: the ordinary section mails the new
	// finding; the flagged backlog is recorded, not mailed.
	finding("DIGEST-CRIT", "CRITICAL")
	finding("DIGEST-MAL-OLD", "UNKNOWN")
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id = 'DIGEST-MAL-OLD'`); err != nil {
		t.Fatal(err)
	}
	runDigestAfterSlack(ctx, s)
	if rec.calls != 1 || len(mine(rec.top)) != 0 {
		t.Fatalf("the baseline run: %d sends, top section %v; want one mail with nothing in the top section", rec.calls, mine(rec.top))
	}
	if got := mine(rec.items); len(got) != 1 || got[0] != "DIGEST-CRIT" {
		t.Fatalf("the ordinary section: %v, want the new critical finding (a malicious package's UNKNOWN severity is under the floor)", got)
	}
	runClockNotAfterSend("the baseline run", rec)
	if _, _, _, due, err := store.DigestWindow(ctx, day, 0); err != nil || due {
		t.Errorf("after a digest: due %v, err %v; want the last-sent time advanced", due, err)
	}
	// The file an OLDER binary reads is kept current (summary/70, 5.10):
	// started after a rollback, it must not mail again everything since
	// the deploy. It holds this run's time, to the second.
	firstStamp := stampTime()
	if _, now, _, _, err := store.DigestWindow(ctx, day, 0); err != nil || firstStamp.IsZero() || now.Sub(firstStamp) > time.Minute || firstStamp.After(now.Add(time.Second)) {
		t.Errorf("after a sent digest the stamp file holds %v (database now %v, err %v); want this run's time", firstStamp, now, err)
	}
	// Beside it, the owner file names this database (review round 2,
	// R2-1): a start reads the stamp as its own only under its own name.
	wantOwner, err := store.DigestStampOwner(ctx)
	if err != nil || wantOwner == "" {
		t.Fatalf("premise: this database's stamp owner is %q (%v)", wantOwner, err)
	}
	if got, err := os.ReadFile(digestStampOwnerFile(stampFile)); err != nil || string(got) != wantOwner {
		t.Errorf("after a sent digest the owner file holds %q (%v), want this database's name %q", got, err, wantOwner)
	}
	// 2. Inside the interval: nothing.
	runDigestAfterSlack(ctx, s)
	if rec.calls != 1 {
		t.Errorf("a run inside the interval sent (%d calls)", rec.calls)
	}

	// 3. A finding becomes known exploited, and is also new and critical.
	// A failed send records nothing and keeps the window; a mailer skip is
	// a failed send too.
	finding("DIGEST-EXPLOITED", "CRITICAL")
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{kev}' WHERE vuln_id = 'DIGEST-EXPLOITED'`); err != nil {
		t.Fatal(err)
	}
	// The catalogue's first load is long over and a digest run has seen
	// that: the source carries its mark. (Without the mark, what only this
	// source admits is recorded, not mailed: TestTopSectionHoldsBackASourcesFirstLoad.)
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_ops.vuln_digest_state SET source_marks = '{kev}'`); err != nil {
		t.Fatal(err)
	}
	rewind()
	sinceBefore, _, _, _, _ := store.DigestWindow(ctx, day, 0)
	for _, failure := range []error{errors.New("smtp down"), fmt.Errorf("%w: test", mailer.ErrRecipientSkipped)} {
		failing := &recordingDigestMailer{err: failure}
		s.digestMailer = failing
		runDigestAfterSlack(ctx, s)
		if failing.calls != 1 {
			t.Fatalf("the failing send was attempted %d times", failing.calls)
		}
		if since, _, _, due, _ := store.DigestWindow(ctx, day, 0); !due || !since.Equal(sinceBefore) {
			t.Errorf("after a failed send (%v): since %v (was %v), due %v; want the same window, still due", failure, since, sinceBefore, due)
		}
	}
	// The next run mails it: once, in the top section, with its facts, and
	// not again in the ordinary section.
	rec = &recordingDigestMailer{clock: dbNow}
	s.digestMailer = rec
	runDigestAfterSlack(ctx, s)
	runClockNotAfterSend("the run after the failed sends", rec)
	if got := mine(rec.top); len(got) != 1 || got[0] != "DIGEST-EXPLOITED" {
		t.Fatalf("the top section after the failed sends: %v, want the exploited finding, mailed by the next run", got)
	}
	for _, it := range rec.top {
		if it.VulnID == "DIGEST-EXPLOITED" && (!it.Exploited || len(it.ExploitedSources) != 1 || it.Tier != "exploited" || it.Class != "exposure") {
			t.Errorf("the mailed item does not carry its facts: %+v", it)
		}
	}
	for _, id := range mine(rec.items) {
		if id == "DIGEST-EXPLOITED" {
			t.Error("a finding the top section mailed is listed again in the ordinary section")
		}
	}
	// 4. Not mailed again on the next run.
	rewind()
	rec = &recordingDigestMailer{}
	s.digestMailer = rec
	runDigestAfterSlack(ctx, s)
	if len(mine(rec.top)) != 0 {
		t.Errorf("the top section mailed %v a second time", mine(rec.top))
	}
	// 5. The fact cleared and set again: mailed again.
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET exploited = FALSE, exploited_sources = '{}' WHERE vuln_id = 'DIGEST-EXPLOITED'`); err != nil {
		t.Fatal(err)
	}
	rewind()
	runDigestAfterSlack(ctx, s)
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{kev}' WHERE vuln_id = 'DIGEST-EXPLOITED'`); err != nil {
		t.Fatal(err)
	}
	rewind()
	rec = &recordingDigestMailer{}
	s.digestMailer = rec
	runDigestAfterSlack(ctx, s)
	if got := mine(rec.top); len(got) != 1 || got[0] != "DIGEST-EXPLOITED" {
		t.Errorf("after the fact was cleared and set again: top section %v, want it mailed again", got)
	}

	// 6. A shutdown says nothing and changes nothing.
	rewind()
	before, _, _, _, _ := store.DigestWindow(ctx, day, 0)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	var logs bytes.Buffer
	s.logger = slog.New(slog.NewTextHandler(&logs, nil))
	rec = &recordingDigestMailer{}
	s.digestMailer = rec
	s.runVulnDigest(cancelled)
	if rec.calls != 0 || logs.Len() != 0 {
		t.Errorf("a shutdown: %d sends, log %q; want neither", rec.calls, logs.String())
	}
	if after, _, _, _, _ := store.DigestWindow(ctx, day, 0); !after.Equal(before) {
		t.Error("a shutdown moved the window")
	}
	s.logger = logger

	// 7. A finding flagged only by a catalogue whose first load no run has
	// seen over (euvd: kev alone is marked) is recorded, not mailed, and
	// the run says so once, with the count, at INFO (review round 3, R3-6,
	// and round 4, R4-6: after the commit). The next run, which records
	// nothing new, does not say it again.
	finding("DIGEST-EUVD-ONLY", "UNKNOWN")
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{euvd}' WHERE vuln_id = 'DIGEST-EUVD-ONLY'`); err != nil {
		t.Fatal(err)
	}
	const heldLine = "findings flagged only by a catalogue with no completed load were newly recorded and are not mailed"
	for run, want := range []int{1, 0} {
		rewind()
		logs.Reset()
		s.logger = slog.New(slog.NewTextHandler(&logs, nil))
		rec = &recordingDigestMailer{}
		s.digestMailer = rec
		runDigestAfterSlack(ctx, s)
		s.logger = logger
		for _, id := range mine(rec.top) {
			if id == "DIGEST-EUVD-ONLY" {
				t.Errorf("run %d mailed a finding only a catalogue in its first load lists", run+1)
			}
		}
		var lines []string
		for _, l := range strings.Split(logs.String(), "\n") {
			if strings.Contains(l, heldLine) {
				lines = append(lines, l)
			}
		}
		switch {
		case want == 0 && len(lines) != 0:
			t.Errorf("run %d recorded nothing new and still said it held findings back:\n%s", run+1, strings.Join(lines, "\n"))
		case want > 0 && (len(lines) != 1 || !strings.Contains(lines[0], "level=INFO") || !strings.Contains(lines[0], "recorded="+strconv.Itoa(want))):
			t.Errorf("run %d: the held-back line %q; want one INFO line with recorded=%d:\n%s", run+1, lines, want, logs.String())
		}
	}
	var recorded int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.vuln_digest_sent WHERE vuln_id = 'DIGEST-EUVD-ONLY'`).Scan(&recorded); err != nil || recorded != 1 {
		t.Errorf("the held-back finding is recorded %d times (%v), want once", recorded, err)
	}
}

// The last-sent time of releases before 0.29.248 was a file per host user.
// The first start seeds the database from it; later starts leave the
// database's time alone; with no file the row holds no time.
func TestDigestStateIsSeededFromTheEarlierFile(t *testing.T) {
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
	reset := func() {
		_, _ = store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_ops.vuln_digest_state`)
	}
	reset()
	t.Cleanup(reset)
	day := 24 * time.Hour
	stamp := filepath.Join(t.TempDir(), "vuln-digest-last")
	old := time.Now().Add(-3 * time.Hour).Truncate(time.Second)
	if err := os.WriteFile(stamp, []byte(strconv.FormatInt(old.Unix(), 10)), 0o600); err != nil {
		t.Fatal(err)
	}
	s := &Scheduler{store: store, logger: logger, digestStampPath: stamp}
	s.seedDigestState(ctx)
	if since, _, _, due, err := store.DigestWindow(ctx, day, 0); err != nil || due || !since.Equal(old) {
		t.Errorf("seeded from the file: since %v (want %v), due %v, err %v", since, old, due, err)
	}
	// A later start with an OLDER file value changes nothing.
	if err := os.WriteFile(stamp, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.seedDigestState(ctx)
	if since, _, _, _, _ := store.DigestWindow(ctx, day, 0); !since.Equal(old) {
		t.Errorf("a second seed with an older file moved the time to %v", since)
	}
	// A later start with a NEWER file value advances it: an older binary
	// ran for a while after a rollback, mailed, and wrote the file; the
	// findings it mailed must not be mailed again after the re-upgrade.
	newer := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := os.WriteFile(stamp, []byte(strconv.FormatInt(newer.Unix(), 10)), 0o600); err != nil {
		t.Fatal(err)
	}
	// With NO owner file the stamp is from a release before 0.29.266 and
	// moves nothing on a row that exists; with ANOTHER database's owner it
	// is that database's time (review round 2: two serve processes of one
	// user on two databases share the file, and each start took the
	// other's later time, so the findings in between were never mailed).
	s.seedDigestState(ctx)
	if since, _, _, _, _ := store.DigestWindow(ctx, day, 0); !since.Equal(old) {
		t.Errorf("a newer stamp with no owner file moved the time to %v, want %v kept", since, old)
	}
	if err := os.WriteFile(digestStampOwnerFile(stamp), []byte(strings.Repeat("0", 64)), 0o600); err != nil {
		t.Fatal(err)
	}
	s.seedDigestState(ctx)
	if since, _, _, _, _ := store.DigestWindow(ctx, day, 0); !since.Equal(old) {
		t.Errorf("another database's stamp moved the time to %v, want %v kept", since, old)
	}
	// Written by this database's own run (the form writeDigestStamp
	// leaves), then advanced by an older binary: it is taken.
	owner, err := store.DigestStampOwner(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeDigestStamp(stamp, newer, owner); err != nil {
		t.Fatal(err)
	}
	s.seedDigestState(ctx)
	if since, _, _, _, _ := store.DigestWindow(ctx, day, 0); !since.Equal(newer) {
		t.Errorf("a seed with this database's newer file left the time at %v, want %v", since, newer)
	}
	// A database with no row does not take another database's stamp
	// either, and a stamp with no known owner removes the owner file.
	reset()
	if err := os.WriteFile(digestStampOwnerFile(stamp), []byte(strings.Repeat("0", 64)), 0o600); err != nil {
		t.Fatal(err)
	}
	s.seedDigestState(ctx)
	if since, now, _, due, err := store.DigestWindow(ctx, day, 0); err != nil || !due || !since.Equal(now.Add(db.DigestPublishSlack-day)) {
		t.Errorf("a new database beside another's stamp: since %v, now %v, due %v, err %v; want one interval back", since, now, due, err)
	}
	if err := writeDigestStamp(stamp, newer, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(digestStampOwnerFile(stamp)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a stamp written with no owner known left the owner file: %v", err)
	}
	// No file (or a garbled one): a row with no time, so the first run's
	// window is one interval back.
	for _, content := range []string{"", "not a number"} {
		reset()
		s.digestStampPath = filepath.Join(t.TempDir(), "absent")
		if content != "" {
			if err := os.WriteFile(s.digestStampPath, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		s.seedDigestState(ctx)
		since, now, _, due, err := store.DigestWindow(ctx, day, 0)
		if err != nil || !due || !since.Equal(now.Add(db.DigestPublishSlack-day)) {
			t.Errorf("with no readable file (%q): since %v, now %v, due %v, err %v; want one interval back", content, since, now, due, err)
		}
	}
	if !strings.Contains(stamp, "vuln-digest-last") {
		t.Fatal("unreachable")
	}
}

// A real digest run hands the mailer's item limit to the planner (review
// round 3, R3-3: only the planner and the adapter were held, so a run that
// planned with no limit passed every test and recorded as mailed what no
// mail named). Three flagged findings and a limit of two: the mail names
// two and says one waits; the record holds two; the next run names the
// third.
func TestRunVulnDigestNamesNoMoreThanTheMailersLimit(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avdigest/limit", Owner: "_avdigest", Name: "limit"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnqueueRepo(ctx, repoID, 100); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.vuln_digest_sent`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.vuln_digest_state`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'DIGLIM-%'`)
	}
	clean()
	t.Cleanup(func() {
		clean()
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	rec := &recordingDigestMailer{limit: 2}
	s := &Scheduler{store: store, logger: logger, digestMailer: rec, digestStampPath: filepath.Join(t.TempDir(), "vuln-digest-last"),
		cfg: Config{Mail: &config.MailConfig{OperatorEmail: "ops@example.com", VulnDigestMinSeverity: "CRITICAL"}}}
	due := func() {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = NOW() - interval '25 hours', last_run_at = NOW() - interval '25 hours'`); err != nil {
			t.Fatal(err)
		}
	}
	// The baseline run, with nothing flagged yet.
	runDigestAfterSlack(ctx, s)
	// Three malicious-package findings appear.
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("DIGLIM-%d", i)
		if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{VulnID: id, PackageName: fmt.Sprintf("limpkg%d", i),
			PackagePurl: fmt.Sprintf("pkg:pypi/limpkg%d@1.0.0", i), Ecosystem: "PyPI", Severity: "UNKNOWN", Summary: "limit test finding",
			DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id LIKE 'DIGLIM-%'`); err != nil {
		t.Fatal(err)
	}
	named := map[string]int{}
	mine := func() int {
		n := 0
		for _, it := range rec.top {
			if it.RepoID == repoID {
				named[it.VulnID]++
				n++
			}
		}
		return n
	}
	recorded := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.vuln_digest_sent WHERE repo_id = $1`, repoID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	due()
	runDigestAfterSlack(ctx, s)
	if got := mine(); got != 2 || rec.waiting != 1 {
		t.Fatalf("the first run named %d findings and told the mailer %d wait; want 2 and 1 (the mailer's limit is 2)", got, rec.waiting)
	}
	if got := recorded(); got != 2 {
		t.Fatalf("the record holds %d findings after a mail that named 2: a finding recorded and not named is never named", got)
	}
	due()
	runDigestAfterSlack(ctx, s)
	if got := mine(); got != 1 || rec.waiting != 0 {
		t.Fatalf("the second run named %d findings with %d waiting; want the third and none", got, rec.waiting)
	}
	if len(named) != 3 || recorded() != 3 {
		t.Errorf("over two runs %d findings were named (%v) and %d recorded; want all three, each once", len(named), named, recorded())
	}
	for id, n := range named {
		if n != 1 {
			t.Errorf("%s was named %d times", id, n)
		}
	}
}

// A real digest run names a waiting flagged finding first in the ordinary
// section (0.29.277; the operator's decision of 2026-11-29). Two
// malicious-package findings, one plain critical one, a limit of one and a
// floor that admits all three: the top section names one, and the ordinary
// section starts with the other, ahead of the critical finding that the
// severity order alone would put first.
func TestRunVulnDigestNamesAWaitingFlaggedFindingFirstBelow(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avdigest/waits", Owner: "_avdigest", Name: "waits"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnqueueRepo(ctx, repoID, 100); err != nil {
		t.Fatal(err)
	}
	clean := func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.vuln_digest_sent`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.vuln_digest_state`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'DIGWAIT-%'`)
	}
	clean()
	t.Cleanup(func() {
		clean()
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	rec := &recordingDigestMailer{limit: 1}
	s := &Scheduler{store: store, logger: logger, digestMailer: rec, digestStampPath: filepath.Join(t.TempDir(), "vuln-digest-last"),
		cfg: Config{Mail: &config.MailConfig{OperatorEmail: "ops@example.com", VulnDigestMinSeverity: "ALL"}}}
	// The baseline run, with nothing flagged yet.
	runDigestAfterSlack(ctx, s)
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = NOW() - interval '25 hours', last_run_at = NOW() - interval '25 hours'`); err != nil {
		t.Fatal(err)
	}
	for _, f := range []struct{ id, severity string }{{"DIGWAIT-MAL-1", "UNKNOWN"}, {"DIGWAIT-MAL-2", "UNKNOWN"}, {"DIGWAIT-PLAIN", "CRITICAL"}} {
		pkg := strings.ToLower(f.id)
		if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{VulnID: f.id, PackageName: pkg,
			PackagePurl: "pkg:pypi/" + pkg + "@1.0.0", Ecosystem: "PyPI", Severity: f.severity, Summary: "waiting test finding",
			DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id LIKE 'DIGWAIT-MAL-%'`); err != nil {
		t.Fatal(err)
	}
	runDigestAfterSlack(ctx, s)
	var top, below []string
	for _, it := range rec.top {
		if it.RepoID == repoID {
			top = append(top, it.VulnID)
		}
	}
	for _, it := range rec.items {
		if it.RepoID == repoID {
			below = append(below, it.VulnID)
		}
	}
	if len(top) != 1 || rec.waiting != 1 {
		t.Fatalf("premise: the top section named %v with %d waiting; want one and one", top, rec.waiting)
	}
	waits := "DIGWAIT-MAL-1"
	if top[0] == waits {
		waits = "DIGWAIT-MAL-2"
	}
	if want := []string{waits, "DIGWAIT-PLAIN"}; !reflect.DeepEqual(below, want) {
		t.Errorf("the ordinary section lists %v, want %v: the waiting flagged finding first, and the one the top section names not at all", below, want)
	}
}
