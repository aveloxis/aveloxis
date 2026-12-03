// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/testdb"
)

// R7-3 (chunk 2 review round 7; decided 2026-12-02): a finding's
// entered_exposure_at is NOW(), the START of the transaction that writes
// it. A digest that ran while that transaction was open did not see the
// finding, and the next digest's window began at the first one's clock,
// after the finding's time: the finding was in no digest's ordinary
// section. A window now ends at the start of the oldest transaction still
// open in this database (or now), and the next one begins there.
func TestRunVulnDigestReportsAFindingWrittenAcrossARun(t *testing.T) {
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
		GitURL: "https://github.com/_avdigest/openwrite", Owner: "_avdigest", Name: "openwrite"})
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
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = 'DIGEST-OPENWRITE'`)
	}
	clean()
	t.Cleanup(func() {
		clean()
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	rec := &recordingDigestMailer{}
	s := &Scheduler{store: store, logger: logger, digestMailer: rec,
		digestStampPath: filepath.Join(t.TempDir(), "vuln-digest-last"),
		cfg:             Config{Mail: &config.MailConfig{OperatorEmail: "ops@example.com", VulnDigestMinSeverity: "HIGH"}}}
	mine := func() []string {
		var out []string
		for _, it := range rec.items {
			if it.RepoID == repoID {
				out = append(out, it.VulnID)
			}
		}
		return out
	}
	// A digest is due: the last one was 25 hours ago, and the backlog of
	// the top section is taken (nothing here is flagged).
	if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_ops.vuln_digest_state (singleton, last_sent_at, baseline_at)
		VALUES (TRUE, NOW() - interval '25 hours', NOW())`); err != nil {
		t.Fatal(err)
	}

	// A scan's write: its transaction starts, writes a critical finding
	// (entered_exposure_at = NOW(), the transaction's start) and stays
	// open while a digest runs.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if _, err := tx.Exec(ctx, testdb.WithSeededAdvisories(`
		INSERT INTO aveloxis_data.repo_deps_vulnerabilities
			(repo_id, vuln_id, package_name, package_purl, ecosystem, severity, summary, source,
			 dependency_kind, version_resolution, first_detected_at, entered_exposure_at)
		VALUES ($1, 'DIGEST-OPENWRITE', 'openwritepkg', 'pkg:pypi/openwritepkg@1.0.0', 'PyPI', 'CRITICAL',
			'written across a digest run', 'osv.dev', 'direct', 'locked', NOW(), NOW())`), repoID); err != nil {
		t.Fatal(err)
	}
	runDigestAfterSlack(ctx, s)
	if got := mine(); len(got) != 0 {
		t.Fatalf("the run while the write was open listed %v: it cannot see an uncommitted row", got)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// The next digest. Both the stored window and the finding's time move
	// back a day together, so the run is due and the two times keep their
	// order.
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = last_sent_at - interval '25 hours', last_run_at = last_run_at - interval '25 hours'`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET entered_exposure_at = entered_exposure_at - interval '25 hours',
		first_detected_at = first_detected_at - interval '25 hours' WHERE repo_id = $1`, repoID); err != nil {
		t.Fatal(err)
	}
	rec.items = nil
	runDigestAfterSlack(ctx, s)
	if got := mine(); len(got) != 1 || got[0] != "DIGEST-OPENWRITE" {
		t.Fatalf("the next run listed %v: a finding whose write was open across the previous run must be in this one", got)
	}

	// And only once: the run after it does not list it again.
	if _, err := pool.Exec(ctx, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = last_sent_at - interval '25 hours', last_run_at = last_run_at - interval '25 hours'`); err != nil {
		t.Fatal(err)
	}
	rec.items = nil
	runDigestAfterSlack(ctx, s)
	if got := mine(); len(got) != 0 {
		t.Errorf("a third run listed %v again", got)
	}
}

// runDigestAfterSlack runs a digest once every write before it is older than
// the window's slack (db.DigestPublishSlack, R7W-3): a run's window ends that
// long before its clock, and these tests read what they have just written.
func runDigestAfterSlack(ctx context.Context, s *Scheduler) {
	time.Sleep(db.DigestPublishSlack)
	s.runVulnDigest(ctx)
}
