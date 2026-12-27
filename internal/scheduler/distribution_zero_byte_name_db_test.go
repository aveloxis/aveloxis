// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A repository one of whose manifests declares a name with a zero byte in
// it, through the distribution worker and the real store.
//
// A manifest's JSON can hold the escape of a zero byte in its name, and it
// decodes to one. PostgreSQL stores no zero byte in text, so it refused the
// completion of the whole scan: the repository took a strike at every scan
// until it was sidelined, and its other manifests and its registry rows were
// never stored. The scan now completes: that one name is stored as no name,
// and everything else as found.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector/distribution"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// scanWithAZeroByteName is a distribution scanner that finds two manifests
// and one registry row. The first manifest's declared name holds a zero
// byte.
type scanWithAZeroByteName struct{}

func (scanWithAZeroByteName) Scan(context.Context, int64, string, string, string) ([]model.PackageDistribution, []model.DistributionManifest, bool, error) {
	return []model.PackageDistribution{{Ecosystem: "pypi", PackageName: "zz-zero-published", VersionCount: 2, Source: "deps.dev"}},
		[]model.DistributionManifest{
			{ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: "zz-zero\x00byte"},
			{ManifestPath: "setup.py", ManifestType: "pypi", PackageNameDeclared: "zz-zero-published"},
		}, true, nil
}

func (scanWithAZeroByteName) Healthy() bool { return true }

func TestADistributionScanWithAZeroByteInADeclaredNameCompletes(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, quiet)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		store.Close()
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	const slug = "_avdistzero"
	deleteTestRepos(t, raw, slug)
	t.Cleanup(func() { deleteTestRepos(t, raw, slug) })
	var repoID int64
	if err := raw.QueryRow(ctx, `
		INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
		VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 1, $1, 'zero-byte', $2)
		RETURNING repo_id`, "https://github.com/"+slug+"/zero-byte", slug).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	// The claim takes only a repository that has been collected.
	if _, err := raw.Exec(ctx, `
		INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
		VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')
		ON CONFLICT (repo_id) DO UPDATE SET last_collected = EXCLUDED.last_collected`, repoID); err != nil {
		t.Fatal(err)
	}

	claims := &distributionClaimsOf{PostgresStore: store, raw: raw, mine: map[int64]bool{repoID: true}, putOff: map[int64]*time.Time{}}
	// Registered after raw.Close and before store.Close, so it runs between
	// them: a claim left open is rolled back before the store's pool, which
	// waits for every connection, is closed.
	t.Cleanup(store.Close)
	t.Cleanup(func() { claims.restore(t) })

	row := func() distributionRow {
		t.Helper()
		var r distributionRow
		if err := raw.QueryRow(ctx, `
			SELECT COALESCE(distribution_failed_attempts, 0), distribution_last_failed_at IS NOT NULL,
			       distribution_last_run IS NOT NULL, COALESCE(distribution_scan_complete::text, 'null'),
			       (120 * GREATEST(COALESCE(distribution_failed_attempts, 0), 1) * GREATEST(COALESCE(distribution_failed_attempts, 0), 1))::text || ' seconds'
			FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&r.Attempts, &r.Failed, &r.Ran, &r.Complete, &r.Backoff); err != nil {
			t.Fatal(err)
		}
		return r
	}

	w := distribution.NewWorker(distribution.WorkerOptions{Store: claims, Scanner: scanWithAZeroByteName{}, Workers: 1, Logger: quiet})
	runCtx, cancel := context.WithCancel(ctx)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(runCtx)
	}()
	// Until the scan has an outcome: completed, or a strike.
	deadline := time.Now().Add(20 * time.Second)
	for got := row(); !got.Ran && got.Attempts == 0; got = row() {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(30 * time.Second):
		t.Fatal("the worker's Run did not return 30s after the stop")
	}

	if got, want := row(), (distributionRow{Ran: true, Complete: "true", Backoff: "120 seconds"}); got != want {
		t.Errorf("the repository after its scan is %+v, want %+v: a completed scan and no strike. One name with a zero byte failed the scan of the whole repository", got, want)
	}
	var manifests, published string
	if err := raw.QueryRow(ctx, `
		SELECT COALESCE((SELECT string_agg(manifest_path || ' = [' || package_name_declared || ']', '; ' ORDER BY manifest_path) FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1), ''),
		       COALESCE((SELECT string_agg(ecosystem || '/' || package_name, '; ' ORDER BY package_name) FROM aveloxis_data.repo_distribution WHERE repo_id = $1), '')`, repoID).Scan(&manifests, &published); err != nil {
		t.Fatal(err)
	}
	// The name with the zero byte is stored as no name, never as the name
	// without the byte, and its manifest keeps its row.
	if want := "package.json = []; setup.py = [zz-zero-published]"; manifests != want {
		t.Errorf("the stored manifests are %q, want %q", manifests, want)
	}
	if want := "pypi/zz-zero-published"; published != want {
		t.Errorf("the stored registry rows are %q, want %q", published, want)
	}
}
