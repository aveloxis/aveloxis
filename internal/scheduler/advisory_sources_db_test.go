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
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// The band's knobs end to end (SR-10): from the two values in aveloxis.json
// to the tier of a finding as the store's reader hands it to the API. A
// score of 0.30 is not likely under a band of 40 and 20 percent, and is
// under a band of 25 and 10.
func TestLikelyBandKnobReachesTheTier(t *testing.T) {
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
	pool := store.Pool()
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avband/knob", Owner: "_avband", Name: "knob"})
	if err != nil {
		t.Fatal(err)
	}
	clean := func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = 'BAND-1'`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisory_scores WHERE source_id = 'CVE-2097-0001'`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id = 'BAND-1'`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.advisory_settings`)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.advisory_source_state WHERE source = 'epss'`)
	}
	clean()
	t.Cleanup(func() {
		clean()
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})

	band := func(collection string) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(`{"collection": `+collection+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		upper, lower := cfg.Collection.LikelyBand()
		if _, err := store.SetLikelyBand(ctx, upper, lower); err != nil {
			t.Fatal(err)
		}
	}
	tier := func() vulnclass.Tier {
		t.Helper()
		rows, err := store.GetRepoVulnerabilities(ctx, repoID)
		if err != nil || len(rows) != 1 {
			t.Fatalf("reading the finding: %d rows, %v", len(rows), err)
		}
		return vulnclass.TierOf(rows[0])
	}

	band(`{"likely_upper_percent": 40, "likely_lower_percent": 20}`)
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{
		VulnID: "BAND-1", Aliases: []string{"CVE-2097-0001"}, PackageName: "band-pkg", PackagePurl: "pkg:npm/band-pkg@1.0.0",
		Ecosystem: "npm", Severity: "HIGH", Summary: "s", DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ApplyExploitScores(ctx, nil, []model.ExploitScore{{SourceID: "CVE-2097-0001", Score: 0.30, Percentile: 0.9}},
		time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC), db.ClearGuard{}); err != nil {
		t.Fatal(err)
	}
	if got := tier(); got != vulnclass.TierNoFixPublished {
		t.Fatalf("a score of 0.30 under a band of 40%% and 20%%: tier %q, want %q", got, vulnclass.TierNoFixPublished)
	}
	band(`{"likely_upper_percent": 25, "likely_lower_percent": 10}`)
	if got := tier(); got != vulnclass.TierLikely {
		t.Fatalf("the same score under a band of 25%% and 10%%: tier %q, want %q", got, vulnclass.TierLikely)
	}
	// The defaults (10 and 5) keep it likely.
	band(`{}`)
	if got := tier(); got != vulnclass.TierLikely {
		t.Fatalf("the same score under the default band: tier %q", got)
	}
}
