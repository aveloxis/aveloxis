// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The migrate's seed of the advisory store and the foreign key behind it
// (summary/70, 5.1), against the real database.

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// seedFixture gives a repository and removes what the test writes.
func seedFixture(t *testing.T, store *PostgresStore, prefix string) int64 {
	t.Helper()
	ctx := context.Background()
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avseed/" + strings.ToLower(prefix), Owner: "_avseed", Name: strings.ToLower(prefix)})
	if err != nil {
		t.Fatal(err)
	}
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE $1`, prefix+"%")
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE $1`, prefix+"%")
	}
	clean()
	t.Cleanup(func() {
		clean()
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, repoID)
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	return repoID
}

// withoutAdvisoryFK drops the findings' key for the test and puts it back,
// validated, at the end: the seed exists for rows written before the key.
func withoutAdvisoryFK(t *testing.T, store *PostgresStore) {
	t.Helper()
	ctx := context.Background()
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_data.repo_deps_vulnerabilities DROP CONSTRAINT IF EXISTS `+advisoryFindingsFK)
	t.Cleanup(func() {
		var errs []error
		migrateAdvisoryStore(context.Background(), store, slog.New(slog.NewTextHandler(io.Discard, nil)), &errs)
		if len(errs) > 0 {
			t.Errorf("restoring the advisory foreign key: %v", errs)
		}
	})
}

// rawFinding inserts a finding as a release before the store wrote it: the
// copies on the row, no advisory.
func rawFinding(t *testing.T, store *PostgresStore, repoID int64, id, purl, sev, cve, summary string, score float64, aliases []string, seen string) {
	t.Helper()
	mustExecRetry(context.Background(), t, store, `
		INSERT INTO aveloxis_data.repo_deps_vulnerabilities
			(repo_id, vuln_id, package_name, package_purl, ecosystem, severity, cve_id, summary, details, cvss_score, cvss_vector,
			 source, aliases, vuln_references, last_seen_at)
		VALUES ($1, $2, 'p', $3, 'npm', $4, $5, $6, $7, $8, $9, 'osv.dev', $10, $11::jsonb, $12::timestamptz)`,
		repoID, id, purl, sev, cve, summary, map[bool]string{true: "details: " + summary, false: ""}[summary != ""], score, map[bool]string{true: "CVSS:3.1/AV:N", false: ""}[score > 0],
		aliases, map[bool]string{true: `[{"type":"WEB","url":"https://example.invalid/` + id + `"}]`, false: `[]`}[summary != ""], seen)
}

func TestSeedAdvisoriesFromFindingCopies(t *testing.T) {
	store := openTestStore(t)
	withoutAdvisoryFK(t, store)
	repoID := seedFixture(t, store, "SEED-")
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// SEED-A: three copies. The newest is a stub copy (a failed detail
	// fetch); a filled copy is older; a third has the higher severity and a
	// greater CVE. The best-known values win, column by column.
	rawFinding(t, store, repoID, "SEED-A", "pkg:npm/p@1", "MEDIUM", "CVE-2099-1", "older filled", 5.0, []string{"CVE-2099-1", "PYSEC-1"}, "2026-01-01T00:00:00Z")
	rawFinding(t, store, repoID, "SEED-A", "pkg:npm/p@2", "UNKNOWN", "", "", 0, nil, "2026-03-01T00:00:00Z")
	rawFinding(t, store, repoID, "SEED-A", "pkg:npm/p@3", "HIGH", "CVE-2099-2", "newer filled", 7.5, []string{"CVE-2099-2"}, "2026-02-01T00:00:00Z")
	// SEED-B: one stub copy only. It still gets an advisory (the key needs
	// one), with nothing in it and no history.
	rawFinding(t, store, repoID, "SEED-B", "pkg:npm/p@1", "", "", "", 0, nil, "2026-01-01T00:00:00Z")
	// MAL by identifier and by alias.
	rawFinding(t, store, repoID, "MAL-SEED-1", "pkg:npm/p@1", "UNKNOWN", "", "bad package", 0, nil, "2026-01-01T00:00:00Z")
	rawFinding(t, store, repoID, "SEED-M", "pkg:npm/p@1", "UNKNOWN", "", "also bad", 0, []string{"MAL-2099-7"}, "2026-01-01T00:00:00Z")
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id = 'MAL-SEED-1'`)
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = 'MAL-SEED-1'`)
	})
	// SEED-F is already a fetched record: the seed must not touch it.
	advUpsert(t, store, nil, advFull("SEED-F", "fetched", "2026-01-01T00:00:00Z"))
	rawFinding(t, store, repoID, "SEED-F", "pkg:npm/p@1", "LOW", "CVE-2099-9", "a stale copy", 1.0, []string{"CVE-OLD"}, "2026-01-01T00:00:00Z")

	// Windows of two rows: an advisory's copies must not be split by one.
	if err := seedAdvisoriesFromFindings(ctx, store, logger, 2); err != nil {
		t.Fatal(err)
	}
	a := advRead(t, store, "SEED-A")
	if a.state != "seeded" || a.summary != "newer filled" || a.aliases != 1 || a.modified != nil || a.format != 0 {
		t.Errorf("SEED-A: %+v; want seeded from the most recently seen FILLED copy, with that copy's one alias", a)
	}
	var sev, cve string
	var score float64
	if err := store.pool.QueryRow(ctx, `SELECT severity, cve_id, cvss_score FROM aveloxis_data.advisories WHERE vuln_id = 'SEED-A'`).Scan(&sev, &cve, &score); err != nil {
		t.Fatal(err)
	}
	if sev != "HIGH" || cve != "CVE-2099-2" || score != 7.5 {
		t.Errorf("SEED-A votes: severity %q cve %q score %v; want the highest-ranked label, the greatest CVE and the greatest score", sev, cve, score)
	}
	if a.history != 2 {
		t.Errorf("SEED-A history: %d variants; want the two copies that carry something (the stub copy says nothing)", a.history)
	}
	if b := advRead(t, store, "SEED-B"); b.state != "seeded" || b.summary != "" || b.history != 0 || b.aliases != 0 {
		t.Errorf("SEED-B: %+v; want an empty seeded row with no history", b)
	}
	for id, want := range map[string]bool{"MAL-SEED-1": true, "SEED-M": true, "SEED-A": false} {
		if got := advRead(t, store, id).malicious; got != want {
			t.Errorf("%s malicious = %v; want %v", id, got, want)
		}
	}
	if f := advRead(t, store, "SEED-F"); f.state != "full" || f.summary != "fetched" || f.aliases != 2 {
		t.Errorf("SEED-F, a fetched record, after the seed: %+v; want it untouched", f)
	}
	// Its stale copy is still a variant a finding displayed.
	if f := advRead(t, store, "SEED-F"); f.history != 1 {
		t.Errorf("SEED-F history: %d; want the copy's variant", f.history)
	}

	// Run again from the start (an interrupted seed does): nothing is
	// duplicated and nothing is overwritten.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET summary = 'edited since' WHERE vuln_id = 'SEED-A'`)
	if err := seedAdvisoriesFromFindings(ctx, store, logger, 3); err != nil {
		t.Fatal(err)
	}
	if again := advRead(t, store, "SEED-A"); again.summary != "edited since" || again.history != 2 || again.aliases != 1 {
		t.Errorf("SEED-A after a second seed: %+v; want nothing overwritten or duplicated", again)
	}
}

// The seed's malicious expression and the writers' are one rule.
func TestSeedAndWritersAgreeOnMalicious(t *testing.T) {
	store := openTestStore(t)
	withoutAdvisoryFK(t, store)
	repoID := seedFixture(t, store, "MALEQ-")
	ctx := context.Background()
	cases := []struct {
		id      string
		aliases []string
	}{
		{"MALEQ-1", nil}, {"MALEQ-2", []string{"MAL-1"}}, {"MALEQ-3", []string{"CVE-1", "NORMAL-1"}},
		{"MALEQ-4", []string{"mal-1"}}, {"MALEQ-5", []string{"", "MAL-"}}, {"MALEQ-6", []string{"XMAL-1"}},
	}
	for _, c := range cases {
		rawFinding(t, store, repoID, c.id, "pkg:npm/p@1", "LOW", "", "s", 1, c.aliases, "2026-01-01T00:00:00Z")
	}
	if err := seedAdvisoriesFromFindings(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil)), 1000); err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		seeded := advRead(t, store, c.id).malicious
		var written bool
		aliases := c.aliases
		if aliases == nil {
			aliases = []string{}
		}
		if err := store.pool.QueryRow(ctx, `SELECT `+advisoryMaliciousOfArgsSQL, c.id, aliases).Scan(&written); err != nil {
			t.Fatal(err)
		}
		if seeded != written {
			t.Errorf("%s with aliases %v: the seed says malicious=%v, the writers' expression says %v", c.id, c.aliases, seeded, written)
		}
	}
}

// The whole migrate step on a database with findings and no advisories:
// afterwards every finding has an advisory and the key is validated; a
// second run does nothing; and the database then refuses an orphan.
func TestMigrateAdvisoryStoreEndsWithAValidatedKey(t *testing.T) {
	store := openTestStore(t)
	withoutAdvisoryFK(t, store)
	repoID := seedFixture(t, store, "FKSEED-")
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rawFinding(t, store, repoID, "FKSEED-1", "pkg:npm/p@1", "HIGH", "", "one", 7, []string{"CVE-2099-55", "FKSEED-1"}, "2026-01-01T00:00:00Z")
	// The ledger says the seed already ran (as on a second migrate): the
	// orphan pass alone must cover a finding written since.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.migration_ledger (step_label, tool_version) VALUES ($1, 'test')
		ON CONFLICT (step_label) DO NOTHING`, "v0.29.237 seed the advisory store from the finding copies")

	var errs []error
	migrateAdvisoryStore(ctx, store, logger, &errs)
	if len(errs) > 0 {
		t.Fatalf("migrateAdvisoryStore: %v", errs)
	}
	validated, exists, err := advisoryFindingsFKState(ctx, store)
	if err != nil || !exists || !validated {
		t.Fatalf("the key after the migrate step: exists %v validated %v err %v", exists, validated, err)
	}
	if a := advRead(t, store, "FKSEED-1"); a.state != "seeded" || a.summary != "one" || a.aliases != 1 {
		t.Errorf("the orphan finding's advisory: %+v; want one seeded from its copy with its one alias (its own identifier is not an alias), not an empty stub", a)
	}
	migrateAdvisoryStore(ctx, store, logger, &errs)
	if len(errs) > 0 {
		t.Fatalf("a second run: %v", errs)
	}

	// The database refuses a finding with no advisory (at commit: the key
	// is deferred).
	_, err = store.pool.Exec(ctx, `INSERT INTO aveloxis_data.repo_deps_vulnerabilities (repo_id, vuln_id, package_name, package_purl)
		VALUES ($1, 'FKSEED-ORPHAN', 'p', 'pkg:npm/p@9')`, repoID)
	if err == nil {
		t.Fatal("a finding with no advisory was accepted after the key was validated")
	}
	// The store's own writer never meets that refusal: it inserts the
	// advisory from what its findings carry: 'stub' when they carry
	// nothing, 'seeded' with the copy and its aliases when one does (the
	// first finding with a summary, not the first in the batch).
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		{VulnID: "FKSEED-NEW", PackageName: "p", PackagePurl: "pkg:npm/p@2", Source: "osv.dev"},
		{VulnID: "FKSEED-NEW", PackageName: "p", PackagePurl: "pkg:npm/p@3", Source: "osv.dev"},
		{VulnID: "FKSEED-1", PackageName: "p", PackagePurl: "pkg:npm/p@4", Source: "osv.dev"},
		{VulnID: "FKSEED-RICH", PackageName: "p", PackagePurl: "pkg:npm/p@5", Source: "osv.dev"},
		{VulnID: "FKSEED-RICH", PackageName: "p", PackagePurl: "pkg:npm/p@6", Source: "osv.dev", Severity: "HIGH", CVSSScore: 7.5,
			Summary: "carried", CVEID: "CVE-2099-66", Aliases: []string{"CVE-2099-66", "MAL-2099-66"}},
	}); err != nil {
		t.Fatalf("InsertVulnerabilityBatch for an advisory the store did not hold: %v", err)
	}
	if a := advRead(t, store, "FKSEED-NEW"); a.state != "stub" || a.aliases != 0 {
		t.Errorf("the advisory a finding with no content had to create: %+v; want a stub", a)
	}
	if a := advRead(t, store, "FKSEED-RICH"); a.state != "seeded" || a.summary != "carried" || a.aliases != 2 || !a.malicious || a.source != "osv.dev" {
		t.Errorf("the advisory a finding with content had to create: %+v; want it seeded from that finding, with its two aliases, flagged malicious by its alias", a)
	}
	if a := advRead(t, store, "FKSEED-1"); a.state != "seeded" || a.summary != "one" {
		t.Errorf("an advisory the store already held was changed by a finding batch: %+v", a)
	}
}
