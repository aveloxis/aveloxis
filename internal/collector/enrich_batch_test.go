// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Source-contract tests for v0.18.29 Fix 4: contributor enrichment
// upserts are batched, not per-login.
//
// Background: at v0.18.28, EnrichThinContributors loops over up to 14000
// thin logins and calls store.UpsertContributor(ctx, contrib) once per
// login (enrich.go:55). Each call wraps a single contributor in a
// fresh transaction. With Fix 2 making enrichment periodic, that's
// 14000 individual transactions every 30 minutes. The bleeding stop
// (Fix 3) handles correctness; this fix handles efficiency by
// accumulating into a slice and flushing via UpsertContributorBatch
// (which already does in-memory dedup and a single transaction per
// batch — postgres.go:1089).

package collector

import (
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestEnrichThinContributorsBatchesUpserts pins the batch-flush pattern.
// The function should accumulate the answers into a slice and hand them to
// the store in ONE call (RecordEnrichmentAnswers, which flushes them
// through the batch upsert) instead of calling UpsertContributor per login.
// It writes contributors through no other door: an answer is for a LOGIN,
// and only the store's function, which is given the row that was asked
// about, decides what of it may be written.
func TestEnrichThinContributorsBatchesUpserts(t *testing.T) {
	src := mustReadEnrichSource(t)
	body := extractEnrichFunc(src, "EnrichThinContributors")
	if body == "" {
		t.Fatal("could not locate EnrichThinContributors body")
	}

	if strings.Count(body, "store.RecordEnrichmentAnswers(ctx, enriched)") != 1 {
		t.Error("EnrichThinContributors must hand its answers to store.RecordEnrichmentAnswers in one call " +
			"(not UpsertContributor per login). Per-login transactions waste DB write capacity at scale; " +
			"the store's function flushes them through the batch path, which does in-memory dedup and a single transaction.")
	}
	for _, door := range []string{"UpsertContributorBatch(", "UpsertContributor(", "UpsertContributorFull("} {
		if strings.Contains(body, door) {
			t.Errorf("EnrichThinContributors calls %s: an answer of the enrichment is written only through "+
				"RecordEnrichmentAnswers, beside the id of the row it was asked for", door)
		}
	}
	store := srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) RecordEnrichmentAnswers(")
	if strings.Count(store, "s.upsertContributorBatch(ctx, batch, true)") != 1 {
		t.Error("RecordEnrichmentAnswers must flush its answers through the batch upsert, once, as a batch that makes no rows")
	}
}

// TestEnrichThinContributorsAccumulatesBeforeFlush pins that the batch
// flush happens AFTER the API loop completes — not inside the loop
// (which would defeat the point).
func TestEnrichThinContributorsAccumulatesBeforeFlush(t *testing.T) {
	src := mustReadEnrichSource(t)
	body := extractEnrichFunc(src, "EnrichThinContributors")
	if body == "" {
		t.Fatal("source structure changed (a skip would hide it): EnrichThinContributors not yet refactored")
	}
	// Expect a slice accumulator declared somewhere in the body: the
	// answers, each beside the id of the row it was asked for.
	if !strings.Contains(body, "[]db.EnrichmentAnswer") {
		t.Error("EnrichThinContributors must declare a []db.EnrichmentAnswer accumulator " +
			"inside the function — that's the slice that gets handed to RecordEnrichmentAnswers.")
	}
	// And the hand-over comes after the loop that asks the forge.
	loop, flush := strings.Index(body, "client.EnrichContributor(ctx, login)"), strings.Index(body, "store.RecordEnrichmentAnswers(")
	if loop < 0 || flush < loop {
		t.Error("EnrichThinContributors must hand the answers over after the lookup loop, not inside or before it")
	}
}

// TestCollectContributorsBatchesUpserts was removed in v0.26.2: the
// legacy Collector.collectContributors path no longer exists — the
// one-shot collect delegates to the staged pipeline, whose processor
// already batch-upserts contributors.

func mustReadEnrichSource(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile("enrich.go")
	if err != nil {
		t.Fatalf("read enrich.go: %v", err)
	}
	return string(data)
}

func extractEnrichFunc(src, name string) string {
	marker := "func " + name + "("
	idx := strings.Index(src, marker)
	if idx < 0 {
		return ""
	}
	rest := src[idx:]
	if end := strings.Index(rest[1:], "\nfunc "); end > 0 {
		return rest[:end+1]
	}
	return rest
}
