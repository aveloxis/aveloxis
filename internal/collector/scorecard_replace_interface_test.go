// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Copilot review on PR #203: the persist half must not be able to
// interleave a mode check with another writer's rotation. The store
// interface therefore exposes ONE fused operation and nothing the
// collector could sequence itself (SR-18).
func TestScorecardStoreIsOneFusedOperation(t *testing.T) {
	b, err := os.ReadFile("scorecard.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	i := strings.Index(src, "type scorecardStore interface {")
	if i < 0 {
		t.Fatal("scorecardStore interface missing")
	}
	body := src[i:]
	body = body[:strings.Index(body, "\n}")]
	if !strings.Contains(body, "ReplaceScorecard(") {
		t.Error("scorecardStore must expose ReplaceScorecard (check + rotate + insert in one store transaction)")
	}
	for _, banned := range []string{"CurrentScorecardMode(", "RotateScorecardToHistory(", "InsertScorecardResult("} {
		if strings.Contains(body, banned) {
			t.Errorf("scorecardStore must not expose %s — a collector that can call it can interleave it with another writer", banned)
		}
	}
	// 0.30.4: the one reviewed read-only exception. StoredScorecardMode only
	// decides whether a local run is worth making (its result would be
	// refused); it must never decide a write. So ReplaceScorecard has exactly
	// one caller in the package, persistScorecard, and its policy is always
	// scorecardReplaceAllowed(mode), never a value derived from the probe.
	methods := 0
	for _, line := range strings.Split(body, "\n") {
		if l := strings.TrimSpace(line); l != "" && !strings.HasPrefix(l, "//") && strings.Contains(l, "(ctx context.Context") {
			methods++
		}
	}
	if methods != 2 || !strings.Contains(body, "StoredScorecardMode(") {
		t.Errorf("scorecardStore must be ReplaceScorecard plus the read-only StoredScorecardMode (found %d methods)", methods)
	}
	pkg := srctest.StripGoComments(srctest.PackageSource(t, "internal/collector", 50))
	if n := strings.Count(pkg, ".ReplaceScorecard("); n != 1 {
		t.Errorf("ReplaceScorecard must have exactly one caller in the collector (persistScorecard), found %d", n)
	}
	// The read has one caller too, and it puts the question the persist
	// asks: localResultRefused, in front of every local run. A second reader
	// is a second spelling of "would a local result be refused".
	if n := strings.Count(pkg, ".StoredScorecardMode("); n != 1 {
		t.Errorf("StoredScorecardMode must have exactly one caller in the collector (localResultRefused), found %d", n)
	}
	asks := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func localResultRefused("))
	if !strings.Contains(asks, "store.StoredScorecardMode(ctx, repoID)") ||
		!strings.Contains(asks, `!scorecardReplaceAllowed("local")(storedMode, storedFound)`) {
		t.Error("localResultRefused must read the stored mode and answer with the persist's own rule, scorecardReplaceAllowed(\"local\")")
	}
	persist := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func persistScorecard("))
	if !strings.Contains(persist, "store.ReplaceScorecard(ctx, repoID, mode, rows, scorecardReplaceAllowed(mode))") {
		t.Error("persistScorecard must pass scorecardReplaceAllowed(mode) as the write policy")
	}
}
