// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
)

// TestStoredScorecardModeReadsWhatTheReplaceReads (0.30.4): the read-only
// probe the scorecard phase asks before a local fallback must answer what
// ReplaceScorecard reads under its lock: nothing stored, then local, then
// remote once a remote set replaced it. A wrong "not remote" would bring back
// the discarded local runs; a wrong "remote" would skip a fallback whose
// result would have been written.
func TestStoredScorecardModeReadsWhatTheReplaceReads(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	repoID := seedScorecardRepo(t, store, ctx, "_avscprobe")

	probe := func(wantMode string, wantFound bool) {
		t.Helper()
		mode, found, err := store.StoredScorecardMode(ctx, repoID)
		if err != nil {
			t.Fatalf("StoredScorecardMode: %v", err)
		}
		if mode != wantMode || found != wantFound {
			t.Fatalf("StoredScorecardMode = (%q, %v), want (%q, %v)", mode, found, wantMode, wantFound)
		}
	}
	probe("", false)

	local := []ScorecardRow{{Name: ScorecardOverallName, Score: "3.0"}, {Name: "Binary-Artifacts", Score: "10"}}
	if written, err := store.ReplaceScorecard(ctx, repoID, "local", local, d9Allow("local")); err != nil || !written {
		t.Fatalf("local over empty: written=%v err=%v", written, err)
	}
	probe("local", true)

	remote := []ScorecardRow{{Name: ScorecardOverallName, Score: "7.0"}, {Name: "Code-Review", Score: "8"}}
	if written, err := store.ReplaceScorecard(ctx, repoID, "remote", remote, d9Allow("remote")); err != nil || !written {
		t.Fatalf("remote over local: written=%v err=%v", written, err)
	}
	probe("remote", true)
}

// TestStoredScorecardModeReturnsAnErrorNotNoSet (SR-5): a failed read is an
// error, never found=false.
func TestStoredScorecardModeReturnsAnErrorNotNoSet(t *testing.T) {
	store, _ := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, found, err := store.StoredScorecardMode(ctx, 1); err == nil || found {
		t.Fatalf("on a dead context: found=%v err=%v, want an error and found=false", found, err)
	}
}
