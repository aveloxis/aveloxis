// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestInsertCommitBatchAbortsOnCanceledContext pins the 2026-08-18 log-flood
// fix. The Jul 31 2026 production run logged 4,011,288 "failed to upsert
// commit: context canceled" WARNs — one canceled kernel-scale facade job
// emitting a WARN per remaining commit-file row (plus the commit-parent and
// commit-message WARNs) after ctx cancellation, when every remaining upsert
// was guaranteed to fail identically.
//
// Contract pinned here:
//  1. insertCommitBatch checks ctx.Err() inside its per-commit loop and
//     bails out with ONE aggregate log line (carrying the remaining count —
//     the v0.27.39 aggregate-WARN pattern; never silent).
//  2. The per-commit cancel guard returns nil, exactly like the
//     grind-through path did (per-row failures have always been
//     swallowed). Pass 37 added the ONE non-nil return: a batch WRITE
//     that fails under a done ctx returns ctx.Err() so parseGitLog can
//     kill git and surface the cancel — pinned in exec_cancel_test.go.
//     Data outcome is byte-identical by construction — post-cancel upserts
//     all fail anyway.
func TestInsertCommitBatchAbortsOnCanceledContext(t *testing.T) {
	body := facadeFunctionBody(t, "insertCommitBatch")

	if !strings.Contains(body, "ctx.Err() != nil") {
		t.Error("insertCommitBatch must check ctx.Err() in its per-commit " +
			"loop so a canceled job stops grinding (and logging) through the " +
			"rest of the batch")
	}
	if !strings.Contains(body, "remaining") {
		t.Error("the cancel-abort log line must carry the remaining/skipped " +
			"count (aggregate-WARN pattern — one loud line, never silence, " +
			"never per-row spam)")
	}
	// The guard must preserve the existing return contract (return nil, not
	// the ctx error).
	guardIdx := strings.Index(body, "ctx.Err() != nil")
	if guardIdx >= 0 {
		window := body[guardIdx:min(guardIdx+600, len(body))]
		if !strings.Contains(window, "return nil") {
			t.Error("the ctx-cancel guard must `return nil` — per-row " +
				"failures were always swallowed by this function; returning " +
				"an error on cancel would change facade error propagation")
		}
	}

	// v0.27.98 (Copilot finding on PR #181): the v0.27.97 phase split
	// moved parent writes AFTER the build loop's cancel guard — a
	// cancellation during the parents phase would grind through every
	// remaining InsertCommitParent with a WARN per parent (the exact
	// flood class v0.27.91 fixed). The PARENTS region (between the first
	// InsertCommitParent mention's enclosing loop and the message phase)
	// must carry its own guard.
	// Since 0.29.236 the guard is looked for between the parents loop's
	// header and the call, in code with comments stripped, not in a window
	// of 600 characters (the deferred-edge branch grew the loop past it).
	code := srctest.StripGoComments(body)
	loopIdx := strings.Index(code, "for i, pc := range built {")
	if loopIdx < 0 {
		t.Fatal("the parents loop (for i, pc := range built) is missing from insertCommitBatch")
	}
	callIdx := strings.Index(code[loopIdx:], "InsertCommitParent(")
	if callIdx < 0 {
		t.Fatal("InsertCommitParent call missing from the parents loop of insertCommitBatch")
	}
	if !strings.Contains(code[loopIdx:loopIdx+callIdx], "ctx.Err() != nil") {
		t.Error("the parents phase needs its own ctx-cancel guard, inside its loop and before the " +
			"InsertCommitParent call: it runs after the build guard, so a cancellation there re-creates the " +
			"per-row WARN flood (PR #181 finding)")
	}
	// The edges written after the walk (0.29.236) carry the same guard.
	deferred := srctest.StripGoComments(facadeFunctionBody(t, "insertDeferredParents"))
	dCall := strings.Index(deferred, "InsertCommitParent(")
	if dCall < 0 {
		t.Fatal("InsertCommitParent call missing from insertDeferredParents")
	}
	if !strings.Contains(deferred[:dCall], "ctx.Err() != nil") {
		t.Error("insertDeferredParents needs a ctx-cancel guard before its InsertCommitParent call")
	}
}

// facadeFunctionBody extracts a FacadeCollector method body from facade.go
// (up to the next top-level func declaration).
func facadeFunctionBody(t *testing.T, funcName string) string {
	t.Helper()
	data, err := os.ReadFile("facade.go")
	if err != nil {
		t.Fatalf("read facade.go: %v", err)
	}
	src := string(data)
	marker := "func (f *FacadeCollector) " + funcName + "("
	start := strings.Index(src, marker)
	if start < 0 {
		t.Fatalf("%s not found in facade.go", funcName)
	}
	rest := src[start:]
	if end := strings.Index(rest[1:], "\nfunc "); end >= 0 {
		rest = rest[:end+1]
	}
	return rest
}
