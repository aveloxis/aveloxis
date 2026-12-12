// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
)

// TestSupplyChainRefreshNamesAViewThatIsNotBuilt (AVELOXIS_TEST_DB): a
// refresh that finds one supply-chain view missing among the present ones
// says which, by name (round 2 of the chunk-2 review, DOC2-I2: it was
// skipped silently, while the comment called it a logged no-op). The
// present views are still refreshed and the refresh is not an error.
//
// The view dropped is the FIRST of supplyChainViewNames and each later
// one must log its own refresh (round 3, D3-I6): with the last one
// dropped, a loop that stopped at the missing view (break for continue)
// refreshed everything before it and passed, and the "refresh complete"
// line it read is printed whatever was refreshed.
func TestSupplyChainRefreshNamesAViewThatIsNotBuilt(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	dropSupplyChainViews(t, store)
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	if len(supplyChainViewNames) < 2 {
		t.Fatalf("the test needs a view after the dropped one; supplyChainViewNames lists %d", len(supplyChainViewNames))
	}
	missing := supplyChainViewNames[0]
	mustExecRetry(ctx, t, store, `DROP MATERIALIZED VIEW aveloxis_data.`+missing)

	var log strings.Builder
	if err := RefreshSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(&log, nil))); err != nil {
		t.Fatalf("a refresh with one view not built must not fail: %v", err)
	}
	lines := strings.Split(log.String(), "\n")
	var named []string
	for _, line := range lines {
		if strings.Contains(line, "view="+missing) || strings.Contains(line, "view=aveloxis_data."+missing) {
			named = append(named, line)
		}
	}
	if len(named) != 1 || !strings.Contains(named[0], "not built") {
		t.Errorf("the refresh must say once, by name, that %s is not built; lines naming it: %q\nwhole log:\n%s", missing, named, log.String())
	}
	for _, name := range supplyChainViewNames[1:] {
		refreshed := 0
		for _, line := range lines {
			if strings.Contains(line, `msg="refreshed materialized view"`) && strings.Contains(line, "view=aveloxis_data."+name+" ") {
				refreshed++
			}
		}
		if refreshed != 1 {
			t.Errorf("the present view %s must be refreshed once after the missing %s; %d refresh lines name it:\n%s", name, missing, refreshed, log.String())
		}
	}
	want := fmt.Sprintf(" views=%d ", len(supplyChainViewNames)-1)
	closing := 0
	for _, line := range lines {
		if strings.Contains(line, `msg="supply-chain view refresh complete"`) && strings.Contains(line, want) {
			closing++
		}
	}
	if closing != 1 {
		t.Errorf("the closing line must count the %d present views (%q):\n%s", len(supplyChainViewNames)-1, want, log.String())
	}
}
