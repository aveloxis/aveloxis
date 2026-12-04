// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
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
func TestSupplyChainRefreshNamesAViewThatIsNotBuilt(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	dropSupplyChainViews(t, store)
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	missing := supplyChainViewNames[len(supplyChainViewNames)-1]
	mustExecRetry(ctx, t, store, `DROP MATERIALIZED VIEW aveloxis_data.`+missing)

	var log strings.Builder
	if err := RefreshSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(&log, nil))); err != nil {
		t.Fatalf("a refresh with one view not built must not fail: %v", err)
	}
	var named []string
	for _, line := range strings.Split(log.String(), "\n") {
		if strings.Contains(line, "view="+missing) || strings.Contains(line, "view=aveloxis_data."+missing) {
			named = append(named, line)
		}
	}
	if len(named) != 1 || !strings.Contains(named[0], "not built") {
		t.Errorf("the refresh must say once, by name, that %s is not built; lines naming it: %q\nwhole log:\n%s", missing, named, log.String())
	}
	if !strings.Contains(log.String(), "supply-chain view refresh complete") {
		t.Errorf("the present views must still be refreshed:\n%s", log.String())
	}
}
