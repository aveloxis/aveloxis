// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/collector"
)

// A confirmation that applied nothing because another process holds the
// source exits non-zero; one the operator declined, or one that applied,
// does not (review round 7).
func TestConfirmExitsNonZeroOnlyWhenTheSourceIsBusy(t *testing.T) {
	if err := confirmSkipError(collector.EnrichBusy); err == nil || !strings.Contains(err.Error(), "nothing was applied") {
		t.Errorf("a busy source: %v, want an error that says nothing was applied", err)
	}
	for _, skipped := range []string{"", collector.EnrichDeclined} {
		if err := confirmSkipError(skipped); err != nil {
			t.Errorf("skipped %q: %v, want no error", skipped, err)
		}
	}
}
