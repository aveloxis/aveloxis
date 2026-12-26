// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The lines that count an analysis's lookups are one line per ecosystem,
// taken from maps keyed by the package manager. A Go map is ranged in a
// different order each time, so a repository with several ecosystems logged
// its lines in a different order at every analysis, and two logs of the
// same commit could not be compared line for line. The managers are taken
// in name order.
func TestManagersInOrderIsOneOrderEveryTime(t *testing.T) {
	counts := map[string]int{}
	var want []string
	for i := 0; i < 12; i++ {
		// 7 is coprime with 12: every name is written once, in an order
		// that is neither sorted nor reversed.
		name := fmt.Sprintf("manager-%02d", (i*7+3)%12)
		counts[name] = i + 1
		want = append(want, name)
	}
	slices.Sort(want)
	for i := 0; i < 32; i++ {
		if got := managersInOrder(counts); !reflect.DeepEqual(got, want) {
			t.Fatalf("call %d: %v; want the managers in name order, %v", i, got, want)
		}
	}
	if got := managersInOrder(nil); len(got) != 0 {
		t.Errorf("no counts gave %v; want none", got)
	}
}

// The wiring: the two per-ecosystem loops of the lookup lines go through
// managersInOrder, and neither ranges its map directly.
func TestLibyearLookupLinesTakeTheirManagersInOrder(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (ac *AnalysisCollector) scanLibyear("))
	for _, counts := range []string{"resolveFailures", "notOnRegistries"} {
		if !strings.Contains(body, "range managersInOrder("+counts+")") {
			t.Errorf("scanLibyear does not take the managers of %s through managersInOrder", counts)
		}
		if strings.Contains(body, "range "+counts+" {") {
			t.Errorf("scanLibyear ranges %s directly: its lines come in map order", counts)
		}
	}
}
