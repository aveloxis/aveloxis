// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import "testing"

// Two tests keep a list of the fixed registries' base addresses:
// shippedRegistryBases holds the addresses by package manager (the boundary
// tests and the docs check read it), and registryBaseVars holds the
// variables by name (a fixture swaps them for a test server). A registry
// added to one list and not the other would leave a fixture asking a real
// registry, or a boundary test without that registry. The two must hold the
// same addresses, one each.
func TestTheTwoListsOfRegistryBasesAgree(t *testing.T) {
	vars := registryBaseVars()
	if len(shippedRegistryBases) != len(vars) {
		t.Errorf("shippedRegistryBases has %d registries and registryBaseVars has %d", len(shippedRegistryBases), len(vars))
	}
	shipped := map[string]string{}
	for manager, base := range shippedRegistryBases {
		if other, twice := shipped[base]; twice {
			t.Errorf("shippedRegistryBases gives %s and %s the same address %s", other, manager, base)
		}
		shipped[base] = manager
	}
	swappable := map[string]bool{}
	for name, base := range vars {
		swappable[*base] = true
		if _, ok := shipped[*base]; !ok {
			t.Errorf("registryBaseVars has %s (%s), which shippedRegistryBases lacks", name, *base)
		}
	}
	for base, manager := range shipped {
		if !swappable[base] {
			t.Errorf("shippedRegistryBases has %s (%s), which registryBaseVars lacks: a fixture would leave that registry's real address in place", manager, base)
		}
	}
}
