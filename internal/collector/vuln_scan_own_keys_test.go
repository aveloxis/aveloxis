// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/scantarget"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The packages the target builder left out as the repository's own reach
// the linking, which labels with them the closures that are not fixes. The
// behaviour is tested end to end against a database
// (TestAPackageMovingBetweenOwnAndDependencyClosesWithItsReason); this is
// the wiring, where the unit tier can see it.
func TestScanHandsLinkingThePackagesItLeftOutAsOwn(t *testing.T) {
	scan := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func ScanVulnerabilities("))
	if n := strings.Count(scan, "OwnExcludedKeys: set.SelfExcludedKeys"); n != 1 {
		t.Errorf("ScanVulnerabilities sets linking's OwnExcludedKeys from the target set %d times; want once, where it builds the Universe", n)
	}
}

// A re-link keeps the keys whole when it cuts the targets down to its
// scope: they label what it closes inside the scope.
func TestRestrictToScopeKeepsTheKeysLeftOutAsOwn(t *testing.T) {
	set := &scantarget.Set{
		Purls: []string{"pkg:npm/a@1.0.0", "pkg:npm/b@2.0.0"},
		Targets: map[string]model.VulnScanTarget{
			"pkg:npm/a@1.0.0": {Purl: "pkg:npm/a@1.0.0", Kind: model.DependencyKindDirect},
			"pkg:npm/b@2.0.0": {Purl: "pkg:npm/b@2.0.0", Kind: model.DependencyKindDirect},
		},
		SelfExcludedKeys: map[string]bool{"maven|com.example:service": true, "npm|own-lib": true},
	}
	restrictToScope(set, map[string]bool{"npm|a": true, "maven|com.example:service": true})
	if !reflect.DeepEqual(set.Purls, []string{"pkg:npm/a@1.0.0"}) {
		t.Fatalf("purls after the cut = %v", set.Purls)
	}
	if want := map[string]bool{"maven|com.example:service": true, "npm|own-lib": true}; !reflect.DeepEqual(set.SelfExcludedKeys, want) {
		t.Errorf("keys left out as own after the cut = %v, want %v", set.SelfExcludedKeys, want)
	}
}
