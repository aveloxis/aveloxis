// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// wb1BundleBuild is a catalogue of n libraries, a bundle big of the first
// inBig of them and a bundle rest of the others, and a build file that
// gives big p times in a plugins {} block. Two such builds with the same n
// and p differ only in how many libraries big holds: their files are the
// same length, and every statement but the accessor's loop costs the same.
func wb1BundleBuild(n, inBig, p int) map[string]string {
	var toml strings.Builder
	toml.WriteString("[libraries]\n")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&toml, "l%d = \"g%d:a%d:1.0\"\n", i, i, i)
	}
	refs := func(lo, hi int) string {
		var s []string
		for i := lo; i < hi; i++ {
			s = append(s, fmt.Sprintf("\"l%d\"", i))
		}
		return strings.Join(s, ",")
	}
	fmt.Fprintf(&toml, "[bundles]\nbig = [%s]\nrest = [%s]\n", refs(0, inBig), refs(inBig, n))
	return map[string]string{"settings.gradle": "rootProject.name='r'\n", "gradle/libs.versions.toml": toml.String(),
		"build.gradle": "plugins {\n" + strings.Repeat("alias(libs.bundles.big)\n", p) + "}\n"}
}

// The whole-branch review of 0.29.315 to 0.29.319, round 1, E-1: a bundle
// given to a plugins {} alias ran the accessor's loop over the bundle's
// libraries (a site string formatted and a row built for each, then all
// dropped) on every alias, uncharged: 20,000 aliases of a 2,000-library
// bundle (about 540 KB) took 42 s where 0.29.314 took 0.09 s, at 0.12% of
// the work bound. The loop is charged now, the bytes it builds for each
// library, and the probe is refused by the bound (Gradle refuses a bundle
// given to alias(..) in a plugins block: it is no plugin).
func TestABundleGivenToAPluginAliasIsCharged(t *testing.T) {
	// The cost pin, between two builds of one baseline: 200 aliases of a
	// bundle of 500 libraries against 200 of a bundle of one, the other
	// 499 in another bundle. The first's work is at least one unit per
	// library per alias more.
	work := func(files map[string]string) int {
		root := writeTree(t, files)
		tr := newGradleTree(root, nil)
		defer tr.Close()
		e := tr.evalFor(filepath.Join(root, "build.gradle"))
		if e.over || e.broken != nil {
			t.Fatalf("not read: over %t, broken %v", e.over, e.broken)
		}
		return e.work
	}
	small, big := work(wb1BundleBuild(500, 1, 200)), work(wb1BundleBuild(500, 500, 200))
	if big-small < 200*499 {
		t.Errorf("200 aliases of a 500-library bundle charged %d more than of a bundle of one; want at least %d", big-small, 200*499)
	}
}

// The review's shape, as a bound probe (gradleBoundProbes' pattern and
// gradleJudgeProbe's bounds): it must be refused by the work bound, not
// read.
func TestABundleGivenToAPluginAliasStaysInsideTheChildsLimits(t *testing.T) {
	p := gradleProbe{"E-1: 20,000 plugins aliases of a 2,000-library bundle", wb1BundleBuild(2_000, 2_000, 20_000), "build.gradle"}
	size := 0
	for _, b := range p.files {
		size += len(b)
	}
	took, heap, rows, failure := runGradleProbe(t, p)
	t.Logf("%s: %d bytes, %s, peak heap %.1f MiB, rows %d, failure %v", p.name, size, took, float64(heap)/(1<<20), rows, failure)
	// gradleJudgeProbe's bounds, and gradleProbeMustRefuse's verdict, on
	// the one run.
	if size > 1<<20 {
		t.Errorf("%d bytes; a probe is under 1 MiB", size)
	}
	// Wall time only without the race detector (gradleJudgeProbe's rule;
	// race_on_test.go): refused, the probe takes under half a second without
	// it and about 7 s with it locally, several times that on a shared CI
	// runner. The heap bound and the refusal are judged under it too
	// (0.29.332).
	if (!raceEnabled && took > gradleProbeTimeLimit) || heap > gradleProbeHeapLimit {
		t.Errorf("%s and %d MiB; the bound is %s and %d MiB", took, heap>>20, gradleProbeTimeLimit, gradleProbeHeapLimit>>20)
	}
	if failure == nil || !errors.Is(failure, errGradleBuildTooCostly) {
		t.Errorf("read whole (%d rows, %v); its work is past the bound, so a charge is missing", rows, failure)
	}
}
