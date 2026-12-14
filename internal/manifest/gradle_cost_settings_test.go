// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
)

// The settings evaluator's cost sites of round 8's audit (item 6: the
// mentionsProjects memo and its charge, listLimit, the list reference's
// charge, the plugins and dependencyResolutionManagement bodies' charges,
// the loop element's charge, the per-level charge of a list value, and the
// interpolation caps), pinned (the whole-branch review of 0.29.315 to
// 0.29.327, round 9, C9-4: the nine reverted together, the package passed).
// A charge removed leaves a scan the work bound does not count: the walk
// reads on where it should stop, and only time shows it, which the race
// detector does not judge. So each charge is pinned by the work it must
// count, derived from the shape the test builds (how many runs, how many
// tokens a run reads), and each cap by the memory it keeps, against a twin
// of the shape that the cap does not reach. The shapes are the audit's
// (WB/fix19/audit, zz_audit_settings_cost_test.go); their scaling forms are
// in gradleCostFamilies (r9a-*).

// costSettingsList is a settings list literal of k elements, each the
// quoted elem.
func costSettingsList(k int, elem string) string {
	parts := make([]string, k)
	for i := range parts {
		parts[i] = "'" + elem + "'"
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// costWords is n words w, one space apart, on one line.
func costWords(w string, n int) string {
	return strings.TrimSpace(strings.Repeat(w+" ", n))
}

// costSettingsLoop is a list of k elements and a loop over it whose body
// is the one block given, holding body.
func costSettingsLoop(k int, block, body string) string {
	return "def L = " + costSettingsList(k, "a") + "\nL.each {\n" + block + " {\n" + body + "\n}\n}\n"
}

// costSettingsNested is d loops over a one-element list, nested, each
// binding a name of its own (so the innermost run holds d names), around
// inner.
func costSettingsNested(d int, inner string) string {
	var b strings.Builder
	for i := range d {
		fmt.Fprintf(&b, "['a'].each { p%d ->\n", i)
	}
	b.WriteString(inner)
	b.WriteString(strings.Repeat("}\n", d))
	return b.String()
}

// costSettingsDoubling is a list of two names and depth lines, each a
// list of the line before twice: the line i list has 2^(i+1) names.
// grow, when false, is its twin: each line holds the line before and one
// name more, so no list is longer than depth+2 names.
func costSettingsDoubling(depth int, grow bool) string {
	var b strings.Builder
	b.WriteString("def L0 = ['a', 'a']\n")
	for i := 1; i <= depth; i++ {
		if grow {
			fmt.Fprintf(&b, "def L%d = [L%d, L%d]\n", i, i-1, i-1)
		} else {
			fmt.Fprintf(&b, "def L%d = [L%d, 'a']\n", i, i-1)
		}
	}
	return b.String()
}

// costLongScalar is the length of the scalar the interpolation shapes
// name: just under gradleInterpolatedLimit, so the scalar itself is known
// and two of it are past the cap.
const costLongScalar = gradleInterpolatedLimit - 4

// costSettingsInterp names the scalar P (of plen bytes) refs times in one
// string; costSettingsPlus adds it to itself refs times.
func costSettingsInterp(plen, refs int) string {
	return "def P = '" + strings.Repeat("x", plen) + "'\ndef Q = \"" + strings.Repeat("$P", refs) + "\"\n"
}

func costSettingsPlus(plen, refs int) string {
	return "def P = '" + strings.Repeat("x", plen) + "'\ndef Q = P" + strings.Repeat(" + P", refs) + "\n"
}

// costSettingsRead reads a root build beside settings: the most work of
// any evaluation and the bytes the read allocated. The root's own row must
// be read (the shapes are settings the reader reads, not refuses).
func costSettingsRead(t *testing.T, settings string) (work int, alloc uint64) {
	t.Helper()
	root := writeTree(t, map[string]string{"settings.gradle": settings, "build.gradle": "dependencies { implementation 'g:r:1.0' }\n"})
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	d, _, work := gradleWork(t, root, "build.gradle")
	runtime.ReadMemStats(&after)
	if d.Failure != nil {
		t.Fatalf("the build was refused (%v); the shape must read", d.Failure)
	}
	if len(d.Deps) != 1 || d.Deps[0].Name != "g:r" {
		t.Fatalf("the root's row g:r was not read: %+v", d.Deps)
	}
	return work, after.TotalAlloc - before.TotalAlloc
}

// TestGradleSettingsSitesChargeWhatTheyRead: each charge site of the audit
// counts what it reads, on every run it reads it, and the memo reads an
// unread statement once. Every bound is derived from the shape: the runs
// times the tokens a run reads. Proven red by reverting each site alone in
// a scratch copy of 0.29.327 (WB/fix22/mutants.py).
func TestGradleSettingsSitesChargeWhatTheyRead(t *testing.T) {
	const runs, tokens = 64, 2000 // a loop's elements, and the tokens of the block it runs
	body := costWords("x", tokens)
	for _, c := range []struct {
		name, settings string
		least          int // the work the site must count
	}{
		// The plugins body is read on every run of the loop, so charged on
		// every run: runs x its tokens.
		{"plugins body", costSettingsLoop(runs, "plugins", body), runs * tokens},
		// settingsCatalogues reads the dependencyResolutionManagement body
		// on every run: the same.
		{"dependencyResolutionManagement body", costSettingsLoop(runs, "dependencyResolutionManagement", body), runs * tokens},
		// A named list is split on every reference: each charged the
		// list's bytes (refs x elements x 17 bytes: 16 and a separator).
		{"list reference", "def L = " + costSettingsList(1000, strings.Repeat("a", 16)) + "\n" + strings.Repeat("L.each {}\n", runs), runs * (1000*17 - 1)},
		// A list of depth d is split at every level, each level charged its
		// tokens: 3 + 5 + .. + (2d+1), more than d squared.
		{"list levels", "def L = " + strings.Repeat("[", 1000) + "'a'" + strings.Repeat("]", 1000) + "\n", 1000 * 1000},
		// Every element of a loop copies the names bound around it: 1000
		// elements inside 64 loops cost at least 1000 x (1 + 64).
		{"loop element", costSettingsNested(runs, "def L = "+costSettingsList(1000, "a")+"\nL.each {}\n"), 1000 * (1 + runs)},
	} {
		t.Run(c.name, func(t *testing.T) {
			work, _ := costSettingsRead(t, c.settings)
			t.Logf("work %d, at least %d", work, c.least)
			if work < c.least {
				t.Errorf("the work counted is %d, under the %d this shape's site reads: the site is not charged on every run", work, c.least)
			}
		})
	}

	// The memo: an unread statement in a loop is read once (charged once),
	// not once a run. runs-1 more runs cost less than half of reading it
	// again on each.
	t.Run("unread statement read once", func(t *testing.T) {
		one, _ := costSettingsRead(t, costSettingsLoop(1, "foo", body))
		many, _ := costSettingsRead(t, costSettingsLoop(runs, "foo", body))
		t.Logf("work %d at one run, %d at %d", one, many, runs)
		if more, half := many-one, (runs-1)*tokens/2; more >= half {
			t.Errorf("%d more runs of an unread statement cost %d, at least half of reading its %d tokens again on each (%d): it is read on every run", runs-1, more, tokens, half)
		}
	})
	// Its charge: the one read of an unread block is charged its tokens,
	// as the plugins arm charges a plugins block of the same tokens (the
	// two files differ in one name; everything else they cost is the same:
	// 12,066 and 12,067 on 0.29.327, 10,061 for the unread block with its
	// charge removed).
	t.Run("unread statement charged", func(t *testing.T) {
		unread, _ := costSettingsRead(t, "foo {\n"+body+"\n}\n")
		plugins, _ := costSettingsRead(t, "plugins {\n"+body+"\n}\n")
		t.Logf("work %d for the unread block, %d for the plugins block", unread, plugins)
		if unread < plugins-tokens/2 {
			t.Errorf("an unread block of %d tokens cost %d, a plugins block of the same tokens %d: the unread block's read is not charged", tokens, unread, plugins)
		}
	})
}

// TestGradleSettingsValuesStayInsideTheirCaps: listLimit (a list holds at
// most the settings file's bytes) and the two interpolation caps (a value
// is at most gradleInterpolatedLimit bytes, in value and in interpolate)
// keep memory bounded. Each shape is read beside its twin, the same lines
// with nothing for the cap to stop (a list that grows by one name a line,
// a one-byte scalar), and may allocate at most scalingLimit times what
// the twin does. Without listLimit the doubling list of 16 lines allocated
// 116 MB (938 times its twin; 1.9 GB at 20 lines, and from 432 bytes the
// audit's 555 MB); without value's cap the sum of 1,600 long scalars 28 MB
// (21 times), without interpolate's the string of them 31 MB (260 times).
func TestGradleSettingsValuesStayInsideTheirCaps(t *testing.T) {
	for _, c := range []struct{ name, shape, twin string }{
		{"listLimit: a list doubled on every line", costSettingsDoubling(16, true), costSettingsDoubling(16, false)},
		{"value: a long scalar added to itself", costSettingsPlus(costLongScalar, 1600), costSettingsPlus(1, 1600)},
		{"interpolate: a long scalar named in one string", costSettingsInterp(costLongScalar, 1600), costSettingsInterp(1, 1600)},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, shape := costSettingsRead(t, c.shape)
			_, twin := costSettingsRead(t, c.twin)
			t.Logf("allocated %d, the twin %d", shape, twin)
			if float64(shape) > scalingLimit*float64(twin) {
				t.Errorf("the shape allocated %d bytes, %.1f times its twin's %d: the cap does not hold it", shape, float64(shape)/float64(twin), twin)
			}
		})
	}
}
