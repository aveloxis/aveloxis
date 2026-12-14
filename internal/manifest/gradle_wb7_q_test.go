// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Round 7 of the whole-branch review of 0.29.315 to 0.29.325, Q7-1: the
// scan of writes read the callee's name again for every argument of the
// call (gradleSettingsRoot over the whole root-word prefix for V-4's
// iteration check, and the method's name found from the end of the text),
// uncharged: O(len(callee) x arguments). Settings with
// settings.settings...each(a, a, ..) of 220 KB took 3.4 s where 0.29.324
// took 0.04 s; 660 KB 30 s, 1.32 MB 120 s, about 180 s at 1.6 MB, past
// the manifest child's CPU limit, with the work counter unchanged
// (WB/r7-Q/genq.py iterroot, iterroot_cmd, iterroot_ext). The facts the
// scan reads of a callee are now found once per callee
// (gradleCalleeFacts), and their bytes are charged.

// wb7qNamed is the reviewer's prelude (genq.py NAMED): a decided name, so
// the settings gate runs.
const wb7qNamed = "include 'a'\nproject(':a').buildFileName = 'a.gradle'\ndef n = 'x'\n"

func wb7qWork(t *testing.T, settings string) (time.Duration, int) {
	t.Helper()
	root := gradleWriteFiles(t, map[string]string{
		"settings.gradle": settings,
		"build.gradle":    "dependencies { implementation 'g:r:1.0' }\n",
		"a/a.gradle":      "dependencies { implementation 'g:a:1.0' }\n",
	})
	start := time.Now()
	d, _, work := gradleWork(t, root, "a/a.gradle")
	el := time.Since(start)
	if d.Failure != nil && errors.Is(d.Failure, errGradleBuildTooCostly) {
		t.Fatalf("refused by the work bound (work %d)", work)
	}
	return el, work
}

// The time pin: each shape at about 200 KB against an input of equal
// baseline, the same bytes and tokens with a callee whose first word is no
// settings root (settingz.), whose root walk stops at once. Before the fix
// the root callee took about 3 s and the other a few milliseconds.
func TestWB7Q1ACalleeIsReadOncePerCall(t *testing.T) {
	const n = 18000
	shapes := map[string]func(root string) string{
		"parentheses": func(root string) string {
			return wb7qNamed + strings.Repeat(root+".", n) + "each(" + strings.Repeat("a,", n) + "a)\n"
		},
		"command expression": func(root string) string {
			return wb7qNamed + strings.Repeat(root+".", n) + "each " + strings.Repeat("a, ", n) + "a\n"
		},
		"ext prefix": func(root string) string {
			r := "ext"
			if root != "settings" {
				r = "exz"
			}
			return wb7qNamed + strings.Repeat(r+".", n) + "x.each(" + strings.Repeat("a,", n) + "a)\n"
		},
	}
	for name, shape := range shapes {
		elRoot, _ := wb7qWork(t, shape("settings"))
		elOther, _ := wb7qWork(t, shape("settingz"))
		t.Logf("%s: %v (control %v)", name, elRoot, elOther)
		if elRoot > 10*elOther+500*time.Millisecond {
			t.Errorf("%s: %v against the control's %v; the callee is read once per call", name, elRoot, elOther)
		}
	}
}

// The charge pin: the callee's bytes are charged once per call whose
// arguments the scan reads. The rest of the evaluation already charges a
// longer statement for its bytes, so the pin compares differences: the
// same two prefix lengths with plain names for arguments (the scan reads
// the callee) and with strings (it never does). Before the fix both
// differences were equal (22,000 each for 18,000 more bytes: the scan
// charged nothing); the scan's own charge is now at least the extra bytes,
// and well under one charge per argument.
func TestWB7Q1TheCalleeIsCharged(t *testing.T) {
	const short, long, args = 1000, 3000, 50
	for name, shape := range map[string]func(p int, arg string) string{
		"parentheses": func(p int, arg string) string {
			return wb7qNamed + strings.Repeat("settings.", p) + "each(" + strings.Repeat(arg+",", args) + arg + ")\n"
		},
		"command expression": func(p int, arg string) string {
			return wb7qNamed + strings.Repeat("settings.", p) + "each " + strings.Repeat(arg+", ", args) + arg + "\n"
		},
	} {
		work := func(p int, arg string) int {
			_, w := wb7qWork(t, shape(p, arg))
			return w
		}
		names := work(long, "a") - work(short, "a")
		strs := work(long, "'a'") - work(short, "'a'")
		extra := (long - short) * len("settings.")
		t.Logf("%s: %d more with names, %d with strings; %d more bytes", name, names, strs, extra)
		if names-strs < extra {
			t.Errorf("%s: %d more prefix bytes: %d more work with names, %d with strings; the callee's bytes are charged", name, extra, names, strs)
		}
		if names-strs > 2*extra+2 {
			t.Errorf("%s: %d more prefix bytes: %d more work with %d names, %d with strings; once per call, not per argument", name, extra, names, args, strs)
		}
	}
}

// gradleCalleeFacts' edges: the method is the last segment; the root is
// the settings chain's first other word when a method follows it; argCall
// and read are gradleSettingsArgCall's and gradleSettingsReadCalls'
// answers for the method; the steps are the bytes the reads passed over
// (the method found and hashed twice, the root walked).
func TestWB7Q1CalleeFacts(t *testing.T) {
	for _, c := range []struct {
		text, last, root string
		argCall, read    bool
	}{
		{"include", "include", "", true, false},
		{"cfg.each", "each", "cfg", true, true},
		{"settings.ext.cfg.each", "each", "cfg", true, true},
		{"settings.settings.each", "each", "", true, true},
		{"ext.x.toSorted", "toSorted", "x", true, true},
		{"a.b.c", "c", "a", false, false},
		{"settings", "settings", "", false, false},
		{"f", "f", "", false, false},
	} {
		f, steps := gradleCalleeFacts(c.text)
		if f.last != c.last || f.root != c.root || f.argCall != c.argCall || f.read != c.read {
			t.Errorf("%q: %+v; want last %q root %q argCall %v read %v", c.text, f, c.last, c.root, c.argCall, c.read)
		}
		if steps < len(c.text) || steps > 4*len(c.text)+3 {
			t.Errorf("%q: %d steps; want between the text's bytes and four times them", c.text, steps)
		}
	}
}

// A callee with no dot (x..x(a, a, ..)): the method is the whole callee,
// which the scan found from its end (LastIndexByte) and hashed into two
// maps (gradleSettingsArgCall, gradleSettingsReadCalls) for every
// argument: 600 KB took 19.9 s in 0.29.325 (and in 0.29.324), the 8 MiB
// cap past the manifest child's CPU limit; 0.29.316 0.08 s (fixer 17,
// WB/fix17/hx/dotless.*). Against the equal baseline of string arguments,
// which the scan does not read the callee for.
func TestWB7Q1ADotlessCalleeIsReadOncePerCall(t *testing.T) {
	const n = 300000
	shape := func(arg string) string {
		return wb7qNamed + strings.Repeat("x", n) + "(" + strings.Repeat(arg+",", n) + arg + ")\n"
	}
	elNames, _ := wb7qWork(t, shape("a"))
	elStrs, _ := wb7qWork(t, shape("'a'"))
	t.Logf("names %v, strings %v", elNames, elStrs)
	if elNames > 10*elStrs+500*time.Millisecond {
		t.Errorf("%v with plain-name arguments against %v with strings; the callee is read once per call", elNames, elStrs)
	}
}
