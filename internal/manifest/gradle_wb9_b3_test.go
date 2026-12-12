// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wb9Walked reads a's build file of the tree at root and says a's plugin
// rows, the failure and what the walks spent of the reading's budget.
func wb9Walked(t *testing.T, root string) (a string, failed bool, walked int) {
	t.Helper()
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, "a", "build.gradle"), Options{})
	var out []string
	for _, x := range d.Deps {
		if !strings.HasSuffix(x.Name, ".gradle.plugin") {
			continue
		}
		if x.Version != "" {
			out = append(out, x.Name+":"+x.Version)
		} else {
			out = append(out, x.Name+"/"+x.VersionReason)
		}
	}
	return strings.Join(out, " "), d.Failure != nil, w.gradle.fs.walked
}

// C9-1's walk has its own budget (gradleWalkLimit): past it the walk stops
// and answers "may hold one", so a's versionless x is withheld (never
// pluginManagement's 2.0, which Gradle 9.9.3 declares only when no
// included build gives the plugin, WB/r8-B/out/oracle-p.txt p10 and p12),
// and the build is read; the walk spends no more than its budget and the
// one charge that crossed it (a directory's steps or a chunk's entries).
// The real 900-deep chain of the review (WB/r9-C/out/chain900.327.pout:
// refused after 17 s) under the real budget too.
func TestWB9IncludedBuildWalkHasItsOwnBudget(t *testing.T) {
	withheld := wb4oX + "/value_not_read"
	slack := func(depth int) int { return gradleSteps(0, depth) + gradleWalkChunk*gradleStepTokens }
	func() {
		was := gradleWalkLimit
		defer func() { gradleWalkLimit = was }()
		gradleWalkLimit = 50_000
		for _, c := range []struct {
			kind     string
			n, depth int
		}{
			{"chain", 120, 122},
			{"deepfan", 2000, 33},
			{"java", 60, 10},
		} {
			root := writeTree(t, wb9IncTree(nil))
			wb9Shape(t, root, c.kind, c.n)
			a, failed, walked := wb9Walked(t, root)
			if failed || a != withheld {
				t.Errorf("%s, budget %d: a %q failed %v; want %q", c.kind, gradleWalkLimit, a, failed, withheld)
			}
			if walked > gradleWalkLimit+slack(c.depth) {
				t.Errorf("%s: the walk spent %d past a budget of %d", c.kind, walked, gradleWalkLimit)
			}
		}
	}()
	root := writeTree(t, wb9IncTree(nil))
	wb9Shape(t, root, "chain", 900)
	a, failed, walked := wb9Walked(t, root)
	if failed || a != withheld {
		t.Errorf("chain 900, the real budget: a %q failed %v; want %q", a, failed, withheld)
	}
	if walked > gradleWalkLimit+slack(902) {
		t.Errorf("chain 900: the walk spent %d past a budget of %d", walked, gradleWalkLimit)
	}
}

// The walk's price (C9-1: every file was charged os.Root's steps from the
// included directory, about nine times what it costs): a directory its
// steps from the included build's depth, every entry listed
// gradleStepTokens, a file nothing more. The 60 x 100 .java shape costs
// its entries and its 126 directories' steps, under a fifth of what the
// files' steps alone would; a directory of more entries than one read
// takes (gradleWalkChunk) is read to its end, every entry charged.
func TestWB9IncludedBuildWalkPrice(t *testing.T) {
	root := writeTree(t, wb9IncTree(nil))
	wb9Shape(t, root, "java", 60)
	a, failed, walked := wb9Walked(t, root)
	if failed || a != wb4oX+":2.0" {
		t.Fatalf("java 60: a %q failed %v; want the walk finished, %q", a, failed, wb4oX+":2.0")
	}
	// inc holds settings.gradle, build.gradle and src: 6,002 files, and
	// 126 directories with inc, the deepest eight levels below the clone.
	files, dirs := 6000+2, 1+5+60*2
	price := (files+dirs)*gradleStepTokens + (dirs+1)*gradleSteps(0, 11)
	if walked > price {
		t.Errorf("java 60: the walk spent %d, more than its entries and directories cost (%d)", walked, price)
	}
	if perFile := files * gradleSteps(1, 10); walked*5 > perFile {
		t.Errorf("java 60: the walk spent %d, near the files' steps (%d)", walked, perFile)
	}
	if walked < files*gradleStepTokens {
		t.Errorf("java 60: the walk spent %d, under its entries' price (%d)", walked, files*gradleStepTokens)
	}
	// One directory of 2,000 entries plus a script plugin two levels down
	// in it: found (withheld), and every entry charged.
	many := wb9IncTree(map[string]string{"settings.gradle": "rootProject.name = 'inc'\ninclude 'plugins:conv'\n",
		"plugins/conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n", "plugins/conv/src/main/groovy/zz.gradle": "plugins { id 'base' }\n"})
	mroot := writeTree(t, many)
	big := filepath.Join(mroot, "inc", "big")
	if err := os.MkdirAll(big, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 2000 {
		if err := os.WriteFile(filepath.Join(big, fmt.Sprintf("f%04d", i)), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	a, failed, _ = wb9Walked(t, mroot)
	if failed || a != wb4oX+"/value_not_read" {
		t.Errorf("a script beside 2,000 entries: a %q failed %v; want withheld", a, failed)
	}
	// Without the script, the whole of big is read: every entry charged.
	delete(many, "inc/plugins/conv/src/main/groovy/zz.gradle")
	nroot := writeTree(t, many)
	nbig := filepath.Join(nroot, "inc", "big")
	if err := os.MkdirAll(nbig, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 2000 {
		if err := os.WriteFile(filepath.Join(nbig, fmt.Sprintf("f%04d", i)), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	a, failed, walked = wb9Walked(t, nroot)
	if failed || a != wb4oX+":2.0" {
		t.Errorf("2,000 entries, no script: a %q failed %v; want %q", a, failed, wb4oX+":2.0")
	}
	if walked < 2000*gradleStepTokens {
		t.Errorf("2,000 entries: the walk spent %d, under their price %d: the listing was not read to its end", walked, 2000*gradleStepTokens)
	}
}

// One walk per directory in a reading (fs.nested): a second ask of the
// same included build spends nothing and answers the same, for "holds
// none" and for "may hold one".
func TestWB9IncludedBuildWalkOncePerDirectory(t *testing.T) {
	for _, c := range []struct {
		name  string
		more  map[string]string
		found bool
	}{
		{"none", map[string]string{"api/build.gradle": "\n"}, false},
		{"nested", map[string]string{"plugins/conv/src/main/groovy/com.example.x.gradle": "\n"}, true},
	} {
		root := writeTree(t, wb9IncTree(c.more))
		tr := newGradleTree(root, nil)
		e := &gEval{t: tr, limit: gradleEvalWorkLimit}
		dir := filepath.Join(root, "inc")
		first := e.includedNestedScript(dir)
		spent := tr.fs.walked
		second := e.includedNestedScript(dir)
		tr.Close()
		if first != c.found || second != c.found {
			t.Errorf("%s: %v then %v; want %v", c.name, first, second, c.found)
		}
		if spent == 0 || tr.fs.walked != spent {
			t.Errorf("%s: the first walk spent %d, the second %d", c.name, spent, tr.fs.walked-spent)
		}
	}
}
