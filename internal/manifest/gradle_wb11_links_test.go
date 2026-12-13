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

// wb11Walk writes files and links (path -> target, relative to the tree)
// and walks inc for a nested script plugin (includedNestedScript): its
// answer and what the walk spent.
func wb11Walk(t *testing.T, files, links map[string]string) (found bool, walked int) {
	t.Helper()
	root := writeTree(t, files)
	for p, target := range links {
		at := filepath.Join(root, filepath.FromSlash(p))
		if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, at); err != nil {
			t.Fatal(err)
		}
	}
	tr := newGradleTree(root, nil)
	defer tr.Close()
	e := &gEval{t: tr, limit: gradleEvalWorkLimit}
	found = e.includedNestedScript(filepath.Join(root, "inc"))
	return found, tr.fs.walked
}

// The whole-branch review of 0.29.315 to 0.29.328, round 11, B11-1 (L10
// of round 10's B10-1): a directory link the walk followed was listed
// under the link's path, and os.Root resolved the link's target again,
// name by name, on every open below it, while each was priced by the
// link's own path (N links to a directory 400 deep with N subdirectories:
// 212 s at N = 100, WB/r11-C; 1,600 links to one 300 deep: 36 s,
// WB/r11-B). A directory link now ends the walk, "may hold one", as
// 0.29.328 held at any link, without listing what it leads to; a file
// link is still followed, its stat priced by every step os.Root takes in
// it (gradleWalkPricedBy), so a target deeper down costs the walk more.
func TestWB11DirectoryLinkMayHoldOne(t *testing.T) {
	inc := func(more map[string]string) map[string]string {
		m := map[string]string{"inc/build.gradle": "", "inc/api/build.gradle": ""}
		for k, v := range more {
			m[k] = v
		}
		return m
	}
	// A directory link holds, and what it leads to is not listed: the
	// walk spends less than one entry's price for each of the target's
	// 200 subdirectories.
	target := map[string]string{}
	for i := range 200 {
		target[fmt.Sprintf("shared/d%03d/keep", i)] = ""
	}
	found, walked := wb11Walk(t, inc(target), map[string]string{"inc/shared": "../shared"})
	if !found {
		t.Errorf("a directory link: holds none; want may hold one")
	}
	if walked >= 200*gradleStepTokens {
		t.Errorf("a directory link: the walk spent %d, at least the price of listing its target's 200 entries (%d): it was listed", walked, 200*gradleStepTokens)
	}
	// What must still hold: the twin with no link holds none (the walk
	// lists inc whole), a file link is followed and holds none unless its
	// path is a script plugin's, a hidden link is passed over, and a link
	// that cannot be followed holds.
	for _, c := range []struct {
		name  string
		files map[string]string
		links map[string]string
		want  bool
	}{
		{"no link", inc(target), nil, false},
		{"a file link", inc(map[string]string{"gradle.properties": "x=1\n"}), map[string]string{"inc/gradle.properties": "../gradle.properties"}, false},
		{"a file link to a deep file", inc(map[string]string{strings.Repeat("d/", 40) + "f": ""}), map[string]string{"inc/f": "../" + strings.Repeat("d/", 40) + "f"}, false},
		{"a script plugin file link", inc(map[string]string{"x.gradle": "\n"}), map[string]string{"inc/conv/src/main/groovy/x.gradle": "../../../../../x.gradle"}, true},
		{"a hidden directory link", inc(target), map[string]string{"inc/.shared": "../shared"}, false},
		{"a dangling link", inc(nil), map[string]string{"inc/gone": "../nowhere"}, true},
		{"a link loop", inc(nil), map[string]string{"inc/up": "up"}, true},
	} {
		if got, _ := wb11Walk(t, c.files, c.links); got != c.want {
			t.Errorf("%s: may hold one %v; want %v", c.name, got, c.want)
		}
	}
	// A file link's stat is priced by its target: one 200 deep costs the
	// walk at least os.Root's 180 more steps than one 20 deep.
	spend := func(n int) int {
		deep := strings.Repeat("d/", n) + "f"
		found, walked := wb11Walk(t, inc(map[string]string{deep: ""}), map[string]string{"inc/f": "../" + deep})
		if found {
			t.Errorf("a file link %d deep: may hold one; want none", n)
		}
		return walked
	}
	if shallow, deep := spend(20), spend(200); deep-shallow < gradleSteps(20, 200) {
		t.Errorf("a file link 200 deep cost the walk %d, one 20 deep %d: less than os.Root's 180 more steps (%d)", deep, shallow, gradleSteps(20, 200))
	}
}
