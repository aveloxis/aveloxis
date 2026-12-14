// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// wb10Read writes files, adds links (path -> target, both relative to the
// tree), and reads rel: every row of it, sorted, as name:version or
// name/reason, and its failure.
func wb10Read(t *testing.T, files, links map[string]string, rel string) (string, error) {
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
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	var out []string
	for _, x := range d.Deps {
		if x.Version != "" {
			out = append(out, x.Name+":"+x.Version)
		} else {
			out = append(out, x.Name+"/"+x.VersionReason)
		}
	}
	sort.Strings(out)
	if d.Failure == nil {
		return strings.Join(out, " "), nil
	}
	return strings.Join(out, " "), d.Failure
}

// wb10Markers is wb10Read's plugin rows alone ("FAILED: ..." on a failure).
func wb10Markers(t *testing.T, files, links map[string]string, rel string) string {
	t.Helper()
	rows, failure := wb10Read(t, files, links, rel)
	if failure != nil {
		return "FAILED: " + failure.Error()
	}
	var out []string
	for _, r := range strings.Fields(rows) {
		if strings.Contains(r, ".gradle.plugin") {
			out = append(out, r)
		}
	}
	return strings.Join(out, " ")
}

// The whole-branch review of 0.29.315 to 0.29.328, round 10, C10-1: a
// plugins {} line that begins inside the brackets of the statement before
// it (a "{}" inside them begins the line again) was read as an entry of
// its own, and its statement ran to its far partner: N such lines were N
// squared work, and from 80 KB the whole build was refused, every row
// lost, where 0.29.316 read 8 MiB in 0.72 s (the scaling families
// r10-farhead, r10-farclosed, r10-faralias, r10-farmixed pin the cost).
// Such a line is part of the statement it begins inside. Gradle refuses
// each of these scripts (no plugins {} entry nests another); what must
// hold is the file's other rows, as 0.29.316 read them (g:r:1.0, the
// readers over WB/fix23/fx/c10.json c01-c04), and a's x never takes
// pluginManagement's 2.0 (the root's statement is marked, as 0.29.327 and
// 0.29.328 marked it).
func TestWB10EntryBegunInsideAnEarlierStatementIsPartOfIt(t *testing.T) {
	pm := "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.x\") version \"2.0\"; id(\"com.example.y\") version \"1.0\" } }\ninclude(\"a\")\n"
	tree := func(body string) map[string]string {
		return map[string]string{"settings.gradle.kts": pm, "a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n",
			"build.gradle.kts": "plugins {\n" + body + "\n}\ndependencies { implementation(\"g:r:1.0\") }\n"}
	}
	far := func(head, inner, last, tail string) string {
		return "    " + head + "(" + strings.Repeat("{} "+inner+"(\n", 3) + last + strings.Repeat(")", 4) + tail
	}
	xw := wb4oX + "/value_not_read"
	for _, c := range []struct{ name, body string }{
		{"c01 farhead", far("id", "id", "\"com.example.y\"", " (")},
		{"c02 farclosed", far("id", "id", "\"com.example.y\"", "")},
		{"c03 faralias", far("alias", "alias", "x", " (")},
		{"c04 farmixed", far("foo", "id", "\"com.example.y\"", "")},
	} {
		files := tree(c.body)
		if got, err := wb10Read(t, files, nil, "build.gradle.kts"); err != nil || !strings.Contains(" "+got+" ", " g:r:1.0 ") {
			t.Errorf("%s root: %q %v; want g:r:1.0 read", c.name, got, err)
		}
		if got := wb10Markers(t, files, nil, "a/build.gradle.kts"); got != xw {
			t.Errorf("%s a: %q; want %q (never pluginManagement's 2.0)", c.name, got, xw)
		}
	}
	// What must still work: an entry after a closed block on its line, or
	// on the line after a lambda, is an entry (c05, c06: the root's y 1.0,
	// as 0.29.328 read it), and an entry beside a nested one keeps its row
	// (c07: y 1.0, as 0.29.328 read it).
	for _, c := range []struct{ name, body, want string }{
		{"c05 after a block on its line", "    if (true) { } ; id(\"com.example.y\") version \"1.0\"", wb4oY + ":1.0"},
		{"c06 the line after a lambda", "    listOf(\"a\").forEach { }\n    id(\"com.example.y\") version \"1.0\"", wb4oY + ":1.0"},
		{"c07 beside a nested entry", "    id(\"com.example.y\") version \"1.0\"\n" + far("id", "id", "\"com.example.z\"", ""), wb4oY + ":1.0"},
	} {
		if got := wb10Markers(t, tree(c.body), nil, "build.gradle.kts"); !strings.Contains(" "+got+" ", " "+c.want+" ") {
			t.Errorf("%s: %q; want %q among them", c.name, got, c.want)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.328, round 10, B10-2 (L10
// of round 9's B9-1): an unclosed plugins {} entry whose head is read kept
// its withheld row and did not mark the project, and the rest of its
// statement, which an unclosed entry does not read (pluginLambdaAsks), can
// ask for a plugin: a's versionless x took pluginManagement's 2.0, where
// Gradle 9.9.3 declares the root's x 1.0 and y 1.0 and nothing in a
// (WB/r10-B/out/oracle-b10.txt u20, u21; u23: the root's x 2.0 and y 1.0,
// nothing in a). The project is marked (0.29.327's answer) and the head's
// row kept, withheld (B9-1's): a's x is withheld, never 2.0.
func TestWB10UnclosedEntryMarksItsProject(t *testing.T) {
	xw, yw := wb4oX+"/value_not_read", wb4oY+"/value_not_read"
	u20 := wb9uTree(`    id("com.example.y") version "1.0" /* a /* b */ ( */ .also { id("com.example.x") version "1.0" }`)
	u21 := wb9uTree("    id(\"com.example.y\") version \"1.0\" /* a /* b */ ( */\n        .also { id(\"com.example.x\") version \"1.0\" }")
	u23 := wb9uTree(`    id("com.example.y") version "1.0" /* a /* b */ ( */ apply (id("com.example.x") != null)`)
	u20o := wb9uTree(`    id("com.example.y") version "1.0" ( .also { id("com.example.x") version "1.0" }`)
	u21o := wb9uTree("    id(\"com.example.y\") version \"1.0\" (\n        .also { id(\"com.example.x\") version \"1.0\" }")
	u23o := wb9uTree(`    id("com.example.y") version "1.0" ( apply (id("com.example.x") != null)`)
	wb4oCheck(t, []wb4oCase{
		{"u20 a", u20, "a/build.gradle.kts", xw},
		{"u20 root", u20, "build.gradle.kts", yw},
		{"u21 a", u21, "a/build.gradle.kts", xw},
		{"u21 root", u21, "build.gradle.kts", yw},
		{"u23 a", u23, "a/build.gradle.kts", xw},
		// Since round 10's u24 fix the nested comment is a comment: the
		// root's y 1.0, as Gradle 9.9.3 declares it (oracle-b10.txt u23).
		{"u23 root", u23, "build.gradle.kts", wb4oY + ":1.0"},
		// The unclosed arm, pinned with an open "(" (Gradle refuses these):
		// a's x withheld, never 2.0; the head's row withheld.
		{"u20o a", u20o, "a/build.gradle.kts", xw},
		{"u20o root", u20o, "build.gradle.kts", yw},
		{"u21o a", u21o, "a/build.gradle.kts", xw},
		{"u21o root", u21o, "build.gradle.kts", yw},
		{"u23o a", u23o, "a/build.gradle.kts", xw},
		{"u23o root", u23o, "build.gradle.kts", yw},
		// What must still work: the closed twin (u20t, Gradle the same as
		// u20) is read as before, and a closed entry gives its row.
		{"u20t a", wb9uTree(`    id("com.example.y") version "1.0" /* a b */ .also { id("com.example.x") version "1.0" }`), "a/build.gradle.kts", xw},
		{"u00 root", wb9uTree(`    id("com.example.y") version "1.0"`), "build.gradle.kts", wb4oY + ":1.0"},
		{"u00 a", wb9uTree(`    id("com.example.y") version "1.0"`), "a/build.gradle.kts", wb4oX + ":2.0"},
	})
}

// wb10LinkTree is round 10's l fixture (WB/r10-B/fx/b10.json): the
// included build build-logic in pluginManagement, which gives x 2.0 and
// y 1.0; the root asks for y and a for x, neither with a version.
func wb10LinkTree() map[string]string {
	return map[string]string{
		"settings.gradle":   "pluginManagement { includeBuild('build-logic')\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '2.0'; id 'com.example.y' version '1.0' } }\ninclude 'a'\n",
		"build.gradle":      "plugins { id 'com.example.y' }\n",
		"a/build.gradle":    "plugins { id 'com.example.x' }\n",
		"gradle.properties": "org.gradle.jvmargs=-Xmx1g\n",
		"docs/index.md":     "x\n",
		"gradle/wrapper/gradle-wrapper.properties": "distributionUrl=x\n",
		"build-logic/settings.gradle":              "rootProject.name = 'build-logic'\n",
		"build-logic/build.gradle":                 "\n",
	}
}

// The whole-branch review of 0.29.315 to 0.29.328, round 10, B10-1 (L10
// of round 9's B9-3): every link in an included build's tree was taken to
// hold a nested script plugin, so a build whose included build links its
// gradle.properties, its wrapper directory or its docs (or, square_invert's
// examples, an including build whose included build is '..' with the
// wrapper linked) withheld every versionless entry pluginManagement
// versions, where Gradle 9.9.3 declares a's x 2.0 and the root's y 1.0
// (WB/r10-B/out/oracle-b10.txt l02-l04, l01t the twin of l01 with real
// files). A file link is followed and judged by its own path: it holds no
// script plugin. A directory link holds one again (round 11, B11-1: every
// open below a followed directory link had os.Root resolve its target
// again, unpriced, 212 s for one crafted build): l01, l03 and l04 are
// withheld, as 0.29.328 withheld them, a lost version, never a wrong one.
func TestWB10IncludedBuildFollowsALink(t *testing.T) {
	x2, y1 := wb4oX+":2.0", wb4oY+":1.0"
	l01 := map[string]string{
		"settings.gradle": "rootProject.name = 'lib'\ninclude 'p'\n",
		"build.gradle":    "\n",
		"p/build.gradle":  "\n",
		"gradlew":         "#!/bin/sh\necho\n",
		"gradle/wrapper/gradle-wrapper.properties": "distributionUrl=x\n",
		"examples/settings.gradle":                 "pluginManagement { repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '2.0' } }\nincludeBuild('..')\ninclude 'a'\n",
		"examples/build.gradle":                    "plugins { id 'com.example.y' version '1.0' }\n",
		"examples/a/build.gradle":                  "plugins { id 'com.example.x' }\n",
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		links map[string]string
		dir   string
	}{
		{"l02 a file link", wb10LinkTree(), map[string]string{"build-logic/gradle.properties": "../gradle.properties"}, ""},
		{"l01f (l01 with only its gradlew, a file, linked)", l01, map[string]string{"examples/gradlew": "../gradlew"}, "examples/"},
	} {
		if got := wb10Markers(t, c.files, c.links, c.dir+"a/build.gradle"); got != x2 {
			t.Errorf("%s a: %q; want %q", c.name, got, x2)
		}
		if got := wb10Markers(t, c.files, c.links, c.dir+"build.gradle"); got != y1 {
			t.Errorf("%s root: %q; want %q", c.name, got, y1)
		}
	}
	// Directory links, held (B11-1): a's x withheld (l01: the root's y
	// keeps the version its own entry writes; l03, l04: withheld too).
	for _, c := range []struct {
		name  string
		files map[string]string
		links map[string]string
		dir   string
		root  string
	}{
		{"l01 (square_invert: examples include '..', its wrapper linked)", l01, map[string]string{"examples/gradle": "../gradle", "examples/gradlew": "../gradlew"}, "examples/", y1},
		{"l03 a directory link out of the included build", wb10LinkTree(), map[string]string{"build-logic/gradle": "../gradle"}, "", wb4oY + "/value_not_read"},
		{"l04 a directory link, two levels of files", wb10LinkTree(), map[string]string{"build-logic/docs": "../docs"}, "", wb4oY + "/value_not_read"},
	} {
		if got := wb10Markers(t, c.files, c.links, c.dir+"a/build.gradle"); got != wb4oX+"/value_not_read" {
			t.Errorf("%s a: %q; want %q", c.name, got, wb4oX+"/value_not_read")
		}
		if got := wb10Markers(t, c.files, c.links, c.dir+"build.gradle"); got != c.root {
			t.Errorf("%s root: %q; want %q", c.name, got, c.root)
		}
	}
	// What must still be held (a's x withheld, never 2.0, where Gradle
	// declares no row in a, B9-3's n01-n03, or where the reader cannot
	// see: the twin with real files gives 2.0, l0t): a nested script
	// reached through a link to a directory, at its project's depth (k01:
	// plugins -> ../shared/plugins, plugins/conv/src/main/groovy) or at
	// any depth below the link, which the one-level search does not follow
	// (k02: conv -> ../shared/conv); a file link that is a script plugin
	// (k03); a link that cannot be followed: out of the clone (k04),
	// dangling (k05); a link below a followed link (k06: a loop, up -> ..).
	withheld := wb4oX + "/value_not_read"
	script := "plugins { id 'base' }\n"
	shared := func(more map[string]string) map[string]string {
		m := wb10LinkTree()
		for k, v := range more {
			m[k] = v
		}
		return m
	}
	outside := t.TempDir()
	for _, c := range []struct {
		name  string
		files map[string]string
		links map[string]string
	}{
		{"k01 nested through a directory link", shared(map[string]string{"shared/plugins/conv/src/main/groovy/com.example.x.gradle": script}), map[string]string{"build-logic/plugins": "../shared/plugins"}},
		{"k02 one level through a directory link", shared(map[string]string{"shared/conv/src/main/groovy/com.example.x.gradle": script}), map[string]string{"build-logic/conv": "../shared/conv"}},
		{"k03 a script file link", shared(map[string]string{"shared/x.gradle": script}), map[string]string{"build-logic/conv/src/main/groovy/com.example.x.gradle": "../../../../../shared/x.gradle"}},
		{"k04 a link out of the clone", wb10LinkTree(), map[string]string{"build-logic/ext": outside}},
		{"k05 a dangling link", wb10LinkTree(), map[string]string{"build-logic/gone": "../nowhere"}},
		{"k06 a link below a followed link", shared(map[string]string{"shared/conv/keep": ""}), map[string]string{"build-logic/conv": "../shared/conv", "shared/conv/up": ".."}},
	} {
		if got := wb10Markers(t, c.files, c.links, "a/build.gradle"); got != withheld {
			t.Errorf("%s a: %q; want %q", c.name, got, withheld)
		}
	}
	// A hidden link is passed over, as a hidden directory is (k07: a
	// dangling .cache link; the twin's answer, 2.0).
	if got := wb10Markers(t, wb10LinkTree(), map[string]string{"build-logic/.cache": "../nowhere"}, "a/build.gradle"); got != x2 {
		t.Errorf("k07 a hidden dangling link: %q; want %q", got, x2)
	}
}

// A loop of links ends the walk at its first directory link (B11-1: a
// directory link is not listed, "may hold one"): the walk spends what the
// same tree without the loop's link costs, never the reading's whole walk
// budget (gradleWalkLimit), which a walk that followed it again would
// reach.
func TestWB10LinkLoopEndsBelowTheFollowedLink(t *testing.T) {
	spend := func(loop bool) (bool, int) {
		files := wb9IncTree(map[string]string{"api/build.gradle": "\n"})
		for i := range 50 {
			files[fmt.Sprintf("shared/conv/d%02d/keep", i)] = ""
		}
		root := writeTree(t, files)
		if err := os.Symlink("../shared/conv", filepath.Join(root, "inc", "conv")); err != nil {
			t.Fatal(err)
		}
		if loop {
			if err := os.Symlink("..", filepath.Join(root, "shared", "conv", "up")); err != nil {
				t.Fatal(err)
			}
		}
		tr := newGradleTree(root, nil)
		defer tr.Close()
		e := &gEval{t: tr, limit: gradleEvalWorkLimit}
		found := e.includedNestedScript(filepath.Join(root, "inc"))
		return found, tr.fs.walked
	}
	twinFound, twin := spend(false)
	loopFound, loop := spend(true)
	if !twinFound || !loopFound {
		t.Errorf("the twin may hold one %v, the loop %v; want both (a directory link)", twinFound, loopFound)
	}
	if twin == 0 || loop != twin {
		t.Errorf("the loop spent %d, the twin %d: the walk listed below the directory link", loop, twin)
	}
}
