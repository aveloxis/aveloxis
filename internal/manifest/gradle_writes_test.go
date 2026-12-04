// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Review 47, O1 and O2: every form of a write the evaluator does not model
// leaves the name it can reach unknown, whatever the shape of the statement
// that holds it; the sure forms are read. Each row is a build whose v is
// "1.0" before the statement: the answer is Gradle's (recorded by review 47
// with Gradle 9.9.1) or no version, never "1.0" when Gradle's is another.
func TestEveryFormOfAWriteIsReadOrLeavesTheNameUnknown(t *testing.T) {
	const unknown = "?"
	for _, c := range []struct {
		name, kts, stmt, want string
	}{
		{"compound +=", "", "v += '.1'", unknown},
		{"compound -=", "", "v -= '.0'", unknown},
		{"compound *=", "", "v *= 2", unknown},
		{"compound <<=", "", "v <<= 1", unknown},
		{"explicit ext compound", "", "ext.v += '.1'", unknown},
		{"project.ext compound", "", "project.ext.v += '.1'", unknown},
		{"increment", "", "v++", unknown},
		{"braceless if", "", "if (System.getenv('X')) v = '2.0'", unknown},
		{"braceless if, a literal condition", "", "if (true) v = '2.0'", unknown},
		{"braceless if on its own line", "", "if (System.getenv('X'))\n    v = '2.0'", unknown},
		{"braceless else", "", "if (System.getenv('X')) println 'x'\nelse v = '2.0'", unknown},
		{"else if", "", "if (System.getenv('X')) println 'x'\nelse if (true) v = '2.0'", unknown},
		{"while", "", "def i = 0\nwhile (i++ < 1) v = '2.0'", unknown},
		{"for", "", "for (x in [1]) v = '2.0'", unknown},
		{"switch", "", "switch ('a') { case 'a': v = '2.0'; break }", unknown},
		{"this.v", "", "this.v = '2.0'", unknown},
		{"safe navigation", "", "project?.v = '2.0'", unknown},
		{"multiple assignment", "", "(v, w) = ['2.0', '3.0']", unknown},
		{"chained", "", "ext.w = '0'\nw = v = '2.0'", unknown},
		{"in a ternary", "", "true ? (v = '2.0') : null", unknown},
		{"as an argument", "", "println(v = '2.0')", unknown},
		{"in a list literal", "", "def l = [v = '2.0']", unknown},
		{"binding.setVariable", "", "binding.setVariable('v', '2.0')", unknown},
		{"project(':').v", "", "project(':').v = '2.0'", unknown},
		{"a map's subscript", "map", "versions['m'] = '2.0'", unknown},
		{"a map's put", "map", "versions.put('m', '2.0')", unknown},
		{"a map's leftShift", "map", "versions << [m: '2.0']", unknown},
		{"a map's putAll", "map", "versions.putAll(m: '2.0')", unknown},
		{"an alias of the map", "map", "def vv = versions\nvv.m = '2.0'", unknown},
		{"a map's with", "map", "versions.with { m = '2.0' }", unknown},
		// Review 48, U: a receiver word is trusted only in the forms the
		// evaluator reads.
		{"def (v, w) shadows", "", "def (v, w) = ['2.0', '3.0']", unknown},
		{"extensions.extraProperties.v", "", "project.extensions.extraProperties.v = '2.0'", unknown},
		{"a computed key", "", "ext[\"${'v'}\"] = '2.0'", unknown},
		{"ext.with { it['v'] }", "", "ext.with { it['v'] = '2.0' }", unknown},
		{"ext.with { it.set }", "", "ext.with { it.set('v', '2.0') }", unknown},
		{"project['v']", "", "project['v'] = '2.0'", "2.0"},
		{"getProperties().put: a copy", "", "project.getProperties().put('v', '2.0')", "1.0"},
		// Review 49: replace and replaceAll change a map; a string's make a
		// new string; it.ext.v in a block run on the project is read.
		{"a map's replace", "map", "versions.replace('m', '2.0')", unknown},
		{"a map's replaceAll", "map", "versions.replaceAll { k, v -> '2.0' }", unknown},
		{"def old = a map's replace", "map", "def old = versions.replace('m', '2.0')", unknown},
		{"a map's replace(k, old, new)", "map", "versions.replace('m', '1.0', '2.0')", unknown},
		{"version.replace: a new string", "", "def w = version.replace('-SNAPSHOT', '')", "1.0"},
		{"it.ext.v in allprojects", "", "allprojects { it.ext.v = '2.0' }", "2.0"},
		// Read: the sure forms, and the copies that set nothing (I3).
		{"plain", "", "v = '2.0'", "2.0"},
		{"explicit", "", "ext.v = '2.0'", "2.0"},
		{"ext subscript", "", "ext['v'] = '2.0'", "2.0"},
		{"a map's entry, dotted", "map", "versions.m = '2.0'", "2.0"},
		{"ext.properties.v: a copy", "", "ext.properties.v = '2.0'", "1.0"},
		{"ext.properties['v']: a copy", "", "ext.properties['v'] = '2.0'", "1.0"},
		{"project.properties.v: a copy", "", "project.properties.v = '2.0'", "1.0"},
		{"properties.v: a copy", "", "properties.v = '2.0'", "1.0"},
		// Kotlin.
		{"kotlin +=", "kts", "v += \".1\"", unknown},
		{"kotlin when", "kts", "when { true -> v = \"2.0\" }", unknown},
		{"kotlin braceless if", "kts", "if (true) v = \"2.0\"", unknown},
		{"kotlin if-else", "kts", "if (System.getenv(\"X\") != null) v = \"3.0\" else v = \"2.0\"", unknown},
		{"kotlin reassigned", "kts", "v = \"2.0\"", "2.0"},
		{"kotlin extra.also { it[..] }", "kts", "extra[\"v\"] = \"1.0\"\nextra.also { it[\"v\"] = \"2.0\" }\nv = extra[\"v\"] as String", unknown},
		{"kotlin extra.let { it.set }", "kts", "extra[\"v\"] = \"1.0\"\nextra.let { it.set(\"v\", \"2.0\") }\nv = extra[\"v\"] as String", unknown},
	} {
		root := t.TempDir()
		var files map[string]string
		ref := "$v"
		if c.kts == "kts" {
			files = map[string]string{"settings.gradle.kts": "rootProject.name = \"rw\"\n",
				"build.gradle.kts": "plugins { java }\nvar v = \"1.0\"\n" + c.stmt + "\ndependencies {\n    implementation(\"g:m:" + ref + "\")\n}\n"}
		} else {
			first := "ext.v = '1.0'\n"
			if c.kts == "map" {
				first, ref = "ext.versions = [m: '1.0']\n", "${versions.m}"
			}
			files = map[string]string{"settings.gradle": "rootProject.name = 'rw'\n",
				"build.gradle": "apply plugin: 'java'\n" + first + c.stmt + "\ndependencies {\n    implementation \"g:m:" + ref + "\"\n}\n"}
		}
		manifest := ""
		for rel, body := range files {
			if err := os.WriteFile(filepath.Join(root, rel), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(rel, "build.") {
				manifest = rel
			}
		}
		d := NewWalk(root, nil).Read(filepath.Join(root, manifest), Options{})
		got := "(none)"
		if len(d.Deps) == 1 {
			got = d.Deps[0].Version
			if got == "" {
				got = unknown
			}
		}
		if got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The scan is linear (review 48, B1 and B2; review 49): the steps it
// takes are counted, not only timed, over the shapes that were quadratic.
func TestTheWriteScanIsLinear(t *testing.T) {
	for _, c := range []struct {
		name   string
		src    func(n int) string
		kotlin bool
	}{
		{"a put chain", func(n int) string { return "m" + strings.Repeat(".put('a', 1)", n) + "\n" }, false},
		{"an alias written through", func(n int) string {
			return "def x = " + strings.Repeat("a.", n) + "a\n" + strings.Repeat("x.y = 1\n", n)
		}, false},
		{"delegated vars on one line", func(n int) string { return strings.Repeat("var a ", n) + "\n" }, true},
		{"typed vars on one line", func(n int) string { return strings.Repeat("var a: T ", n) + "\n" }, true},
	} {
		_, _, small := gradleUnmodelledWrites(c.src(2_000), c.kotlin)
		_, _, large := gradleUnmodelledWrites(c.src(8_000), c.kotlin)
		if large > 6*small {
			t.Errorf("%s: %d steps at 2,000, %d at 8,000; four times the input is more than six times the work", c.name, small, large)
		}
	}
}

// The scan's own reading of a few shapes that are not writes.
func TestTheWriteScanReadsWhatIsNoWrite(t *testing.T) {
	for _, c := range []struct {
		src    string
		kotlin bool
	}{
		{"if (a == b && c != d && e <= f && g >= h) { println 'x' }\n", false},
		{"implementation(group = \"g\", name = \"m\", version = \"1.0\")\n", true},
		{"val m: Map<String, String> = mapOf()\n", true},
		{"val x: String = \"1\"\n", true},
		{"ext { v = '1.0'\n w = '2.0' }\nallprojects { p -> p.ext.x = '1' }\n", false},
		{"def e = ext\ne.v = '2.0'\n", false},
		{"ext.set('v', '2.0')\nproject.ext.set('w', '1')\nsetProperty('u', '1')\nsetVersion('1')\nproject.setGroup('g')\n", false},
		{"ext.properties.put('v', '2.0')\n", false},
		// Review 48, M1: Kotlin named arguments one a line; M2: no chain is
		// named through a call result, and replace is no mutator.
		{"implementation(\n    group = \"g\",\n    name = \"m\",\n    version = \"1.0\"\n)\n", true},
		{"exclude(\n    group = \"g\",\n    module = \"m\"\n)\n", true},
		{"def b = version.replace('-SNAPSHOT', '')\nversion.toString().let { println(it) }\n", false},
		{"def c = project.version.replace('a', 'b')\ndef d = 'x'.replace('x', 'y')\ndef e = foo.toString().replaceAll('a', 'b')\n", false},
		{"val a: String = \"1\"\nvar b: Map<String, List<String>> = mapOf()\nvar c = 1\n", true},
	} {
		if got, all, _ := gradleUnmodelledWrites(c.src, c.kotlin); len(got) != 0 || all {
			t.Errorf("%q: names %v; want none", c.src, got)
		}
	}
}

// Review 50, F7: a unit that begins a statement the walk enters at every
// line ("group: //," in a Kotlin script: the statement runs on to the end
// of the file) is read in linear work: the evaluator's charged work for
// four times the file is at most six times its work for the file.
func TestARepeatedGroupLabelIsReadInLinearWork(t *testing.T) {
	work := func(n int) int {
		root := t.TempDir()
		for rel, body := range map[string]string{"settings.gradle.kts": "\n", "build.gradle.kts": strings.Repeat("group: //, \n ", n)} {
			if err := os.WriteFile(filepath.Join(root, rel), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		w := NewWalk(root, nil)
		w.Read(filepath.Join(root, "build.gradle.kts"), Options{})
		e := w.gradle.evals[root]
		if e == nil {
			t.Fatal("no evaluation of the build")
		}
		return e.work
	}
	small, large := work(2_000), work(8_000)
	if large > 6*small {
		t.Errorf("work %d for 2,000 units, %d for 8,000: four times the input is more than six times the work", small, large)
	}
}
