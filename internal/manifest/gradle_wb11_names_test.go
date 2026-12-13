// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// The whole-branch review of 0.29.315 to 0.29.328, round 11, A11-1 (L10
// of round 10's Kotlin comment nesting): in settings the reader does not
// trust, a project an undecided project(':x').buildFileName assignment
// named, and no decided one, read its default build file with versions,
// a file Gradle never reads. Once a decided name hidden in a nested Kotlin
// comment was (rightly) a comment, a/build.gradle.kts gave g:ab:1.0 where
// Gradle 9.9.3 declares a/x.gradle.kts g:ax:1.0 (WB/r11-A/or-m.txt m01,
// m02; or-n.txt n05, the same shape on one line, which 0.29.316 read so
// too). Its default file is withheld (value_not_read), never read with a
// version; what must still hold: a sibling the assignment does not name
// (u01: Gradle declares b/build.gradle.kts g:bb:1.0, WB/fix28/fx/out-u),
// and settings whose name is decided (m03: a/a.gradle.kts g:aa:1.0, the
// default file no project's). An undecided value that is in fact the
// default name (u03, Gradle: a/build.gradle.kts g:ab:1.0) is withheld too,
// a lost row, never a wrong one. A known name under a condition the
// reader does not decide keeps the default file read, as 0.29.316 and
// 0.29.328 read it (u04, the shape of prey-android-client's real
// settings: Gradle 9.9.3 declares app/build.gradle g:ab:1.0 with
// buildFlavor unset, WB/fix28/fx/out-u).
func TestWB11UndecidedNameWithholdsTheDefaultFile(t *testing.T) {
	kts := func(a string) string {
		return "plugins { java }\nrepositories { maven { url = uri(\"file:///fx/m2\") } }\ndependencies { implementation(\"g:" + a + ":1.0\") }\n"
	}
	groovy := func(a string) string {
		return "plugins { id 'java' }\nrepositories { maven { url 'file:///fx/m2' } }\ndependencies { implementation 'g:" + a + ":1.0' }\n"
	}
	tree := func(settings string) map[string]string {
		return map[string]string{
			"settings.gradle.kts": settings,
			"build.gradle.kts":    "\n",
			"a/a.gradle.kts":      kts("aa"),
			"a/z.gradle.kts":      kts("az"),
			"a/build.gradle.kts":  kts("ab"),
			"a/x.gradle.kts":      kts("ax"),
			"b/build.gradle.kts":  kts("bb"),
		}
	}
	const undecided = "val n = listOf(\"x.gradle.kts\").first()\nproject(\":a\").buildFileName = n\n"
	for _, c := range []struct {
		name, settings, rel, want string
	}{
		{"m01", "include(\"a\")\n" + undecided + "/* /* */ project(\":a\").buildFileName = \"z.gradle.kts\"\n*/\n", "a/build.gradle.kts", "g:ab/value_not_read"},
		{"m02", "include(\"a\")\n" + undecided + "/* /* */\nproject(\":a\").buildFileName = \"z.gradle.kts\"\n*/\n", "a/build.gradle.kts", "g:ab/value_not_read"},
		{"n05", "include(\"a\")\n" + undecided + "/* /* */ project(\":a\").buildFileName = \"z.gradle.kts\" */\n", "a/build.gradle.kts", "g:ab/value_not_read"},
		{"u01 a", "include(\"a\", \"b\")\n" + undecided, "a/build.gradle.kts", "g:ab/value_not_read"},
		{"u01 b", "include(\"a\", \"b\")\n" + undecided, "b/build.gradle.kts", "g:bb:1.0"},
		{"u03", "include(\"a\")\nval n = listOf(\"build.gradle.kts\").first()\nproject(\":a\").buildFileName = n\n", "a/build.gradle.kts", "g:ab/value_not_read"},
		{"m03", "include(\"a\")\nproject(\":a\").buildFileName = \"a.gradle.kts\"\n/* /* */\n", "a/a.gradle.kts", "g:aa:1.0"},
		{"m03 default", "include(\"a\")\nproject(\":a\").buildFileName = \"a.gradle.kts\"\n/* /* */\n", "a/build.gradle.kts", "g:ab/not_a_project"},
	} {
		got, failure := wb10Read(t, tree(c.settings), nil, c.rel)
		if failure != nil || got != c.want {
			t.Errorf("%s %s: %q (failure %v); want %q", c.name, c.rel, got, failure, c.want)
		}
	}
	// Groovy alike (u02: Gradle declares a/x.gradle g:ax:1.0).
	g := map[string]string{
		"settings.gradle": "include 'a'\ndef n = ['x.gradle'][0]\nproject(':a').buildFileName = n\n",
		"build.gradle":    "\n",
		"a/build.gradle":  groovy("ab"),
		"a/x.gradle":      groovy("ax"),
	}
	if got, failure := wb10Read(t, g, nil, "a/build.gradle"); failure != nil || got != "g:ab/value_not_read" {
		t.Errorf("u02 a/build.gradle: %q (failure %v); want g:ab/value_not_read", got, failure)
	}
	prey := map[string]string{
		"settings.gradle":           "def flavor = providers.gradleProperty('buildFlavor').getOrElse('default')\n\ninclude ':app'\n\nif (flavor == 'internal') {\n    project(':app').buildFileName = 'build.gradle.internal'\n} else if (flavor == 'dev') {\n    project(':app').buildFileName = 'build.gradle.dev'\n}\n",
		"build.gradle":              "\n",
		"app/build.gradle":          groovy("ab"),
		"app/build.gradle.internal": groovy("ax"),
	}
	if got, failure := wb10Read(t, prey, nil, "app/build.gradle"); failure != nil || got != "g:ab:1.0" {
		t.Errorf("u04 app/build.gradle: %q (failure %v); want g:ab:1.0", got, failure)
	}
}
