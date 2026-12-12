// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// wb2Build is one fixture build of the whole-branch review of 0.29.315 to
// 0.29.320, round 2, with the files merged over a base.
func wb2Build(base map[string]string, more map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range more {
		out[k] = v
	}
	return out
}

// The whole-branch review of 0.29.315 to 0.29.320, round 2, G-1 and G-3: a
// plugins {} entry naming a precompiled script plugin the reader knows.
//
// G-1: the root writes id 'my-conv' version '1.0', where my-conv is a
// precompiled script plugin of an included build whose build depends on
// real-x (the plugin com.example.x). The reader took the written version
// before it looked at the script plugins: it stored a phantom
// my-conv:my-conv.gradle.plugin:1.0 at the root, never marked the root, and
// stored the child's versionless com.example.x at pluginManagement's 1.0.
// Gradle 9.9.3 (WB/r2-G/out/oracle-g3.txt b09; WB/fix4/fx/oracle-f4.txt b09,
// b09a_alias) declares neither marker: only conv's real-x:1.0.
//
// G-3: a precompiled script plugin of buildSrc marked the project that
// applied it as an included build's does, so a child's versionless entry
// was withheld. buildSrc's classpath is on every project's classloader
// whether a script is applied or not, and buildLogicClasspath() already
// decides whether buildSrc adds a runtime classpath. Gradle 9.9.3
// (WB/r2-G/out/oracle-g2.txt b01; WB/fix4/fx/oracle-f4.txt b01) declares
// the child's com.example.x at 1.0 where buildSrc has only
// groovy-gradle-plugin; where buildSrc depends on real-x (b01r) it declares
// no marker, and the reader withholds it (buildLogicClasspath).
func TestAScriptPluginEntryGivesNoRowAndAnIncludedBuildsMarksTheProject(t *testing.T) {
	incl := map[string]string{
		"conv/settings.gradle": "rootProject.name = 'conv'\n",
		"conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\nrepositories { maven { url 'file:///fx/m2' } }\n" +
			"dependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
		"conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"settings.gradle": "pluginManagement { includeBuild('conv')\n repositories { maven { url 'file:///fx/m2' } }\n" +
			" plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n",
	}
	bsrc := map[string]string{
		"buildSrc/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"buildSrc/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"settings.gradle": "pluginManagement {  repositories { maven { url 'file:///fx/m2' } }\n" +
			" plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n",
	}
	const x = "com.example.x:com.example.x.gradle.plugin"
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		// G-1: the written version, and the same through the catalogue.
		{"b09 root", wb2Build(incl, map[string]string{"build.gradle": "plugins { id 'my-conv' version '1.0' }\n"}), "build.gradle", ""},
		{"b09 a", wb2Build(incl, map[string]string{"build.gradle": "plugins { id 'my-conv' version '1.0' }\n"}), "a/build.gradle", x + "/value_not_read"},
		{"b09a root", wb2Build(incl, map[string]string{"gradle/libs.versions.toml": "[plugins]\nmyconv = { id = \"my-conv\", version = \"1.0\" }\n",
			"build.gradle": "plugins { alias(libs.plugins.myconv) }\n"}), "build.gradle", ""},
		{"b09a a", wb2Build(incl, map[string]string{"gradle/libs.versions.toml": "[plugins]\nmyconv = { id = \"my-conv\", version = \"1.0\" }\n",
			"build.gradle": "plugins { alias(libs.plugins.myconv) }\n"}), "a/build.gradle", x + "/value_not_read"},
		// G-3: buildSrc's script plugin does not mark the project.
		{"b01 a", wb2Build(bsrc, map[string]string{"build.gradle": "plugins { id 'my-conv' }\n"}), "a/build.gradle", x + ":1.0"},
		// What must still work: a buildSrc that adds a runtime classpath
		// withholds the child's version (buildLogicClasspath), and a
		// buildSrc script plugin with a version written gives no row
		// (Gradle refuses the build: "already on the classpath with an
		// unknown version", WB/fix4/fx/oracle-f4.txt b13).
		{"b01r a", wb2Build(bsrc, map[string]string{"build.gradle": "plugins { id 'my-conv' }\n",
			"buildSrc/build.gradle": "plugins { id 'groovy-gradle-plugin' }\nrepositories { maven { url 'file:///fx/m2' } }\n" +
				"dependencies { implementation 'org.example.plugins:real-x:1.0' }\n"}), "a/build.gradle", x + "/value_not_read"},
		{"b13 root", wb2Build(bsrc, map[string]string{"build.gradle": "plugins { id 'my-conv' version '1.0' }\n"}), "build.gradle", ""},
		// And an included build's script plugin applied with no version
		// still marks the root (C-2's h11).
		{"h11 a", wb2Build(incl, map[string]string{"build.gradle": "plugins { id 'my-conv' }\n"}), "a/build.gradle", x + "/value_not_read"},
	} {
		if got := wb1Markers(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.320, round 2, G-5:
// alias(libs.plugins.xp) version '2.0', where the catalogue entry's
// version.ref names no version. Gradle 9.9.3 refuses the catalogue
// ("version reference 'nope' doesn't exist", WB/r2-G/out/oracle-g1.txt a08,
// WB/fix4/fx/oracle-f4.txt a08); the reader stored 2.0. A catalogue entry
// the reader withholds keeps its reason whatever is written after the
// alias: the entry may be one Gradle refuses. The cost, accepted: a ref to
// a range (a08r) is withheld where Gradle takes the written 2.0, as
// 0.29.319 withheld it.
func TestAPluginAliasWhoseCatalogueEntryIsWithheldStaysWithheld(t *testing.T) {
	groovy := func(toml string) map[string]string {
		return map[string]string{"settings.gradle": "pluginManagement { repositories { maven { url 'file:///fx/m2' } } }\n",
			"gradle/libs.versions.toml": toml, "build.gradle": "plugins { alias(libs.plugins.xp) version '2.0' }\n"}
	}
	const x = "com.example.x:com.example.x.gradle.plugin"
	for _, c := range []struct {
		name, toml, want string
	}{
		{"a08", "[plugins]\nxp = { id = \"com.example.x\", version.ref = \"nope\" }\n", x + "/value_not_read"},
		{"a08r", "[versions]\nxv = \"1.+\"\n[plugins]\nxp = { id = \"com.example.x\", version.ref = \"xv\" }\n", x + "/value_not_read"},
		// What must still work: an entry the reader reads takes the
		// version written after the alias (C-1's e04), and so does an
		// entry with no version (e03).
		{"e04", "[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n", x + ":2.0"},
		{"e03", "[plugins]\nxp = { id = \"com.example.x\" }\n", x + ":2.0"},
	} {
		if got := wb1Markers(t, groovy(c.toml), "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}
