// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
	"testing"
)

// wb1Markers is the plugin marker rows of one file, sorted.
func wb1Markers(t *testing.T, files map[string]string, rel string) string {
	t.Helper()
	rows, failure := wb1Read(t, files, rel)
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

// The whole-branch review of 0.29.315 to 0.29.319, round 1, C-1: a plugins
// {} alias with a version written after it took the catalogue's version
// and ignored the written one. Gradle 9.9.3 (WB/r1-C/oracle-e1.txt,
// oracle-g1.txt) declares the written version:
//
//	e01 alias(libs.plugins.xp) version "2.0"   (xp at 1.0)   2.0
//	e02 alias(libs.plugins.xp).version("2.0")                 2.0
//	e03 alias(libs.plugins.xpn) version "2.0"  (no version)   2.0
//	e04 Groovy alias(libs.plugins.xp) version '2.0'           2.0
//	g01 alias(libs.plugins.xp) version "1.0"   (xp at 2.0)   1.0
//	e08 alias(libs.plugins.xp), nothing written, pluginManagement
//	    giving the id 3.0                                     1.0 (the catalogue's)
//
// The reader stored 1.0, 1.0, nothing, 1.0 and 2.0.
func TestAPluginAliasTakesTheVersionWrittenAfterIt(t *testing.T) {
	toml := "[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\nxpn = { id = \"com.example.x\" }\n"
	kts := func(build string) map[string]string {
		return map[string]string{"settings.gradle.kts": "rootProject.name=\"p\"\n", "gradle/libs.versions.toml": toml, "build.gradle.kts": build}
	}
	groovy := func(build string) map[string]string {
		return map[string]string{"settings.gradle": "rootProject.name='p'\n", "gradle/libs.versions.toml": toml, "build.gradle": build}
	}
	const x = "com.example.x:com.example.x.gradle.plugin"
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		{"e01", kts("plugins { alias(libs.plugins.xp) version \"2.0\" }\n"), "build.gradle.kts", x + ":2.0"},
		{"e02", kts("plugins { alias(libs.plugins.xp).version(\"2.0\") }\n"), "build.gradle.kts", x + ":2.0"},
		{"e03", kts("plugins { alias(libs.plugins.xpn) version \"2.0\" }\n"), "build.gradle.kts", x + ":2.0"},
		{"e04", groovy("plugins { alias(libs.plugins.xp) version '2.0' }\n"), "build.gradle", x + ":2.0"},
		{"g01", map[string]string{"settings.gradle.kts": "rootProject.name=\"p\"\n",
			"gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = \"2.0\" }\n",
			"build.gradle.kts":          "plugins { alias(libs.plugins.xp) version \"1.0\" }\n"}, "build.gradle.kts", x + ":1.0"},
		// What must still work: nothing written, the catalogue's, even
		// where pluginManagement gives the id another version.
		{"e08", map[string]string{"settings.gradle": "pluginManagement { plugins { id 'com.example.x' version '3.0' } }\n",
			"gradle/libs.versions.toml": toml, "build.gradle": "plugins { alias(libs.plugins.xp) }\n"}, "build.gradle", x + ":1.0"},
	} {
		if got := wb1Markers(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The review's C-2: an ancestor applies a plugin of an included build (or
// buildSrc) whose build has the plugin com.example.x as an implementation
// dependency; a child's versionless id 'com.example.x', which
// pluginManagement lists at 1.0, was given the marker at 1.0. Gradle 9.9.3
// (WB/r1-C/oracle-h1.txt, oracle-h2.txt) declares no marker there: the
// included build's runtime classpath is on the ancestor's classloader, and
// the plugin is found on it.
//
//	h01 pluginManagement { includeBuild('conv') }, root id 'my.conv'   a: none
//	h02 includeBuild('conv') at the top                                  a: none
//	h03 root id 'my.conv' apply false                                    a: none
//	h06 a applies my.conv, a:b asks for com.example.x                    a:b: none
//	h11 conv's precompiled script plugin my-conv, applied by the root    a: none
//	h12 the same, includeBuild at the top                                a: none
//	h04 the control: conv included, never applied                        a: 1.0
//	h05 the control: the root applies my.conv and asks for
//	    com.example.x itself                                             root: 1.0
//
// Not modelled: which ids the included build carries. A versionless entry
// under an ancestor that asked for a plugin of the build's own logic (no
// version written, none the settings give: markLogicPlugin) has its
// settings version withheld, as a classpath above withholds it.
func TestAPluginOfAnIncludedBuildAboveWithholdsTheSettingsVersion(t *testing.T) {
	conv := map[string]string{
		"conv/settings.gradle": "rootProject.name = 'conv'\n",
		"conv/build.gradle": "plugins { id 'java-gradle-plugin' }\ndependencies { implementation 'org.example.plugins:real-x:1.0' }\n" +
			"gradlePlugin { plugins { c { id = 'my.conv'; implementationClass = 'org.example.C' } } }\n",
	}
	script := map[string]string{
		"conv/settings.gradle":                "rootProject.name = 'conv'\n",
		"conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\ndependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
		"conv/src/main/groovy/my-conv.gradle": "plugins { id 'com.example.x' }\n",
	}
	pmInclude := "pluginManagement { includeBuild('conv')\n plugins { id 'com.example.x' version '1.0' } }\n"
	topInclude := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\nincludeBuild('conv')\n"
	with := func(base map[string]string, more map[string]string) map[string]string {
		out := map[string]string{}
		for k, v := range base {
			out[k] = v
		}
		for k, v := range more {
			out[k] = v
		}
		return out
	}
	const x = "com.example.x:com.example.x.gradle.plugin"
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  []string // any of these
	}{
		{"h01", with(conv, map[string]string{"settings.gradle": pmInclude + "include 'a'\n", "build.gradle": "plugins { id 'my.conv' }\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/build.gradle", []string{"", x + "/value_not_read"}},
		{"h02", with(conv, map[string]string{"settings.gradle": topInclude + "include 'a'\n", "build.gradle": "plugins { id 'my.conv' }\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/build.gradle", []string{"", x + "/value_not_read"}},
		{"h03", with(conv, map[string]string{"settings.gradle": pmInclude + "include 'a'\n", "build.gradle": "plugins { id 'my.conv' apply false }\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/build.gradle", []string{"", x + "/value_not_read"}},
		{"h06", with(conv, map[string]string{"settings.gradle": pmInclude + "include 'a', 'a:b'\n", "a/build.gradle": "plugins { id 'my.conv' }\n",
			"a/b/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/b/build.gradle", []string{"", x + "/value_not_read"}},
		{"h11", with(script, map[string]string{"settings.gradle": pmInclude + "include 'a'\n", "build.gradle": "plugins { id 'my-conv' }\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/build.gradle", []string{"", x + "/value_not_read"}},
		{"h12", with(script, map[string]string{"settings.gradle": topInclude + "include 'a'\n", "build.gradle": "plugins { id 'my-conv' }\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/build.gradle", []string{"", x + "/value_not_read"}},
		// What must still work: the two controls.
		{"h04", with(conv, map[string]string{"settings.gradle": pmInclude + "include 'a'\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}), "a/build.gradle", []string{x + ":1.0"}},
		{"h05", with(conv, map[string]string{"settings.gradle": pmInclude, "build.gradle": "plugins { id 'my.conv'\n id 'com.example.x' }\n"}),
			"build.gradle", []string{x + ":1.0"}},
	} {
		got := wb1Markers(t, c.files, c.rel)
		ok := false
		for _, w := range c.want {
			ok = ok || got == w
		}
		if !ok {
			t.Errorf("%s: %q; want one of %q", c.name, got, c.want)
		}
	}
}
