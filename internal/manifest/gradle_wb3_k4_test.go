// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// The whole-branch review of 0.29.315 to 0.29.321, round 3, K-4: a plugins
// {} entry with a version written, where the settings include a build the
// reader cannot read (gEval.includeUnread: includeBuild(d) of a local). The
// included build may define the plugin, and Gradle declares no marker for
// a plugin an included build defines; and its runtime classpath, once a
// project asks for one of its plugins, is on that project's classloader,
// where a child's plugin may be. Gradle 9.9.3 (WB/r3-K/out/oracle-k4.txt
// k16) declares neither the root's my-conv (conv's precompiled script
// plugin) nor the child's com.example.x (conv depends on real-x, the
// plugin com.example.x): only conv's real-x:1.0. The reader stored a
// phantom my-conv:my-conv.gradle.plugin:1.0 and the child's x at
// pluginManagement's 1.0.
//
// Under includeUnread a written entry's version is withheld and the
// project is marked (markLogicPlugin): the child's versionless entry's
// version is then withheld as under any project that asked for a plugin
// of the build's own logic, and a versionless entry whose version is
// withheld gives no row where an included build is unread (0.29.318's
// rule, R2-1): k16's child has no row, as Gradle declares none. The cost,
// a known difference: an entry of a published plugin there is withheld
// where Gradle declares it, and the child's row is not given (f04:
// WB/fix5/fx/oracle-f5.txt declares root y:1.0 and a x:1.0).
//
// What must still work: with the included build read (f03, includeBuild
// of a literal; oracle-f5.txt) the published plugin's written version and
// the child's pluginManagement version are declared: y:1.0 and x:1.0.
func TestAWrittenPluginEntryUnderAnUnreadIncludedBuildIsWithheld(t *testing.T) {
	const x, y = "com.example.x:com.example.x.gradle.plugin", "com.example.y:com.example.y.gradle.plugin"
	conv := map[string]string{
		"conv/settings.gradle": "rootProject.name = 'conv'\n",
		"conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\nrepositories { maven { url \"file:///fx/m2\" } }\n" +
			"dependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
		"conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"a/build.gradle":                      "plugins { id 'com.example.x' }\n",
	}
	settings := func(line string) string {
		return "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n plugins { id 'com.example.x' version '1.0' } }\n" +
			line + "\ninclude 'a'\n"
	}
	k16 := wb2Build(conv, map[string]string{"settings.gradle": settings("def d = 'conv'\nincludeBuild(d)"),
		"build.gradle": "plugins { id 'my-conv' version '1.0' }\n"})
	f04 := wb2Build(conv, map[string]string{"settings.gradle": settings("def d = 'conv'\nincludeBuild(d)"),
		"build.gradle": "plugins { id 'com.example.y' version '1.0' }\n"})
	f03 := wb2Build(conv, map[string]string{"settings.gradle": settings("includeBuild('conv')"),
		"build.gradle": "plugins { id 'com.example.y' version '1.0' }\n"})
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		{"k16 root", k16, "build.gradle", "my-conv:my-conv.gradle.plugin/value_not_read"},
		{"k16 a", k16, "a/build.gradle", ""},
		{"f04 root", f04, "build.gradle", y + "/value_not_read"},
		{"f04 a", f04, "a/build.gradle", ""},
		{"f03 root", f03, "build.gradle", y + ":1.0"},
		{"f03 a", f03, "a/build.gradle", x + ":1.0"},
	} {
		if got := wb1Markers(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}
