// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"testing"
)

// The whole-branch review of 0.29.315 to 0.29.321, round 3, K-1, K-2 and
// K-5: the precompiled script plugins an included build gives, and which
// of them are buildSrc's. Gradle 9.9.3: WB/r3-K/out/oracle-k1.txt (k05,
// k06), oracle-k2.txt (k09); the fixtures are WB/r3-K/fx/k1.json, k2.json.
const wb3X = "com.example.x:com.example.x.gradle.plugin"

// K-1: an included build's own buildSrc scripts were listed as plugins that
// build gives, so the root's written id 'com.example.x' version '1.0' (conv
// has buildSrc/src/main/groovy/com.example.x.gradle) gave no row. Gradle
// 9.9.3 declares com.example.x 1.0 at the root (k05).
//
// K-5: buildSrc and an included build both have my-conv; the included
// build's overwrote buildSrc's, so the project that applied it was marked
// as an included build's logic and the child's versionless com.example.x
// was withheld. Gradle 9.9.3 applies buildSrc's (no runtime classpath) and
// declares the child's com.example.x at pluginManagement's 1.0 (k09).
func TestWB3ScriptPluginsOfAnIncludedBuild(t *testing.T) {
	pm := "pluginManagement { includeBuild('conv')\n repositories { maven { url \"file:///fx/m2\" } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n"
	k05 := map[string]string{
		"conv/settings.gradle":                               "rootProject.name = 'conv'\n",
		"conv/build.gradle":                                  "\n",
		"conv/buildSrc/build.gradle":                         "plugins { id 'groovy-gradle-plugin' }\n",
		"conv/buildSrc/src/main/groovy/com.example.x.gradle": "plugins { id 'base' }\n",
		"settings.gradle":                                    pm,
		"build.gradle":                                       "plugins { id 'com.example.x' version '1.0' }\n",
		"a/build.gradle":                                     "\n",
	}
	k09 := map[string]string{
		"buildSrc/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"buildSrc/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"conv/settings.gradle":                    "rootProject.name = 'conv'\n",
		"conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\nrepositories { maven { url \"file:///fx/m2\" } }\n" +
			"dependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
		"conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"settings.gradle":                     pm,
		"build.gradle":                        "plugins { id 'my-conv' }\n",
		"a/build.gradle":                      "plugins { id 'com.example.x' }\n",
	}
	h11 := map[string]string{}
	for k, v := range k09 {
		if k != "buildSrc/src/main/groovy/my-conv.gradle" && k != "buildSrc/build.gradle" {
			h11[k] = v
		}
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		{"k05 root", k05, "build.gradle", wb3X + ":1.0"},
		{"k09 a", k09, "a/build.gradle", wb3X + ":1.0"},
		// What must still work: with no buildSrc, the included build's
		// my-conv is applied, and it marks the root, so the child's
		// versionless entry is withheld (C-2's h11).
		{"h11 a", h11, "a/build.gradle", wb3X + "/value_not_read"},
	} {
		if got := wb1Markers(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// K-2: a script's origin is recorded when it is listed, not read off its
// path: an included build at buildSrc/conv (k06) gives scripts under
// buildSrc/ that are not buildSrc's, and buildSrc's own are (k09).
// pluginGivesRow reads scriptFromBuildSrc once gradle.go asks it (the
// reported edit); until then this pins the record itself.
func TestWB3ScriptPluginOriginIsRecordedWhenListed(t *testing.T) {
	k06 := map[string]string{
		"buildSrc/conv/settings.gradle": "rootProject.name = 'conv'\n",
		"buildSrc/conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\nrepositories { maven { url \"file:///fx/m2\" } }\n" +
			"dependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
		"buildSrc/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"buildSrc/build.gradle":                        "\n",
		"settings.gradle": "pluginManagement { includeBuild('buildSrc/conv')\n repositories { maven { url \"file:///fx/m2\" } }\n" +
			" plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"build.gradle":   "plugins { id 'my-conv' }\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n",
	}
	k09 := map[string]string{
		"buildSrc/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"buildSrc/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"buildSrc/src/main/groovy/only-bs.gradle": "plugins { id 'base' }\n",
		"conv/settings.gradle":                    "rootProject.name = 'conv'\n",
		"conv/build.gradle":                       "plugins { id 'groovy-gradle-plugin' }\n",
		"conv/src/main/groovy/my-conv.gradle":     "plugins { id 'base' }\n",
		"conv/src/main/groovy/only-incl.gradle":   "plugins { id 'base' }\n",
		"settings.gradle":                         "includeBuild('conv')\n",
		"build.gradle":                            "\n",
	}
	for _, c := range []struct {
		name     string
		files    map[string]string
		id       string
		buildSrc bool
		path     string
	}{
		{"k06 my-conv", k06, "my-conv", false, "buildSrc/conv/src/main/groovy/my-conv.gradle"},
		{"k09 my-conv", k09, "my-conv", true, "buildSrc/src/main/groovy/my-conv.gradle"},
		{"k09 only-bs", k09, "only-bs", true, "buildSrc/src/main/groovy/only-bs.gradle"},
		{"k09 only-incl", k09, "only-incl", false, "conv/src/main/groovy/only-incl.gradle"},
	} {
		root := writeTree(t, c.files)
		tr := newGradleTree(root, nil)
		e := tr.evalFor(filepath.Join(root, "build.gradle"))
		got, listed := e.scripts[c.id]
		switch {
		case !listed:
			t.Errorf("%s: not listed", c.name)
		case got != filepath.Join(root, filepath.FromSlash(c.path)):
			t.Errorf("%s: %s; want %s", c.name, got, c.path)
		case e.scriptFromBuildSrc(c.id) != c.buildSrc:
			t.Errorf("%s: from buildSrc %t; want %t", c.name, e.scriptFromBuildSrc(c.id), c.buildSrc)
		}
		tr.Close()
	}
}
