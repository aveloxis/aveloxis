// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// The whole-branch review of 0.29.315 to 0.29.321, round 3, K-2: an
// included build at buildSrc/conv (pluginManagement { includeBuild
// ('buildSrc/conv') }) was taken for buildSrc by its path, so applying its
// my-conv (whose build depends on real-x, the plugin com.example.x) did
// not mark the root, and the child's versionless com.example.x stored
// pluginManagement's 1.0. Gradle 9.9.3 declares no com.example.x row for
// the child (WB/r3-K/out/oracle-k1.txt k06: only conv's real-x 1.0).
// pluginGivesRow reads the origin recorded when the script was listed
// (scriptFromBuildSrc), never the path.
func TestWB3AnIncludedBuildUnderBuildSrcIsNotBuildSrc(t *testing.T) {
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
	if got := wb1Markers(t, k06, "a/build.gradle"); got != wb3X+"/value_not_read" {
		t.Errorf("k06 a: %q; want %q", got, wb3X+"/value_not_read")
	}
	if got := wb1Markers(t, k06, "build.gradle"); got != "" {
		t.Errorf("k06 root: %q; want no marker", got)
	}
}
