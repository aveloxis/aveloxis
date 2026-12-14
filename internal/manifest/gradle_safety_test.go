// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 46's design rule: a statement the evaluator does not model that
// could reach an existing name makes it unknown, never silently keeps the
// value before it (M6: a revert of evUnread went green). Where Gradle's
// dispatch is certain the write is taken.
func TestAWriteTheReaderDoesNotModelLeavesTheNameUnknown(t *testing.T) {
	for name, c := range map[string]struct {
		stmt, version, reason string
	}{
		"extensions.getByName('ext').set":              {"extensions.getByName('ext').set('v', '2.0')", "", model.VersionReasonValueNotRead},
		"getExtensions().getExtraProperties().set":     {"getExtensions().getExtraProperties().set('v', '2.0')", "", model.VersionReasonValueNotRead},
		"extensions.extraProperties.set":               {"extensions.extraProperties.set(computeName(), '2.0')", "", model.VersionReasonValueNotRead},
		"metaClass":                                    {"project.metaClass.v = '2.0'", "", model.VersionReasonValueNotRead},
		"an unknown receiver's ext":                    {"foo.ext.v = '2.0'", "", model.VersionReasonValueNotRead},
		"a plain assignment in another object's block": {"java {\n    v = '2.0'\n}", "", model.VersionReasonValueNotRead},
		"a deferred closure":                           {"plugins.withId('java') {\n    ext.v = '2.0'\n}", "", model.VersionReasonValueNotRead},
		// Certain: an alias of ext is ext, a put into properties is a copy
		// (Gradle 9.9.1 answered 1.0: review 46 L47).
		"an alias of ext":            {"def e = ext\ne.v = '2.0'", "2.0", ""},
		"a put into the copy":        {"ext.properties.put('v', '2.0')", "1.0", ""},
		"setProperty":                {"setProperty('v', '2.0')", "2.0", ""},
		"a task closure's own write": {"tasks.register('x') {\n    ext.v = '2.0'\n}", "1.0", ""},
	} {
		root := t.TempDir()
		for rel, body := range map[string]string{"settings.gradle": "rootProject.name = 'rv'\n",
			"build.gradle": "apply plugin: 'java'\next.v = '1.0'\n" + c.stmt + "\ndependencies {\n    implementation \"g:m:$v\"\n}\n"} {
			if err := os.WriteFile(filepath.Join(root, rel), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		d := NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{})
		if len(d.Deps) != 1 || d.Deps[0].Version != c.version || d.Deps[0].VersionReason != c.reason {
			t.Errorf("%s: %+v; want g:m at %q (%q)", name, d.Deps, c.version, c.reason)
		}
	}
}
