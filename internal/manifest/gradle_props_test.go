// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// The port of Properties.load (gradle_props.go), pinned on each rule it
// follows (review 46, M6: a revert of the line continuation went green).
func TestGradlePropertiesAreReadAsJavaReadsThem(t *testing.T) {
	for name, c := range map[string]struct {
		in   string
		want map[string]string
	}{
		"a continued line":                   {"v=2.\\\n  3\n", map[string]string{"v": "2.3"}},
		"an even run of backslashes ends":    {"v=a\\\\\nw=b\n", map[string]string{"v": "a\\", "w": "b"}},
		"trailing blanks kept":               {"w=  2.2  \n", map[string]string{"w": "2.2  "}},
		"a colon and blanks as separators":   {"v : 2.1\nk 9\n", map[string]string{"v": "2.1", "k": "9"}},
		"comments, ! and #":                  {"# c\n  ! d\nv=1\n", map[string]string{"v": "1"}},
		"escapes":                            {"v=a\\tb\\u0041\\=\n", map[string]string{"v": "a\tbA="}},
		"a later key replaces":               {"v=1\nv=2\n", map[string]string{"v": "2"}},
		"a continuation's CRLF":              {"v=1\\\r\n2\r\n", map[string]string{"v": "12"}},
		"an escaped separator in a key":      {"a\\=b=c\n", map[string]string{"a=b": "c"}},
		"a key alone":                        {"k\n", map[string]string{"k": ""}},
		"a backslash at the end of the file": {"v=1\\", map[string]string{"v": "1"}},
	} {
		got, err := javaPropertiesLoad([]byte(c.in))
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %q, %v; want %q", name, got, err, c.want)
		}
	}
	if _, err := javaPropertiesLoad([]byte("v=\\u12\n")); err == nil {
		t.Error("a malformed \\u escape: Gradle refuses the file; read")
	}
}

// gradle.properties is read as bytes, each byte one ISO-8859-1 character:
// Properties.load(InputStream) (review 46, H15). A byte that is not UTF-8 is
// that Latin-1 letter, not a replacement character.
func TestGradlePropertiesAreLatin1Bytes(t *testing.T) {
	root := t.TempDir()
	for rel, body := range map[string]string{"settings.gradle": "rootProject.name = 'rv'\n", "gradle.properties": "v=1.0-b\xe9ta\n",
		"build.gradle": "dependencies {\n    implementation \"g:m:$v\"\n}\n"} {
		if err := os.WriteFile(filepath.Join(root, rel), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	d := NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{})
	if len(d.Deps) != 1 || d.Deps[0].Version != "1.0-b\u00e9ta" {
		t.Errorf("%+v; want g:m at 1.0-b\u00e9ta (Gradle 9.9.1, review 46 P3)", d.Deps)
	}
	// A UTF-8 byte-order mark is three Latin-1 characters of the first key:
	// v is not that key, and has no value.
	if err := os.WriteFile(filepath.Join(root, "gradle.properties"), []byte("\xef\xbb\xbfv=2.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	d = NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{})
	if len(d.Deps) != 1 || d.Deps[0].Version != "" {
		t.Errorf("a byte-order mark: %+v; want g:m with no version (the key is \u00ef\u00bb\u00bfv)", d.Deps)
	}
}
