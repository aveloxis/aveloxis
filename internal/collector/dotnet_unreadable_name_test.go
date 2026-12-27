// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/textclean"
)

// A package name is identity and is never repaired: one the text cleaning
// would change is left out of the name inventory and counted
// (scanDependencies). A .NET project file in an 8-bit encoding can write a
// name with bytes that are not UTF-8. Until 0.30.4 the reader of lines
// handed those bytes on, and the name was left out and counted. The reader
// of elements gives its XML decoder a readable stand-in for each such byte;
// it must hand the NAME on as the file wrote it, bytes and all, so that the
// name is still left out. A name handed on with a replacement character in
// the place of each byte is text the cleaning keeps: it was stored as a
// dependency name nobody wrote, and two different names became one.
func TestADotNetNameThatIsNotUTF8IsLeftOutOfTheNameInventory(t *testing.T) {
	dir := t.TempDir()
	for file, references := range map[string]string{
		"a/A.csproj": "<PackageReference Include=\"D\xe9\xe8j\xe0\" Version=\"1.0\" />",
		"b/B.vbproj": "<PackageReference Include=\"D\xe9\" Version=\"1.0\" />\n<PackageReference Include=\"D\xe8\" Version=\"1.0\" />",
		"c/C.fsproj": "<PackageReference Include=\"Good.Name\xa0\" Version=\"1.0\" />",
	} {
		path := filepath.Join(dir, filepath.FromSlash(file))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		body := "<Project><ItemGroup>\n" + references + "\n<PackageReference Include=\"Tail\" Version=\"2.0\" />\n</ItemGroup></Project>\n"
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	depCounts, _, err := readManifestNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	// The loop of scanDependencies: a name the cleaning would change is
	// left out and counted.
	stored, rejected := map[string]int{}, 0
	for _, deps := range depCounts {
		for name, count := range deps {
			if textclean.WouldChange(name) {
				rejected++
				continue
			}
			stored[name] += count
		}
	}
	if len(stored) != 1 || stored["Tail"] != 3 {
		t.Errorf("names stored: %+v; want only Tail, three times: a name with bytes that are not UTF-8 is never stored repaired", stored)
	}
	if rejected != 4 {
		t.Errorf("%d names left out and counted; want 4, one for each name the files write with such bytes (two names that differ in one byte are two)", rejected)
	}
}
