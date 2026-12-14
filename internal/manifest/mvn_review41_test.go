// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 41 (the coordinator's decision): a build whose maven.config names
// a settings file, in any form the one option parser (mvnConfigArguments)
// takes, is not read: every row it would decide is withheld, whether the
// file is there or not, and whatever it says. m01 to m03 of review 41
// (attached, separate, global), quoted, and the long forms with "=" and
// apart.
func TestABuildThatNamesASettingsFileIsNotRead(t *testing.T) {
	settings := `<settings><profiles><profile><id>s</id><activation><activeByDefault>true</activeByDefault></activation><properties><v>2.0</v></properties></profile></profiles></settings>`
	withheld := "g:d=|" + model.VersionReasonValueNotRead
	var cases []r29Case
	for _, config := range []string{
		"-s\ns.xml\n", "-ss.xml\n", "-s s.xml\n", "-gs\ns.xml\n", "-gss.xml\n", "-s\n../x/s.xml\n", "-s../x/s.xml\n",
		"\"-s\" \"s.xml\"\n", "--settings\ns.xml\n", "--settings=s.xml\n", "--global-settings\ns.xml\n", "--global-settings=s.xml\n",
		"-s\nabsent.xml\n",
		// Review 42, F1: Maven asks hasOption and takes the first value; a
		// later or empty value names a settings file as well (and an empty
		// one alone makes Maven refuse to start: withheld either way).
		// Review 43, I3: each goes red with F1 reverted (the last value, and
		// only a value that is not empty, naming one); an option whose value
		// is missing (-gs, then a blank line, which is skipped) is refused
		// either way, and -gs"" is read as the letter g, which no option is:
		// refused either way.
		"-s\ns.xml\n-s\n\"\"\n", "-s\"\"\n", "--settings=\n", "--settings=\"\"\n", "--settings\n\"\"\n",
		"-gs\ns.xml\n-gs\n\"\"\n", "--global-settings=\n", "--global-settings=\"\"\n", "--global-settings\n\"\"\n",
		// Review 42, F2: -Duser.home and -Dmaven.conf move where Maven looks
		// for its own settings files, into the clone.
		"-Duser.home=.\n", "--define=user.home=.\n", "-D\nuser.home=.\n", "-Dmaven.conf=conf\n",
	} {
		files := map[string]string{
			"a/pom.xml": hPom(hID("a"), hProps("v", "1.0"), hDeps(r4dep("g", "d", "${v}"))), "a/.mvn/maven.config": config,
			"a/s.xml": settings, "x/s.xml": settings,
		}
		cases = append(cases, r29Case{strconv.Quote(config), files, "a/pom.xml", withheld})
	}
	// jvm.config's -Duser.home too (review 42, F2; its -Dmaven.conf already
	// was).
	for _, jvm := range []string{"-Duser.home=.\n", "-Dmaven.conf=conf\n"} {
		files := map[string]string{
			"a/pom.xml": hPom(hID("a"), hProps("v", "1.0"), hDeps(r4dep("g", "d", "${v}"))), "a/.mvn/jvm.config": jvm,
			"a/.m2/settings.xml": settings,
		}
		cases = append(cases, r29Case{"jvm.config " + strconv.Quote(jvm), files, "a/pom.xml", withheld})
	}
	// The same command line with no settings file is read.
	cases = append(cases, r29Case{"none", map[string]string{"a/pom.xml": hPom(hID("a"), hProps("v", "1.0"), hDeps(r4dep("g", "d", "${v}"))), "a/.mvn/maven.config": "-Dw=1\n"}, "a/pom.xml", "g:d=1.0|"})
	r29Check(t, cases)
}

// Review 41: a pom two roots build, one naming a settings file and one not,
// is read root by root as for any unread context: withheld where the rows
// need the unread root's command line.
func TestARootThatNamesASettingsFileIsOneUnreadRoot(t *testing.T) {
	files := r37Pair(true, "", map[string]string{".mvn/maven.config": "-s\ns.xml\n", "s.xml": "<settings/>"}, map[string]string{".mvn/maven.config": "-Dw=1\n"})
	r29Check(t, []r29Case{
		{"m1", files, "m1/pom.xml", "g:d1=|" + model.VersionReasonValueNotRead},
		{"m2", files, "m2/pom.xml", "g:d2=1.0|"},
		{"z", files, "z/pom.xml", "g:dz=|" + model.VersionReasonValueNotRead},
	})
}

// Review 41, the negative tripwire, for the module (review 42, F3): no
// production file under internal/ or cmd/ parses a Maven settings file. A
// struct field tagged for a settings element (settings, activeProfile,
// activeProfiles), a string that names settings.xml or a <settings>
// element, or one of the identifiers review 41 removed, would mean
// settings are read again, in this package or another.
func TestNoSettingsFileIsParsed(t *testing.T) {
	// The floor (review 43, L2): each tree is read, and as many files as
	// the go command lists for the module's packages under it, or more
	// (the scan also reads files a build constraint leaves out).
	for _, top := range []string{"internal", "cmd"} {
		dir := filepath.Join("..", "..", top)
		found, n := settingsParsersUnder(t, dir)
		for _, f := range found {
			t.Errorf("%s: the reader parses settings again", f)
		}
		listed := goListedFiles(t, dir)
		if n == 0 || n < listed {
			t.Errorf("%d production files checked under %s/, and the go command lists %d: the tree was not read", n, top, listed)
		}
	}
	// The scan finds what review 42 hid from the package's scan: a struct
	// tagged xml:"settings" read with xml.Unmarshal, in another package.
	escape := t.TempDir()
	if err := os.MkdirAll(filepath.Join(escape, "other"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, src := range map[string]string{
		"conf.go":       "package other\n\nimport \"encoding/xml\"\n\ntype confFile struct {\n\tXMLName xml.Name `xml:\"settings\"`\n}\n\nfunc read(b []byte) error { var c confFile; return xml.Unmarshal(b, &c) }\n",
		"other/home.go": "package other\n\nimport \"os\"\n\nfunc home() ([]byte, error) { return os.ReadFile(\"/home/u/.m2/settings.xml\") }\n",
	} {
		if err := os.WriteFile(filepath.Join(escape, name), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if found, _ := settingsParsersUnder(t, escape); len(found) != 2 {
		t.Errorf("the scan of two escapes found %v; want both", found)
	}
}

// goListedFiles is how many Go files, tests left out, the go command lists
// for the packages under dir.
func goListedFiles(t *testing.T, dir string) int {
	t.Helper()
	out, err := exec.Command("go", "list", "-f", "{{len .GoFiles}} {{len .CgoFiles}}", "./"+filepath.ToSlash(dir)+"/...").Output()
	if err != nil {
		t.Fatalf("go list under %s: %v", dir, err)
	}
	total := 0
	for _, field := range strings.Fields(string(out)) {
		n, err := strconv.Atoi(field)
		if err != nil {
			t.Fatalf("go list under %s: %q is no count", dir, field)
		}
		total += n
	}
	if total == 0 {
		t.Fatalf("go list lists no file under %s", dir)
	}
	return total
}

// settingsParsersUnder are the places under dir (production Go files) that
// would read a Maven settings file, and how many files it read.
func settingsParsersUnder(t *testing.T, dir string) ([]string, int) {
	t.Helper()
	var found []string
	checked := 0
	tag := regexp.MustCompile(`xml:"([^"]*)"`)
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, src, 0)
		if err != nil {
			return err
		}
		checked++
		ast.Inspect(file, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.Field:
				if x.Tag != nil {
					for _, m := range tag.FindAllStringSubmatch(x.Tag.Value, -1) {
						for _, part := range strings.FieldsFunc(strings.Split(m[1], ",")[0], func(r rune) bool { return r == '>' }) {
							if part == "settings" || part == "activeProfile" || part == "activeProfiles" {
								found = append(found, fmt.Sprintf("%s: a field tagged %s", fset.Position(x.Pos()), x.Tag.Value))
							}
						}
					}
				}
			case *ast.BasicLit:
				if x.Kind == token.STRING && (strings.Contains(x.Value, "settings.xml") || strings.Contains(x.Value, "<settings") || strings.Contains(x.Value, "activeProfiles")) {
					found = append(found, fmt.Sprintf("%s: %s", fset.Position(x.Pos()), x.Value))
				}
			case *ast.Ident:
				if strings.HasPrefix(x.Name, "xmlSettings") || strings.HasPrefix(x.Name, "mvnSettings") || x.Name == "readSettings" || x.Name == "settingsView" {
					found = append(found, fmt.Sprintf("%s: %s", fset.Position(x.Pos()), x.Name))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found, checked
}

// Review 43, L1: the note on a build not read for its settings names the
// option that moved them.
func TestTheSettingsNoteNamesWhatMovedThem(t *testing.T) {
	pom := hPom(hID("a"), hProps("v", "1.0"), hDeps(r4dep("g", "d", "${v}")))
	for _, c := range []struct{ file, text, by string }{
		{".mvn/maven.config", "-s\ns.xml\n", "(by -s)"},
		{".mvn/maven.config", "--global-settings=g.xml\n", "(by -gs)"},
		{".mvn/maven.config", "-Duser.home =.\n", "(by -Duser.home)"},
		{".mvn/maven.config", "-D=maven.conf=conf\n", "(by -Dmaven.conf)"},
		{".mvn/maven.config", "-Dmaven.conf=conf\n-s\ns.xml\n", "(by -Dmaven.conf)"},
		{".mvn/jvm.config", "-Duser.home=.\n", "(by jvm.config -Duser.home)"},
		{".mvn/jvm.config", "-Dmaven.conf=conf\n", "(by jvm.config -Dmaven.conf)"},
	} {
		var log bytes.Buffer
		root := writeTree(t, map[string]string{"pom.xml": pom, c.file: c.text})
		w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
		if got := w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps; len(got) != 1 || got[0].VersionReason != model.VersionReasonValueNotRead {
			t.Errorf("%s %q: rows %+v; want g:d withheld", c.file, c.text, got)
		}
		if !strings.Contains(log.String(), errSettingsNotRead.Error()+" "+c.by) {
			t.Errorf("%s %q: the note does not say %s:\n%s", c.file, c.text, c.by, log.String())
		}
	}
}
