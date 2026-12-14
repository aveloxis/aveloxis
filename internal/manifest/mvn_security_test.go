// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Everything a repository writes is hostile. What the stages read beside the
// poms (the .mvn directory, its maven.config and jvm.config, a settings file
// the config names, a path a <file> activator writes) is read inside the
// clone only, through no link, and within the bound of a build file; and a
// file that cannot be read so makes the build's command line NOT KNOWN: no
// value is taken from outside, and none is stored as if the file were not
// there.

// secPom declares g:m at ${lib.version}, which the pom sets to 1.
const secPom = `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><properties><lib.version>1</lib.version></properties>` +
	`<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>${lib.version}</version></dependency></dependencies>%s</project>`

func secRead(t *testing.T, root, rel string) string {
	t.Helper()
	done := make(chan string, 1)
	go func() {
		var out []string
		for _, d := range NewWalk(root, nil).Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
			out = append(out, d.Name+"="+d.Version+"|"+d.VersionReason)
		}
		done <- strings.Join(out, " ")
	}()
	select {
	case got := <-done:
		return got
	case <-time.After(buildToolWaitDelay):
		t.Fatalf("reading %s did not end: something that is not a file was opened", rel)
		return ""
	}
}

func secPomText(extra string) string { return strings.Replace(secPom, "%s", extra, 1) }

func TestTheBuildContextIsReadInsideTheCloneOnly(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	outside := writeTree(t, map[string]string{
		"dotmvn/maven.config": "-Dlib.version=6.6.6\n",
		"maven.config":        "-Dlib.version=6.6.6\n",
		"settings.xml":        `<settings><profiles><profile><id>s</id><activation><activeByDefault>true</activeByDefault></activation><properties><lib.version>6.6.6</lib.version></properties></profile></profiles></settings>`,
		"marker.txt":          "",
	})
	link := func(t *testing.T, target, at string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, at); err != nil {
			t.Fatalf("a symbolic link could not be made: %v", err)
		}
	}
	// writeConfig writes the tree's maven.config; ABOVE in it is the way up
	// from the tree to the directory outside it.
	writeConfig := func(t *testing.T, root, text string) {
		t.Helper()
		up, err := filepath.Rel(root, outside)
		if err != nil || !strings.HasPrefix(up, "..") {
			t.Fatalf("no way up from %s to %s: %q, %v", root, outside, up, err)
		}
		if err := os.MkdirAll(filepath.Join(root, ".mvn"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, ".mvn", "maven.config"), []byte(strings.ReplaceAll(text, "ABOVE", filepath.ToSlash(up))), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("a .mvn that is a link", func(t *testing.T) {
		root := writeTree(t, map[string]string{"pom.xml": secPomText("")})
		link(t, filepath.Join(outside, "dotmvn"), filepath.Join(root, ".mvn"))
		if got := secRead(t, root, "pom.xml"); got != notRead {
			t.Errorf("rows %q; want %q: the link is not followed, and what the command line says is not known", got, notRead)
		}
	})
	t.Run("a maven.config that is a link", func(t *testing.T) {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/keep": ""})
		link(t, filepath.Join(outside, "maven.config"), filepath.Join(root, ".mvn", "maven.config"))
		if got := secRead(t, root, "pom.xml"); got != notRead {
			t.Errorf("rows %q; want %q", got, notRead)
		}
	})
	t.Run("a jvm.config that is a link", func(t *testing.T) {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/keep": ""})
		link(t, filepath.Join(outside, "maven.config"), filepath.Join(root, ".mvn", "jvm.config"))
		if got := secRead(t, root, "pom.xml"); got != notRead {
			t.Errorf("rows %q; want %q", got, notRead)
		}
	})
	t.Run("a maven.config that is a pipe", func(t *testing.T) {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/keep": ""})
		if err := syscall.Mkfifo(filepath.Join(root, ".mvn", "maven.config"), 0o644); err != nil {
			t.Fatalf("a named pipe could not be made: %v", err)
		}
		if got := secRead(t, root, "pom.xml"); got != notRead {
			t.Errorf("rows %q; want %q: a pipe is never opened", got, notRead)
		}
	})
	t.Run("a maven.config larger than a build file is", func(t *testing.T) {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/maven.config": "-Dlib.version=6.6.6\n"})
		if err := os.Truncate(filepath.Join(root, ".mvn", "maven.config"), MaxBuildFileBytes+1); err != nil {
			t.Fatal(err)
		}
		if got := secRead(t, root, "pom.xml"); got != notRead {
			t.Errorf("rows %q; want %q", got, notRead)
		}
	})
	t.Run("a maven.config that is no text", func(t *testing.T) {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/maven.config": "-Dlib.version=6\x00.6\n"})
		if got := secRead(t, root, "pom.xml"); got != notRead {
			t.Errorf("rows %q; want %q", got, notRead)
		}
	})
	t.Run("a .mvn above the clone", func(t *testing.T) {
		outer := writeTree(t, map[string]string{".mvn/maven.config": "-Dlib.version=6.6.6\n", "clone/pom.xml": secPomText("")})
		if got := secRead(t, filepath.Join(outer, "clone"), "pom.xml"); got != "g:m=1|" {
			t.Errorf("rows %q; want g:m=1|: nothing above the clone is looked at", got)
		}
	})
	for name, named := range map[string]string{
		"a settings file above the clone":          "ABOVE/settings.xml",
		"a settings file at an absolute path":      filepath.Join(outside, "settings.xml"),
		"a settings file that is a link":           ".mvn/linked.xml",
		"a settings file larger than a build file": ".mvn/large.xml",
		"a settings file that is not XML":          ".mvn/broken.xml",
	} {
		t.Run(name, func(t *testing.T) {
			root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/large.xml": "<settings/>", ".mvn/broken.xml": "<settings><profiles>"})
			writeConfig(t, root, "-s\n"+named+"\n")
			if strings.Contains(named, "linked") {
				link(t, filepath.Join(outside, "settings.xml"), filepath.Join(root, ".mvn", "linked.xml"))
			}
			if err := os.Truncate(filepath.Join(root, ".mvn", "large.xml"), MaxBuildFileBytes+1); err != nil {
				t.Fatal(err)
			}
			if got := secRead(t, root, "pom.xml"); got != notRead {
				t.Errorf("rows %q; want %q: the settings file is not read, and the build's profiles and properties are not known", got, notRead)
			}
		})
	}
	// A <file> activator whose path a property leads out of the clone, or
	// through a link: the place is the building machine's, and the profile
	// is not decided.
	undecided := "g:m=|" + model.VersionReasonProfileNotDetermined
	profile := func(path string) string {
		return `<profiles><profile><id>p</id><activation><file><exists>` + path + `</exists></file></activation><properties><lib.version>9</lib.version></properties></profile></profiles>`
	}
	for name, c := range map[string]struct{ config, path string }{
		"through a property of the command line, above the clone": {"-Dwhere=ABOVE/marker.txt\n", "${where}"},
		"through a property of the command line, absolute":        {"-Dwhere=" + filepath.Join(outside, "marker.txt") + "\n", "${where}"},
		"through a link of the clone":                             {"", "out/marker.txt"},
	} {
		t.Run("a file activator "+name, func(t *testing.T) {
			root := writeTree(t, map[string]string{"pom.xml": secPomText(profile(c.path))})
			writeConfig(t, root, c.config)
			link(t, outside, filepath.Join(root, "out"))
			if got := secRead(t, root, "pom.xml"); got != undecided {
				t.Errorf("rows %q; want %q", got, undecided)
			}
		})
	}
}

// Nothing a repository writes is read as "not known" or as "known": the
// marker the reader before the stages kept inside strings is a text like
// any other now, and what is not known is never a text.
func TestNoTextARepositoryWritesIsAMarker(t *testing.T) {
	for _, text := range []string{"profile-not-determined", "value-not-read", "}"} {
		pom := `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><properties><v>` + text + `</v></properties>` +
			`<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>${v}</version></dependency></dependencies></project>`
		root := writeTree(t, map[string]string{"pom.xml": pom, ".mvn/maven.config": "-Dother=" + text + "\n"})
		if got := secRead(t, root, "pom.xml"); got != "g:m="+text+"|" {
			t.Errorf("a version that is the text %q: rows %q; want the text, and no reason", text, got)
		}
	}
	// A text that still holds "${" is never stored as a version
	// (mvnNeverStoreAReference), whatever wrote it.
	for _, text := range []string{"${}", "$" + "{"} {
		pom := `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><properties><v>` + text + `</v></properties>` +
			`<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>${v}</version></dependency></dependencies></project>`
		root := writeTree(t, map[string]string{"pom.xml": pom})
		if got := secRead(t, root, "pom.xml"); got != "g:m=|"+model.VersionReasonValueNotRead {
			t.Errorf("a version that is the text %q: rows %q; want it withheld with value_not_read", text, got)
		}
	}
}
