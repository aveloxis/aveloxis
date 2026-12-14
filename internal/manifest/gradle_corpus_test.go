// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// The Gradle corpus: trees with the answer Gradle 9.9.1 gave for each
// dependency compared, as data (testdata/gradle_corpus/<source>/NNN.json),
// judged in every run of the package without Gradle. The sources are kept
// apart: s1-builder (the harness table of the reader fix that was not
// applied, readerfix3), r1-12c, r2-12d and r3-12e (three independent
// reviewers, summary/reader-corpus/review-12*). A third of each reviewer's
// cases is NOT here: it was set aside before any answer was recorded (by
// name order, every third) and is judged at the end of the restructure.
//
// Gradle's answer is what the build DECLARES (mode "declared": every
// declaration's version, listed after every project and its afterEvaluate
// have run) or, for lock state, what it RESOLVES (mode "resolved"). Every
// directory of the tree with a settings file of its own, and the start
// directory a case names, is run as a build; a subject's project is the one
// whose build file is the subject's manifest; a manifest no build evaluates
// is "(not in the build)".
//
// gradle_corpus_known.tsv lists every subject whose reader answer is not
// Gradle's, with its class: the run is red when an answer changes either
// way, so a fix removes its line and a regression adds one.

type gcSubject struct {
	Manifest string `json:"manifest"`
	Module   string `json:"module"`
	Dep      string `json:"dep"`
	Mode     string `json:"mode"`
	Tool     string `json:"tool"`
}

type gcCase struct {
	Source string            `json:"source"`
	Index  int               `json:"index"`
	Name   string            `json:"name"`
	Files  map[string]string `json:"files"`
	// Links are symbolic links of the tree, path to target (review 46).
	Links map[string]string `json:"links,omitempty"`
	// Hard are hard links, path to the file it names; SameTime gives every
	// file one modification time (review 52: identity by file).
	Hard     map[string]string `json:"hard,omitempty"`
	SameTime bool              `json:"same_mtime,omitempty"`
	// Needs is the file-system property the recording's answer depends on
	// (gcNeeds: names compared without case, or with it; an empty link
	// target allowed). Where the temporary file system lacks it, the case's
	// subtest skips and says so (review 55: a probe of the file system, not
	// the OS name; a case-sensitive APFS volume skips honestly too).
	Needs    string      `json:"needs,omitempty"`
	In       string      `json:"in,omitempty"`
	Subjects []gcSubject `json:"subjects"`
	Gradle   string      `json:"gradle"`
	ToolNote string      `json:"tool_note,omitempty"`
}

const gcDir = "testdata/gradle_corpus"
const gcKnown = "testdata/gradle_corpus_known.tsv"

const gcInit = `gradle.projectsEvaluated {
    gradle.rootProject.allprojects { p ->
        p.configurations.each { c ->
            c.dependencies.each { d ->
                println "GC-DECLARED|${p.buildTreePath}|${c.name}|${d.group}|${d.name}|${d.version}|END"
            }
        }
    }
}
allprojects { p ->
    p.afterEvaluate {
        println "GC-PROJECT|${p.buildTreePath}|${p.path}|${p.buildFile.canonicalPath}"
    }
}
`

func loadGradleCorpus(t *testing.T) []gcCase {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(gcDir, "*", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	var out []gcCase
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var c gcCase
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out = append(out, c)
	}
	return out
}

// gcWriteTree writes a case's tree, its links too.
func gcWriteTree(t *testing.T, c gcCase) string {
	t.Helper()
	root := writeToolTree(t, c.Files, nil)
	for l, target := range c.Links {
		p := filepath.Join(root, filepath.FromSlash(l))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
	}
	for dst, src := range c.Hard {
		p := filepath.Join(root, filepath.FromSlash(dst))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(p)
		if err := os.Link(filepath.Join(root, filepath.FromSlash(src)), p); err != nil {
			t.Fatal(err)
		}
	}
	if c.SameTime {
		fixed := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
		for f := range c.Files {
			if err := os.Chtimes(filepath.Join(root, filepath.FromSlash(f)), fixed, fixed); err != nil {
				t.Fatal(err)
			}
		}
	}
	return root
}

// gcRun runs Gradle over one tree as the header says and answers each
// subject.
func gcRun(t *testing.T, c gcCase, userHome, initPath string) ([]string, string) {
	root := gcWriteTree(t, c)
	runs := []string{"."}
	for p := range c.Files {
		b, d := path.Base(p), path.Dir(p)
		if (b == "settings.gradle" || b == "settings.gradle.kts") && d != "." && !strings.HasPrefix(p, "buildSrc/") && !strings.Contains(p, "/buildSrc/") {
			runs = append(runs, d)
		}
	}
	if c.In != "" && c.In != "." {
		runs = append(runs, c.In)
	}
	sort.Strings(runs[1:])
	// A project is known by its run, its build (the build tree path less
	// the project's own path: "" for the run's root build, ":tool" for an
	// included build) and its path inside that build; a subject's module is
	// a path inside the build of the subject's manifest.
	type proj struct {
		run, build, path string
		declared         map[string][]string
	}
	byFile := map[string]*proj{}
	byPath := map[string]*proj{}
	var notes []string
	rootFailed := false
	failedRun := map[string]bool{}
	seenRun := map[string]bool{}
	for _, run := range runs {
		if seenRun[run] {
			continue
		}
		seenRun[run] = true
		dir := filepath.Join(root, filepath.FromSlash(run))
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		out, err := runBuildTool(t, dir, []string{"GRADLE_USER_HOME=" + userHome},
			"gradle", "--offline", "--no-daemon", "--quiet", "--init-script", initPath, "help")
		if err != nil {
			if run == "." {
				rootFailed = true
			}
			failedRun[run] = true
			notes = append(notes, "run "+run+" failed")
		}
		for _, line := range strings.Split(out, "\n") {
			f := strings.Split(strings.TrimSpace(line), "|")
			switch f[0] {
			case "GC-PROJECT":
				if len(f) != 4 {
					continue
				}
				rel, rerr := filepath.Rel(root, f[3])
				if rerr != nil {
					continue
				}
				rel = filepath.ToSlash(rel)
				build := strings.TrimSuffix(f[1], f[2])
				if f[2] == ":" {
					build = strings.TrimSuffix(f[1], ":")
				}
				p := byPath[run+"|"+f[1]]
				if p == nil {
					p = &proj{run: run, build: build, path: f[2], declared: map[string][]string{}}
					byPath[run+"|"+f[1]] = p
					byPath[run+"|build|"+build+"|"+f[2]] = p
				}
				if byFile[rel] == nil {
					byFile[rel] = p
				}
			case "GC-DECLARED":
				if len(f) != 7 {
					continue
				}
				p := byPath[run+"|"+f[1]]
				if p == nil {
					continue
				}
				v := f[5]
				if v == "null" {
					v = answerNoVersion
				}
				p.declared[f[3]+":"+f[4]] = append(p.declared[f[3]+":"+f[4]], v)
			}
		}
	}
	answers := make([]string, len(c.Subjects))
	for i, s := range c.Subjects {
		x := byFile[s.Manifest]
		switch {
		case x == nil && rootFailed:
			answers[i] = "(build failed)"
			continue
		case x == nil:
			answers[i] = answerNotInBuild
			continue
		case failedRun[x.run]:
			// The build that evaluates the file failed: what it printed
			// before failing is not its answer.
			answers[i] = "(build failed)"
			continue
		}
		p := x
		if s.Module != "" && s.Module != x.path {
			// A module that is another project of the same build (a root
			// file declaring for :app); a module name of the reviewer's
			// that is not a project path is taken as the file's own.
			if q := byPath[x.run+"|build|"+x.build+"|"+s.Module]; q != nil {
				p = q
			}
		}
		vs := append([]string(nil), p.declared[s.Dep]...)
		if len(vs) == 0 {
			answers[i] = answerNoRow
			continue
		}
		sort.Strings(vs)
		answers[i] = strings.Join(vs, answerRowSeparator)
	}
	return answers, strings.Join(notes, "; ")
}

// TestRecordTheGradleCorpus writes the corpus from a list of trees
// (AVELOXIS_GRADLE_CORPUS_FROM: {source: [cases]}) or re-records the stored
// one (AVELOXIS_GRADLE_CORPUS_FROM=testdata), with the installed Gradle.
func TestRecordTheGradleCorpus(t *testing.T) {
	from := os.Getenv("AVELOXIS_GRADLE_CORPUS_FROM")
	if from == "" {
		t.Skip("recording the Gradle corpus: set AVELOXIS_GRADLE_CORPUS_FROM (and AVELOXIS_TEST_BUILD_TOOLS=1)")
	}
	requireBuildTool(t, "gradle")
	userHome := toolDir(t, "AVELOXIS_TEST_GRADLE_HOME")
	initPath := filepath.Join(t.TempDir(), "gc.init.gradle")
	if err := os.WriteFile(initPath, []byte(gcInit), 0o600); err != nil {
		t.Fatal(err)
	}
	ver, _ := runBuildTool(t, t.TempDir(), []string{"GRADLE_USER_HOME=" + userHome}, "gradle", "--version")
	gradleVersion := ""
	for _, l := range strings.Split(ver, "\n") {
		if strings.HasPrefix(l, "Gradle ") {
			gradleVersion = strings.TrimSpace(l)
		}
	}
	var cases []gcCase
	if from == "testdata" {
		cases = loadGradleCorpus(t)
	} else {
		raw, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		var bySource map[string][]struct {
			Name     string            `json:"name"`
			Files    map[string]string `json:"files"`
			In       string            `json:"in"`
			Subjects []gcSubject       `json:"subjects"`
		}
		if err := json.Unmarshal(raw, &bySource); err != nil {
			t.Fatal(err)
		}
		srcs := make([]string, 0, len(bySource))
		for s := range bySource {
			srcs = append(srcs, s)
		}
		sort.Strings(srcs)
		only := os.Getenv("AVELOXIS_GRADLE_CORPUS_SOURCES")
		for _, src := range srcs {
			if only != "" && !strings.Contains(only, src) {
				continue
			}
			for i, c := range bySource[src] {
				subs := c.Subjects
				for k := range subs {
					subs[k].Mode = "declared"
				}
				cases = append(cases, gcCase{Source: src, Index: i, Name: c.Name, Files: c.Files, In: c.In, Subjects: subs})
			}
		}
	}
	for _, c := range cases {
		answers, note := gcRun(t, c, userHome, initPath)
		for i := range c.Subjects {
			c.Subjects[i].Tool = answers[i]
		}
		c.Gradle, c.ToolNote = gradleVersion, note
		dir := filepath.Join(gcDir, c.Source)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		data, err := json.MarshalIndent(c, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%03d.json", c.Index)), append(data, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s/%03d %s: %q %s", c.Source, c.Index, c.Name, answers, note)
	}
}

// gcClass is one subject's judgement: right (the reader's answer is
// Gradle's, or Gradle's build has no such file and the reader stores no
// version for it), tool-refused, or the harness's class of the difference.
func gcClass(tool, reader string) string {
	switch {
	case strings.HasPrefix(tool, "(build failed)"):
		return "tool-refused"
	case tool == reader:
		return "right"
	case tool == answerNotInBuild && classOfDifference(tool, reader) != classWrong:
		return "right"
	}
	return classOfDifference(tool, reader)
}

type gcKnownEntry struct{ class, reader string }

func readGradleCorpusKnown(t *testing.T) map[string]gcKnownEntry {
	t.Helper()
	f, err := os.Open(gcKnown)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := map[string]gcKnownEntry{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 6 {
			t.Fatalf("%s: a line without its six fields: %q", gcKnown, line)
		}
		key := f[0] + "\t" + f[1] + "\t" + f[2]
		if _, dup := out[key]; dup {
			t.Fatalf("%s: listed twice: %q", gcKnown, key)
		}
		out[key] = gcKnownEntry{class: f[3], reader: f[5]}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestTheGradleCorpusAnswersAsGradleDid judges every corpus subject. With
// AVELOXIS_GRADLE_CORPUS_KNOWN_OUT=<file> it writes the known list the run
// would accept instead of judging (to be reviewed line by line).
func TestTheGradleCorpusAnswersAsGradleDid(t *testing.T) {
	cases := loadGradleCorpus(t)
	if len(cases) == 0 {
		t.Fatal("the Gradle corpus is empty")
	}
	writeOut := os.Getenv("AVELOXIS_GRADLE_CORPUS_KNOWN_OUT")
	var known map[string]gcKnownEntry
	if writeOut == "" {
		known = readGradleCorpusKnown(t)
	}
	met := map[string]bool{}
	tally := map[string]map[string]int{}
	var lines []string
	judge := func(t *testing.T, c gcCase) {
		root := gcWriteTree(t, c)
		keys := gcSubjectKeys(c)
		for i, s := range c.Subjects {
			reader := gcReaderAnswer(t, root, s)
			class := gcClass(s.Tool, reader)
			if tally[c.Source] == nil {
				tally[c.Source] = map[string]int{}
			}
			tally[c.Source][class]++
			key := keys[i]
			if class == "right" {
				if e, listed := known[key]; listed && writeOut == "" {
					t.Errorf("%s (%s): now right (%q); delete its line (was %s)", key, c.Name, reader, e.class)
					met[key] = true
				}
				continue
			}
			lines = append(lines, strings.Join([]string{key, class, s.Tool, reader}, "\t"))
			if writeOut != "" {
				continue
			}
			e, listed := known[key]
			met[key] = true
			switch {
			case !listed:
				t.Errorf("%s (%s): gradle %q, reader %q (%s): not listed in %s", key, c.Name, s.Tool, reader, class, gcKnown)
			case e.class != class || e.reader != reader:
				t.Errorf("%s (%s): gradle %q, reader %q (%s); listed as %s %q", key, c.Name, s.Tool, reader, class, e.class, e.reader)
			}
		}
	}
	// The listed rows of a case this file system cannot judge stay listed,
	// and are kept when the list is written again (review 55: a list
	// written on Linux dropped E03's row).
	var listed map[string]gcKnownEntry
	keep := func(c gcCase) {
		if listed == nil {
			listed = readGradleCorpusKnown(t)
		}
		keys := gcSubjectKeys(c)
		for i, s := range c.Subjects {
			key := keys[i]
			if e, ok := listed[key]; ok {
				met[key] = true
				lines = append(lines, strings.Join([]string{key, e.class, s.Tool, e.reader}, "\t"))
			}
		}
	}
	for _, c := range cases {
		if c.Needs == "" {
			judge(t, c)
			continue
		}
		has, why := gcHas(t, c.Needs)
		t.Run(fmt.Sprintf("%s_%03d", c.Source, c.Index), func(t *testing.T) {
			if has {
				judge(t, c)
				return
			}
			keep(c)
			switch c.Needs {
			case gcNeedCaseSensitive:
				t.Skipf("only on a case-sensitive file system: %s (%s; recorded on a case-sensitive volume)", c.Name, why)
			case gcNeedCaseInsensitive:
				t.Skipf("only on a case-insensitive file system: %s (%s; recorded on darwin's default volume)", c.Name, why)
			}
			t.Skipf("only on darwin: %s (%s; darwin's default volumes have it)", c.Name, why)
		})
	}
	for src, m := range tally {
		t.Logf("gradle corpus %s: %v", src, m)
	}
	if writeOut != "" {
		sort.Strings(lines)
		body := "# source/index\tmanifest\tdep\tclass\tgradle\treader (TestTheGradleCorpusAnswersAsGradleDid)\n" + strings.Join(lines, "\n") + "\n"
		if err := os.WriteFile(writeOut, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	for key := range known {
		if !met[key] {
			t.Errorf("%s: listed in %s and matches no subject", key, gcKnown)
		}
	}
}

// gcReaderAnswer is readerAnswer, except where Gradle itself failed on the
// build: there the reader refusing the build too is an answer (it is
// judged tool-refused either way), not a defect of the run (review 54's
// N15: an alias Gradle refuses).
func gcReaderAnswer(t *testing.T, root string, s gcSubject) string {
	t.Helper()
	if strings.HasPrefix(s.Tool, "(build failed)") {
		d := NewWalk(root, nil).Read(filepath.Join(root, filepath.FromSlash(s.Manifest)), Options{})
		if d.Claimed && d.Failure != nil {
			return answerWithheldPrefix + "file_unread"
		}
	}
	return readerAnswer(t, root, toolSubject{manifest: s.Manifest, module: s.Module, dep: s.Dep})
}

// The file-system properties a corpus case's answer may depend on (gcCase.Needs).
// gcSubjectKeys is the known list's key of each subject of c, in order:
// one case may compare a dependency of one file for several projects
// (review 46: a root file's allprojects block), so a repeated manifest and
// dependency takes a "#n" suffix. judge and keep both use it (review 56, L3).
func gcSubjectKeys(c gcCase) []string {
	seen := map[string]int{}
	keys := make([]string, len(c.Subjects))
	for i, s := range c.Subjects {
		dep := s.Dep
		if n := seen[s.Manifest+"\x00"+s.Dep]; n > 0 {
			dep = fmt.Sprintf("%s#%d", s.Dep, n+1)
		}
		seen[s.Manifest+"\x00"+s.Dep]++
		keys[i] = fmt.Sprintf("%s/%03d\t%s\t%s", c.Source, c.Index, s.Manifest, dep)
	}
	return keys
}

const (
	gcNeedCaseInsensitive = "case-insensitive names"
	gcNeedCaseSensitive   = "case-sensitive names"
	gcNeedEmptyLink       = "empty link targets"
)

// gcHas probes the temporary file system for a property: it creates "a"
// and looks for "A"; it makes a link with an empty target. The answer and
// what was seen.
func gcHas(t *testing.T, need string) (bool, string) {
	t.Helper()
	dir := t.TempDir()
	switch need {
	case gcNeedCaseInsensitive, gcNeedCaseSensitive:
		if err := os.WriteFile(filepath.Join(dir, "a"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := os.Lstat(filepath.Join(dir, "A"))
		insensitive := err == nil
		seen := "this file system compares names with case"
		if insensitive {
			seen = "this file system compares names without case"
		}
		return insensitive == (need == gcNeedCaseInsensitive), seen
	case gcNeedEmptyLink:
		if err := os.Symlink("", filepath.Join(dir, "x")); err != nil {
			return false, "this file system refuses a link with an empty target: " + err.Error()
		}
		return true, "this file system allows a link with an empty target"
	}
	t.Fatalf("a corpus case needs %q, which no probe answers", need)
	return false, ""
}
