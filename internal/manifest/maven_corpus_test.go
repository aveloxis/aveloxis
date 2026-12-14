// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The Maven corpus: trees with the answer the installed Maven gave for each
// dependency compared, as data (testdata/maven_corpus/<source>/NNN.json).
// The sources are kept apart: s1-builder (the table of the reader fix that
// was not applied), r1-12c, r2-12d and r3-12e (three independent reviewers),
// p-builder (the probes the stages were designed from). A third of each
// reviewer's cases is NOT here: it was set aside before any was read and is
// given to this test by AVELOXIS_TEST_MAVEN_HELDOUT.

// corpusSubject is one dependency of one pom, with Maven's answer.
type corpusSubject struct {
	Manifest string `json:"manifest"`
	Module   string `json:"module"`
	Dep      string `json:"dep"`
	Tool     string `json:"tool"`
}

// corpusCase is one tree.
type corpusCase struct {
	Source   string            `json:"source"`
	Index    int               `json:"index"`
	Name     string            `json:"name"`
	Files    map[string]string `json:"files"`
	In       string            `json:"in"`
	Remote   string            `json:"remote"`
	Subjects []corpusSubject   `json:"subjects"`
	ToolNote string            `json:"tool_note"`
}

// corpusRefused is the tool's answer for a tree Maven does not build: there
// is no model to compare with, and such subjects are tallied apart.
const corpusRefused = "(build refused)"

func loadCorpus(t *testing.T, dir string) []corpusCase {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	var out []corpusCase
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var c corpusCase
		if err := json.Unmarshal(raw, &c); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out = append(out, c)
	}
	return out
}

// corpusSource serves the poms of a directory laid out as a Maven
// repository, as extracts of one shape: "new" with the pom as written, any
// other name as an extract stored before the stages (no Raw).
type corpusSource struct{ repo, form string }

func (s corpusSource) RemotePom(group, artifact, version string, _ []string) (*RemotePom, RemoteOutcome) {
	p := filepath.Join(s.repo, filepath.FromSlash(strings.ReplaceAll(group, ".", "/")), artifact, version, artifact+"-"+version+".pom")
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, RemoteNotFound
	}
	pom, err := ParseRemotePom(string(data))
	if err != nil {
		return nil, RemoteFailed
	}
	if s.form != "new" && s.form != "tree" {
		pom.Raw = nil
		for i := range pom.Managed {
			pom.Managed[i].Type, pom.Managed[i].Classifier = "", ""
		}
	}
	return pom, RemoteFound
}

func writeCorpusTree(t *testing.T, c corpusCase) string {
	t.Helper()
	root := t.TempDir()
	if r, err := filepath.EvalSymlinks(root); err == nil {
		root = r
	}
	for rel, body := range c.Files {
		if rel == "build.gradle" && body == "" {
			continue
		}
		p := filepath.Join(root, filepath.FromSlash(rel))
		if strings.HasSuffix(rel, "/") {
			// A directory and nothing in it.
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		// @TREE@ is the tree's own directory, where a case names a place in
		// it by an absolute path (a repository's file:// address).
		if err := os.WriteFile(p, []byte(strings.ReplaceAll(body, "@TREE@", root)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// corpusAnswer is what one reader says of one subject, in the harness's
// words; a panic or a failure of the reader is said as that.
func corpusAnswer(root string, c corpusCase, s corpusSubject) (out string) {
	defer func() {
		if r := recover(); r != nil {
			out = fmt.Sprintf("PANIC: %v", r)
		}
	}()
	w := NewWalk(root, nil)
	switch c.Remote {
	case "":
	case "tree":
		w.SetPomSource(corpusSource{repo: filepath.Join(root, "repo"), form: "tree"})
	default:
		w.SetPomSource(corpusSource{repo: os.Getenv("AVELOXIS_TEST_MAVEN_REPO"), form: c.Remote})
	}
	d := w.Read(filepath.Join(root, filepath.FromSlash(s.Manifest)), Options{})
	if !d.Claimed {
		return answerNotRead
	}
	if d.Failure != nil {
		return "FAILURE: " + d.Failure.Error()
	}
	var rows []string
	for _, dep := range d.Deps {
		if dep.ManagedEntry || dep.Name != s.Dep {
			continue
		}
		switch {
		case dep.Version != "":
			rows = append(rows, dep.Version)
		case dep.VersionReason != "":
			rows = append(rows, answerWithheldPrefix+dep.VersionReason)
		default:
			rows = append(rows, answerNoVersion)
		}
	}
	if len(rows) == 0 {
		return answerNoRow
	}
	sort.Strings(rows)
	return strings.Join(rows, answerRowSeparator)
}

// corpusVerdict is how a reader's answer stands against the tool's: right,
// withheld (no version, with a reason) or wrong.
func corpusVerdict(tool, reader string) string {
	if tool == reader {
		return "right"
	}
	// A tree Maven builds with no version for the dependency and the reader
	// with none either, with or without a reason, agree.
	if classOfDifference(tool, reader) == classWithheld {
		return "withheld"
	}
	return "wrong"
}

// corpusBefore are the answers of the reader BEFORE the stages (0.29.28x),
// recorded once from that code: "source<TAB>index<TAB>manifest dep" to its
// answer. They never change; they are what "no answer was lost" is judged
// against.
func corpusBefore(t *testing.T, file string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		f := strings.Split(line, "\t")
		if len(f) != 4 {
			t.Fatalf("%s: a line of %d fields: %q", file, len(f), line)
		}
		out[f[0]+"\t"+f[1]+"\t"+f[2]] = f[3]
	}
	return out
}

// corpusDifference is one subject of the corpus the reader does not answer
// as the tool does, and why that is the answer it should give.
type corpusDifference struct {
	reader string
	why    string
}

// The reasons a subject is listed for.
const (
	whyMachine       = "the answer is the building machine's (its JDK, its operating system, its environment, a JVM property only some JVMs set): withheld, or, for the declaration of a profile that may not be part of the build, the row the inventory keeps for it"
	whyTwoRows       = "the inventory keeps the pom's own declaration beside the declaration of the profile that takes its place, withheld with profile_managed (0.29.215); Maven's model has the one"
	whyRoster        = "a module pom that is not named pom.xml is not a manifest the roster claims: no reader of this package is asked"
	whyRefused       = "Maven refuses this build (a version is missing after its own injection); the rows are the ones stored before the stages"
	whyOtherBuild    = "the tool was started IN a module that has a .mvn of its own; the reader answers for the build started at the root, which does not read it"
	whyAbsolute      = "a <file> activator with an absolute path names a place on the building machine: never looked at"
	whyOffProfileRow = "the declaration of a default profile that another profile switches off is a row of its own, valued as if its profile were on (the inventory's rule, Q9); Maven's model has the pom's own alone"
	whyField         = "a field of the model this reader does not read (an url, which Maven also inherits with the artifactId appended): the version written with it is not stored (mvnNeverStoreAReference)"
	whyInherited     = "a dependency the module inherits from its parent is the parent's row (the inventory's rule: a pom's own declarations are its rows); Maven's model of the module has it"
	whyTwoBuilds     = "builds started at two root poms list the module, each with its own .mvn, and give it different values: which build is started is not known, and what they disagree on is withheld"
	whyOptionsLink   = "an options file the build's jvm.config names through a symbolic link is not looked at (cloneEntry): the JVM's properties are not known, and the version is one of them"
	whyPatternValue  = "a pattern in the value of -cp is expanded by the shell against the start directory: more than one match makes the next word the class the JVM runs, and the JVM may refuse; not modelled"
	whyArgFile       = "an @argfile in jvm.config reads options from a file of the building machine's working directory: not modelled, and the context is not read"
	whySettingsFile  = "the build names a settings file (-s, -gs), which this reader does not read (review 41, the coordinator's decision: rounds 37 to 41 each stored versions Maven does not give while modelling one): what its command line says is withheld"
	whyShell         = "the build's jvm.config holds a backslash, which the mvn script's echo reads as an escape on some machines' /bin/sh and not on others: from that word on the command line is the machine's, and what rests on it is withheld (review 23, H1)"
)

// corpusLostOnThisMachine are the listed rows whose Maven answer the reader
// before the stages gave and this one withholds, because it is the building
// machine's: za10 of review 21 (a -P beside a default profile with a <jdk>
// activator: on only where the JDK range holds). Each is named; the count
// is asserted.
//
// And j13 of review 20 (review 23, H1): a jvm.config whose backslash this
// machine's /bin/sh reads as an escape and bash elsewhere does not; from
// the backslash on the command line is the machine's shell's.
var corpusLostOnThisMachine = map[string]bool{"r8-21/002 pom.xml g:m": true, "r7-20/042 pom.xml g:m": true,
	// Review 41: builds that name a settings file are not read.
	"p-builder/133 pom.xml g:m":     true,
	"p-builder/137 pom.xml g:m":     true,
	"p-builder/140 pom.xml g:m":     true,
	"p-builder/141 pom.xml g:m":     true,
	"p-builder/154 pom.xml g:m":     true,
	"p-builder/158 pom.xml g:m":     true,
	"p-builder/211 pom.xml g:m":     true,
	"p-builder/212 pom.xml g:m":     true,
	"p-builder/243 app/pom.xml g:m": true,
	"p-builder/244 app/pom.xml g:m": true,
	"p-builder/246 app/pom.xml g:m": true,
	"p-builder/249 app/pom.xml g:m": true,
	"p-builder/251 app/pom.xml g:m": true,
	"p-builder/252 app/pom.xml g:m": true,
	"p-builder/271 pom.xml g:m":     true,
	"r10-40/010 m2/pom.xml g:d2":    true,
	"r10-40/013 m2/pom.xml g:d2":    true,
	"r10-40/020 m2/pom.xml g:d2":    true,
	"r10-40/021 m1/pom.xml g:d1":    true,
	"r10-40/021 m2/pom.xml g:d2":    true,
	"r10-40/023 m2/pom.xml g:d2":    true,
	"r10-40/024 m2/pom.xml g:d2":    true,
	"r10-40/025 m2/pom.xml g:d2":    true,
	"r10-40/026 m1/pom.xml g:d1":    true,
	"r10-40/027 m2/pom.xml g:d2":    true,
	"r10-40/028 m2/pom.xml g:d2":    true,
	"r10-40/029 m2/pom.xml g:d2":    true,
	"r10-40/035 m2/pom.xml g:d2":    true,
	"r10-40/036 m2/pom.xml g:d2":    true,
	"r10-40/040 m2/pom.xml g:d2":    true,
	"r10-40/045 m2/pom.xml g:d2":    true,
	"r10-40/046 m1/pom.xml g:d1":    true,
	"r10-40/047 m2/pom.xml g:d2":    true,
	"r10-40/048 m1/pom.xml g:d1":    true,
	"r10-40/049 m2/pom.xml g:d2":    true,
	"r10-40/054 m1/pom.xml g:d1":    true,
	"r10-40/058 m2/pom.xml g:d2":    true,
	"r10-40/059 m2/pom.xml g:d2":    true,
	"r10-40/061 m2/pom.xml g:d2":    true,
	"r10-40/072 n004/pom.xml g:d2":  true,
	"r10-40/075 n004/pom.xml g:d2":  true,
	"r10-40/082 n004/pom.xml g:d2":  true,
	"r10-40/083 n004/pom.xml g:d2":  true,
	"r10-40/083 n005/pom.xml g:d1":  true,
	"r10-40/085 n004/pom.xml g:d2":  true,
	"r10-40/086 n004/pom.xml g:d2":  true,
	"r10-40/087 n004/pom.xml g:d2":  true,
	"r10-40/088 n005/pom.xml g:d1":  true,
	"r10-40/089 n004/pom.xml g:d2":  true,
	"r10-40/090 n004/pom.xml g:d2":  true,
	"r10-40/091 n004/pom.xml g:d2":  true,
	"r10-40/097 n004/pom.xml g:d2":  true,
	"r10-40/098 n004/pom.xml g:d2":  true,
	"r10-40/102 n004/pom.xml g:d2":  true,
	"r10-40/107 n002/pom.xml g:d2":  true,
	"r10-40/108 n003/pom.xml g:d1":  true,
	"r10-40/109 n002/pom.xml g:d2":  true,
	"r10-40/110 n003/pom.xml g:d1":  true,
	"r10-40/111 n002/pom.xml g:d2":  true,
	"r10-40/116 n003/pom.xml g:d1":  true,
	"r10-40/120 n004/pom.xml g:d2":  true,
	"r10-40/121 n004/pom.xml g:d2":  true,
	"r10-40/123 n003/pom.xml g:d2":  true,
	"r10-40/130 m2/pom.xml g:d2":    true,
	"r10-40/131 m2/pom.xml g:d2":    true,
	"r10-40/132 m2/pom.xml g:d2":    true,
	"r10-40/139 n004/pom.xml g:d2":  true,
	"r10-40/140 n004/pom.xml g:d2":  true,
	"r10-40/141 n004/pom.xml g:d2":  true,
	"r10-40/146 m2/pom.xml g:d2":    true,
	"r10-40/151 n004/pom.xml g:d2":  true,
	"r3-12e/037 pom.xml g:m":        true,
	"r4-15a/070 app/pom.xml g:m":    true,
	"r4-15a/074 app/pom.xml g:m":    true,
	"r4-15a/076 app/pom.xml g:m":    true,
	"r4-15a/218 app/pom.xml g:m":    true,
	"r5-16/062 pom.xml g:m":         true,
	"r7-20/010 pom.xml g:m":         true,
	"r7-20/011 pom.xml g:m":         true,
	"r9-39/003 m2/pom.xml g:d2":     true,
	"r9-39/010 m1/pom.xml g:d1":     true,
	"r9-39/015 m1/pom.xml g:d1":     true,
	"r9-39/019 m1/pom.xml g:d1":     true,
	"r9-39/020 m2/pom.xml g:d2":     true,
	"r9-39/032 m2/pom.xml g:d2":     true,
	"r9-39/033 m2/pom.xml g:d2":     true,
	"r9-39/034 m2/pom.xml g:d2":     true,
	"r9-39/035 m2/pom.xml g:d2":     true,
	"r9-39/036 m2/pom.xml g:d2":     true,
	"r9-39/042 m2/pom.xml g:d2":     true,
	"r9-39/044 m2/pom.xml g:d2":     true,
	"r9-39/050 m1/pom.xml g:d1":     true,
	"r9-39/050 m2/pom.xml g:d2":     true,
	"r9-39/062 n002/pom.xml g:d2":   true,
	"r9-39/069 n003/pom.xml g:d1":   true,
	"r9-39/074 n003/pom.xml g:d1":   true,
	"r9-39/078 n003/pom.xml g:d1":   true,
	"r9-39/079 n002/pom.xml g:d2":   true,
	"r9-39/091 n004/pom.xml g:d2":   true,
	"r9-39/092 n004/pom.xml g:d2":   true,
	"r9-39/093 n004/pom.xml g:d2":   true,
	"r9-39/094 n004/pom.xml g:d2":   true,
	"r9-39/095 n004/pom.xml g:d2":   true,
	"r9-39/101 n004/pom.xml g:d2":   true,
	"r9-39/103 n004/pom.xml g:d2":   true,
	"r9-39/109 n004/pom.xml g:d2":   true,
	"r9-39/109 n005/pom.xml g:d1":   true,
}

// corpusLostHere counts the rows of corpusLostOnThisMachine met in a run.
var corpusLostHere int

// corpusKnownDifferences lists them: "source/index manifest dep". A subject
// that is not listed must be answered as the tool answers it; a listed one
// must be answered exactly as listed, and must differ.
var corpusKnownDifferences = map[string]corpusDifference{
	// Review 41: builds that name a settings file are not read.
	"p-builder/133 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/134 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/135 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/136 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/137 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/138 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/139 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/140 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/141 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/142 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/143 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/146 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/147 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/148 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/149 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/152 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/153 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/154 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/155 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/156 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/157 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/158 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/210 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/211 pom.xml g:m":              {"withheld:profile_not_determined", whySettingsFile},
	"p-builder/212 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/213 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/214 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/215 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/243 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/244 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/245 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/246 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/247 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/248 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/249 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/250 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/251 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/252 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/269 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/270 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"p-builder/271 pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"r10-40/000 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/000 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/001 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/001 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/002 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/002 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/003 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/003 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/004 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/004 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/005 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/005 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/006 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/006 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/007 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/007 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/008 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/008 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/009 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/009 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/010 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/010 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/011 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/011 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/012 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/012 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/013 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/013 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/014 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/014 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/015 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/015 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/016 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/016 z/pom.xml g:dz":              {"withheld:value_not_read", whySettingsFile},
	"r10-40/017 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/017 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/018 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/019 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/019 z/pom.xml g:dz":              {"withheld:value_not_read", whySettingsFile},
	"r10-40/020 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/020 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/021 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/021 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/022 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/022 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/023 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/023 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/024 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/024 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/025 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/025 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/026 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/026 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/027 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/027 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/028 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/028 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/029 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/029 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/030 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/030 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/031 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/031 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/032 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/032 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/033 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/033 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/034 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/034 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/035 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/035 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/036 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/036 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/037 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/037 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/038 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/038 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/039 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/039 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/040 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/040 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/041 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/041 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/042 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/042 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/043 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/043 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/044 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/044 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/045 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/045 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/046 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/046 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/047 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/047 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/048 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/048 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/049 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/049 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/050 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/050 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/051 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/051 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/052 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/052 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/053 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/053 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/054 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/054 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/055 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/055 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/056 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/056 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/057 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/057 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/058 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/058 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/059 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/059 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/060 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/060 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/061 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/061 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/062 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/062 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/063 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/063 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/064 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/064 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/065 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/065 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/066 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/066 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/067 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/067 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/068 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/068 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/069 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/069 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/070 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/070 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/071 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/071 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/072 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/072 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/073 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/073 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/074 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/074 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/075 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/075 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/076 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/076 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/077 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/077 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/078 n000/pom.xml g:dz":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/078 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/079 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/079 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/080 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/081 n000/pom.xml g:dz":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/081 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/082 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/082 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/083 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/083 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/084 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/084 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/085 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/085 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/086 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/086 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/087 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/087 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/088 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/088 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/089 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/089 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/090 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/090 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/091 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/091 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/092 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/092 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/093 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/093 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/094 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/094 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/095 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/095 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/096 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/096 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/097 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/097 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/098 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/098 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/099 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/099 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/100 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/100 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/101 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/101 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/102 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/102 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/103 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/103 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/104 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/104 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/105 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/105 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/106 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/106 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/107 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/107 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/108 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/108 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/109 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/109 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/110 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/110 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/111 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/111 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/112 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/112 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/113 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/113 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/114 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/114 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/115 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/115 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/116 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/116 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/117 n002/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/117 n003/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/118 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/118 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/119 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/119 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/120 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/120 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/121 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/121 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/122 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/122 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/123 n003/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/123 n004/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/124 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/124 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/125 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/125 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/126 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/126 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/127 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/127 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/128 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/128 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/129 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/129 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/130 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/130 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/131 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/131 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/132 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/132 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/133 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/133 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/134 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/134 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/135 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/135 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/136 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/136 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/137 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/137 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/138 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/138 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/139 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/139 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/140 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/140 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/141 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/141 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/142 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/142 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/143 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/143 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/144 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/144 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/145 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/145 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/146 m1/pom.xml g:d1":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/146 m2/pom.xml g:d2":             {"withheld:value_not_read", whySettingsFile},
	"r10-40/147 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/147 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/148 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/148 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/149 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/149 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/150 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/150 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/151 n004/pom.xml g:d2":           {"withheld:value_not_read", whySettingsFile},
	"r10-40/151 n005/pom.xml g:d1":           {"withheld:value_not_read", whySettingsFile},
	"r2-12d/031 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r3-12e/037 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/070 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/072 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/073 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/074 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/075 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/076 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/078 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/080 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/184 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/193 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/194 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/195 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/196 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/197 pom.xml g:m":                 {"withheld:value_not_read", whySettingsFile},
	"r4-15a/218 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r5-16/056 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/062 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/145 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/147 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/161 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/163 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/166 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r6-19/012 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r6-19/031 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r6-19/111 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r7-20/003 app/pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"r7-20/003 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r7-20/004 app/pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"r7-20/004 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r7-20/005 app/pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"r7-20/005 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r7-20/010 app/pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"r7-20/010 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r7-20/011 app/pom.xml g:m":              {"withheld:value_not_read", whySettingsFile},
	"r7-20/011 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r8-21/003 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r9-39/000 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/000 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/001 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/001 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/002 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/002 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/003 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/003 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/004 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/004 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/005 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/005 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/006 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/006 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/007 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/007 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/008 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/008 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/009 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/009 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/010 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/010 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/011 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/011 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/012 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/012 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/013 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/013 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/014 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/014 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/015 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/015 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/016 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/016 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/017 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/017 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/018 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/018 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/019 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/019 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/020 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/020 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/021 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/021 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/022 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/022 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/023 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/023 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/024 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/024 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/025 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/025 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/026 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/026 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/027 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/027 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/028 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/028 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/029 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/029 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/030 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/030 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/031 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/031 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/032 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/032 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/033 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/033 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/034 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/034 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/035 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/035 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/036 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/036 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/037 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/037 z/pom.xml g:dz":               {"withheld:value_not_read", whySettingsFile},
	"r9-39/038 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/038 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/039 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/039 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/040 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/040 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/041 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/041 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/042 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/042 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/043 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/043 z/pom.xml g:dz":               {"withheld:value_not_read", whySettingsFile},
	"r9-39/044 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/044 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/045 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/045 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/046 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/046 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/047 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/047 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/048 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/048 z/pom.xml g:dz":               {"withheld:value_not_read", whySettingsFile},
	"r9-39/049 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/049 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/050 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/050 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/051 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/051 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/052 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/052 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/053 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/053 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/054 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/055 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/055 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/056 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/056 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/057 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/057 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/058 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/058 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/059 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/059 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/060 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/060 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/061 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/061 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/062 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/062 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/063 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/063 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/064 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/064 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/065 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/065 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/066 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/066 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/067 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/067 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/068 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/068 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/069 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/069 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/070 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/070 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/071 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/071 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/072 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/072 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/073 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/073 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/074 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/074 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/075 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/075 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/076 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/076 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/077 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/077 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/078 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/078 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/079 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/079 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/080 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/080 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/081 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/081 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/082 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/082 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/083 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/083 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/084 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/084 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/085 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/085 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/086 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/086 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/087 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/087 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/088 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/088 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/089 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/089 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/090 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/090 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/091 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/091 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/092 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/092 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/093 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/093 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/094 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/094 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/095 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/095 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/096 n000/pom.xml g:dz":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/096 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/097 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/097 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/098 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/098 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/099 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/099 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/100 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/100 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/101 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/101 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/102 n000/pom.xml g:dz":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/102 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/103 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/103 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/104 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/104 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/105 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/105 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/106 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/106 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/107 n000/pom.xml g:dz":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/107 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/108 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/108 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/109 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/109 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/110 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/110 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/111 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/111 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/112 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/112 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/113 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/114 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/114 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/115 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/115 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/116 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/116 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/117 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/117 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/118 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/118 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/119 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/119 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/120 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/120 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/121 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/121 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/122 m1/pom.xml g:d1":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/122 m2/pom.xml g:d2":              {"withheld:value_not_read", whySettingsFile},
	"r9-39/123 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/123 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/124 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/124 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/125 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/125 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/126 n004/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/126 n005/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/127 n002/pom.xml g:d2":            {"withheld:value_not_read", whySettingsFile},
	"r9-39/127 n003/pom.xml g:d1":            {"withheld:value_not_read", whySettingsFile},
	"s1-builder/129 pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"s1-builder/130 pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r6-19/096 pom.xml g:m":                  {"withheld:value_not_read", whyShell},
	"r7-20/038 pom.xml g:m":                  {"withheld:value_not_read", whyShell},
	"r7-20/039 pom.xml g:m":                  {"withheld:value_not_read", whyShell},
	"r7-20/040 pom.xml g:m":                  {"withheld:value_not_read", whyShell},
	"r7-20/042 pom.xml g:m":                  {"withheld:value_not_read", whyShell},
	"r8-21/002 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r8-21/007 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r8-21/008 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r8-21/017 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r7-20/034 pom.xml g:m":                  {"withheld:value_not_read", whyArgFile},
	"r6-19/078 pom.xml g:m":                  {"withheld:value_not_read", whyOptionsLink},
	"r6-19/094 pom.xml g:m":                  {"withheld:value_not_read", whyPatternValue},
	"r6-19/120 a/pom.xml g:w":                {"(not declared)", whyInherited},
	"r6-19/120 b/pom.xml g:w":                {"(not declared)", whyInherited},
	"r5-16/003 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/004 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/005 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/006 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/007 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/008 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/009 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/010 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/011 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/019 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/023 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/026 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/028 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/029 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/030 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/031 pom.xml g:m":                  {"withheld:profile_not_determined", whyMachine},
	"r5-16/162 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/167 pom.xml g:m":                  {"withheld:value_not_read", whySettingsFile},
	"r5-16/180 m/pom.xml g:m":                {"withheld:value_not_read", whyTwoBuilds},
	"p-builder/013 pom.xml g:m":              {"2 + withheld:profile_managed", whyTwoRows},
	"p-builder/195 pom.xml g:m":              {"withheld:profile_not_determined", whyMachine},
	"p-builder/196 pom.xml g:m":              {"withheld:profile_not_determined", whyMachine},
	"p-builder/197 pom.xml g:m":              {"withheld:profile_not_determined", whyMachine},
	"p-builder/198 pom.xml g:m":              {"withheld:profile_not_determined", whyMachine},
	"p-builder/202 pom.xml g:m":              {"withheld:profile_not_determined", whyMachine},
	"p-builder/203 pom.xml g:m":              {"withheld:profile_not_determined", whyMachine},
	"p-builder/253 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"p-builder/254 app/pom.xml g:m":          {"withheld:value_not_read", whySettingsFile},
	"r3-12e/064 app/pom.xml g:m":             {"1.2.3", whyOtherBuild},
	"s1-builder/017 pom.xml g:m":             {"1.2.3 + 2.0", whyOffProfileRow},
	"s1-builder/026 pom.xml g:m":             {"2.0 + withheld:profile_managed", whyTwoRows},
	"s1-builder/029 svc/service-pom.xml g:m": {"(not read as a manifest)", whyRoster},
	"s1-builder/088 pom.xml g:m":             {"(no version) + 2.0", whyRefused},
	"r4-15a/058 app/pom.xml g:m":             {"withheld:profile_not_determined", whyMachine},
	"r4-15a/059 app/pom.xml g:m":             {"withheld:profile_not_determined", whyMachine},
	"r4-15a/079 app/pom.xml g:m":             {"withheld:value_not_read", whySettingsFile},
	"r4-15a/083 pom.xml g:m":                 {"withheld:value_not_read", whyMachine},
	"r4-15a/084 pom.xml g:m":                 {"withheld:value_not_read", whyMachine},
	"r4-15a/087 pom.xml g:m":                 {"withheld:value_not_read", whyMachine},
	"r4-15a/226 pom.xml g:m":                 {"withheld:value_not_read", whyField},
	"r4-15a/233 app/pom.xml g:k":             {"(not declared)", whyInherited},
}

// TestTheMavenReaderAnswersTheCorpusAsMavenDid reads every case of the corpus
// and compares each subject with the answer the installed Maven gave when the
// case was recorded. Every difference is listed with its reason
// (corpusKnownDifferences), and none is a version the tool does not give
// where the reader before the stages gave the tool's.
//
// AVELOXIS_MAVEN_CORPUS_TABLE names a file to write one line per subject to:
// source, case, name, subject, tool, before the stages, now, class.
// AVELOXIS_TEST_MAVEN_HELDOUT names the directory of the cases that were set
// aside, and AVELOXIS_TEST_MAVEN_HELDOUT_BEFORE the answers before the
// stages for them: they are tallied and written, and nothing is asserted of
// them (they are evidence, not a list to fit).
func TestTheMavenReaderAnswersTheCorpusAsMavenDid(t *testing.T) {
	cases := loadCorpus(t, filepath.Join("testdata", "maven_corpus"))
	before := corpusBefore(t, filepath.Join("testdata", "maven_corpus_before_the_stages.tsv"))
	visible := len(cases)
	if held := os.Getenv("AVELOXIS_TEST_MAVEN_HELDOUT"); held != "" {
		for _, c := range loadCorpus(t, held) {
			c.Source += "-heldout"
			cases = append(cases, c)
		}
		for k, v := range corpusBefore(t, os.Getenv("AVELOXIS_TEST_MAVEN_HELDOUT_BEFORE")) {
			f := strings.SplitN(k, "\t", 2)
			before[f[0]+"-heldout\t"+f[1]] = v
		}
	}
	if visible < 400 {
		t.Fatalf("%d cases: the corpus was not read", visible)
	}
	var table strings.Builder
	tally := map[string]map[string]int{}
	met := map[string]bool{}
	corpusLostHere = 0
	for i, c := range cases {
		// One subtest a case: a case that needs the poms of a real Maven
		// repository skips, naming the variable, where it is not given
		// (review 15b, F7: they were passed over in silence).
		t.Run(fmt.Sprintf("%s_%03d", c.Source, c.Index), func(t *testing.T) {
			if c.Remote != "" && c.Remote != "tree" && os.Getenv("AVELOXIS_TEST_MAVEN_REPO") == "" {
				t.Skip("AVELOXIS_TEST_MAVEN_REPO not set: the case reads the poms of a real Maven repository")
			}
			corpusCaseRun(t, c, i >= visible, before, tally, met, &table)
		})
	}
	if corpusLostHere != len(corpusLostOnThisMachine) {
		t.Errorf("%d rows lost an answer of this machine; exactly %d are named", corpusLostHere, len(corpusLostOnThisMachine))
	}
	for key := range corpusKnownDifferences {
		if !met[key] && (os.Getenv("AVELOXIS_TEST_MAVEN_REPO") != "" || !strings.HasPrefix(key, "r3-12e")) {
			t.Errorf("%s is listed as a difference and is no subject of the corpus", key)
		}
	}
	sources := make([]string, 0, len(tally))
	for s := range tally {
		sources = append(sources, s)
	}
	sort.Strings(sources)
	for _, s := range sources {
		classes := make([]string, 0, len(tally[s]))
		for c := range tally[s] {
			classes = append(classes, c)
		}
		sort.Strings(classes)
		for _, c := range classes {
			t.Logf("TALLY %-18s %-40s %d", s, c, tally[s][c])
		}
	}
	if out := os.Getenv("AVELOXIS_MAVEN_CORPUS_TABLE"); out != "" {
		if err := os.WriteFile(out, []byte(table.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// corpusCaseRun judges one case of the corpus (TestTheMavenReaderAnswersTheCorpusAsMavenDid).
func corpusCaseRun(t *testing.T, c corpusCase, heldOut bool, before map[string]string, tally map[string]map[string]int, met map[string]bool, table *strings.Builder) {
	t.Helper()
	root := writeCorpusTree(t, c)
	for _, s := range c.Subjects {
		now := corpusAnswer(root, c, s)
		was, recorded := before[fmt.Sprintf("%s\t%03d\t%s %s", c.Source, c.Index, s.Manifest, s.Dep)]
		if !recorded {
			t.Errorf("%s %03d %s %s: no answer before the stages is recorded", c.Source, c.Index, s.Manifest, s.Dep)
		}
		class := "tool refuses the build"
		if s.Tool != corpusRefused && s.Tool != answerParentNotFound {
			class = "before " + corpusVerdict(s.Tool, was) + ", now " + corpusVerdict(s.Tool, now)
		}
		if tally[c.Source] == nil {
			tally[c.Source] = map[string]int{}
		}
		tally[c.Source][class]++
		fmt.Fprintf(table, "%s\t%03d\t%s\t%s %s\t%s\t%s\t%s\t%s\n", c.Source, c.Index, c.Name, s.Manifest, s.Dep, s.Tool, was, now, class)
		if heldOut || class == "tool refuses the build" {
			continue
		}
		key := fmt.Sprintf("%s/%03d %s %s", c.Source, c.Index, s.Manifest, s.Dep)
		known, listed := corpusKnownDifferences[key]
		switch {
		case listed:
			met[key] = true
			if now == s.Tool {
				t.Errorf("%s: a listed difference is gone (both say %q): delete its entry", key, now)
			} else if now != known.reader {
				t.Errorf("%s: the reader says %q, the list %q (Maven: %q)", key, now, known.reader, s.Tool)
			}
			if known.why == "" {
				t.Errorf("%s is listed with no reason", key)
			}
			// An answer the earlier reader gave by ignoring what decides it
			// on the building machine was Maven's on this machine only, for
			// the one row named (corpusLostOnThisMachine).
			if corpusVerdict(s.Tool, was) == "right" && corpusLostOnThisMachine[key] && (known.why == whyMachine || known.why == whyShell || known.why == whySettingsFile) {
				corpusLostHere++
			} else if corpusVerdict(s.Tool, was) == "right" {
				t.Errorf("%s: the reader before the stages gave Maven's answer %q and this one gives %q: an answer was lost", key, s.Tool, now)
			}
		case now != s.Tool:
			t.Errorf("%s (%s): Maven says %q, the reader %q (before the stages: %q)", key, c.Name, s.Tool, now, was)
		}
	}
}
