// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The build-tool harness. This package reads Maven poms and Gradle builds
// without running Maven or Gradle: it models their rules from their
// documentation, and every review round found another modelled rule that is
// wrong for some layout. The harness asks the tools themselves. Each case is
// a tree generated into t.TempDir(); the real tool is run over it and says
// what version each declared dependency of a module has; the reader is run
// over the same tree; the two answers are compared.
//
// It runs only with AVELOXIS_TEST_BUILD_TOOLS=1 and the tool on PATH (with a
// JDK the tool can start). Without the variable every test here that needs a
// tool skips, and the package's run is what it was.
//
// A difference the harness finds is not fixed here: it is listed in
// knownBuildToolDifferences with both answers, and asserted exactly. The
// run is green today, red when the reader's answer or the tool's changes in
// either direction, and red when a listed difference is gone (delete the
// entry). The cases are in build_tools_maven_test.go and
// build_tools_gradle_test.go.
//
// The tools write outside the tree in two places only: Maven's local
// repository (its own plugins, fetched from Maven Central on first use; no
// case names a parent or a BOM that is not in its tree) and Gradle's user
// home. Each defaults to a directory under t.TempDir(); the two variables
// below name a directory to keep between runs. Maven is given an empty
// settings file, so the user's own (~/.m2/settings.xml) is not read.

// buildToolTimeout bounds one run of Maven or Gradle over one generated
// tree. A warm run takes about three seconds; a first run also fetches
// Maven's help plugin and what it needs (about 4 MB) or has Gradle compile
// its own script caches, so the bound is minutes, not seconds: long enough
// for a cold cache on a slow link, short enough that a tool waiting on a
// network that never answers ends the test before go test's own ten-minute
// package timeout does.
const buildToolTimeout = 5 * time.Minute

// buildToolWaitDelay is how long after the kill the test waits for the
// tool's output pipes to close before giving up on them (os/exec.WaitDelay).
// Both tools start a JVM that can hold the pipe a moment after the group is
// signalled; ten seconds is far more than that takes and bounds the wait.
const buildToolWaitDelay = 10 * time.Second

// What an answer is when it is not one version. The tool's side and the
// reader's side use the same words where they mean the same thing, so that a
// dependency neither gives a version compares equal.
const (
	// answerNoVersion: the dependency is declared and has no version. For
	// Maven that is a build the tool refuses ("'dependencies.dependency.version'
	// ... is missing"); for Gradle a declaration whose version is null.
	answerNoVersion = "(no version)"
	// answerNoRow: the reader read the manifest and has no row for the
	// dependency; or the tool's model of the module does not declare it.
	answerNoRow = "(not declared)"
	// answerNotRead: the reader does not claim the file as a manifest.
	answerNotRead = "(not read as a manifest)"
	// answerNotInBuild: the tool's build has no such module or project.
	answerNotInBuild = "(not in the build)"
	// answerParentNotFound: Maven refuses the build because it cannot find
	// the module's parent.
	answerParentNotFound = "(build refused: parent not found)"
	// answerWithheldPrefix precedes the version_reason of a version the
	// reader withheld.
	answerWithheldPrefix = "withheld:"
	// answerRowSeparator joins the rows of an answer that has more than
	// one, in order.
	answerRowSeparator = " + "
)

// The classes of a known difference.
const (
	// classWithheld: the reader gives no version and says why
	// (version_reason); the tool gives one. Nothing false is stored.
	classWithheld = "withheld"
	// classWrong: the reader gives a version, or more rows than there are,
	// and it is not what the tool gives. A false row is stored.
	classWrong = "wrong"
	// classMissing: the reader gives no version and no reason, or no row at
	// all, where the tool gives a version. Nothing false is stored and
	// nothing says a version was lost.
	classMissing = "missing"
)

// toolSubject is one dependency of one module to compare.
type toolSubject struct {
	// manifest is the build file the reader is asked for, relative to the
	// tree with forward slashes.
	manifest string
	// module names the same module to the tool: a Maven artifactId, or a
	// Gradle project path (":app"; ":" is the root project).
	module string
	// dep is "group:artifact".
	dep string
}

// toolCase is one generated tree.
type toolCase struct {
	name string
	// files are the tree, path (forward slashes) to content.
	files map[string]string
	// readerFiles, when not nil, replace files of the tree the READER is
	// given. Only the controls use it, to plant a difference.
	readerFiles map[string]string
	subjects    []toolSubject
}

// knownDifference is one place where the reader and the tool disagree today.
type knownDifference struct {
	tool     string // "maven" or "gradle"
	caseName string
	manifest string
	dep      string
	// toolSays and readerSays are the two answers, exactly as the harness
	// prints them.
	toolSays   string
	readerSays string
	class      string
	// rule is the rule of the tool the reader does not model.
	rule string
}

// knownDifferences is a table of known differences with a record of which
// entries a run met.
type knownDifferences struct {
	entries []knownDifference
	met     map[int]bool
}

func newKnownDifferences(entries []knownDifference) *knownDifferences {
	return &knownDifferences{entries: entries, met: map[int]bool{}}
}

// differenceReporter is the part of *testing.T the comparison reports
// through, so that a control can hand it a recorder and assert that a
// planted difference IS reported.
type differenceReporter interface {
	Errorf(format string, args ...any)
}

// recordedReports is the recorder.
type recordedReports struct{ msgs []string }

func (r *recordedReports) Errorf(format string, args ...any) {
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
}

// classOfDifference is the class two answers that differ have. An answer
// can be several rows (answerRowSeparator). A row of the reader that is a
// version the tool does not give makes the difference wrong, whatever the
// other rows are; with no such row, a withheld row makes it withheld; with
// neither it is missing.
func classOfDifference(toolSays, readerSays string) string {
	tools := map[string]bool{}
	for _, row := range strings.Split(toolSays, answerRowSeparator) {
		tools[row] = true
	}
	class := classMissing
	for _, row := range strings.Split(readerSays, answerRowSeparator) {
		switch {
		case strings.HasPrefix(row, answerWithheldPrefix):
			class = classWithheld
		case !strings.HasPrefix(row, "(") && !tools[row]:
			return classWrong
		}
	}
	return class
}

// compare is the harness's one judgement of one subject. With no entry in
// the table for it the two answers must be equal. With an entry both must
// be exactly the entry's, they must differ, and the entry's class must be
// the one the answers have.
func (k *knownDifferences) compare(r differenceReporter, tool, caseName string, s toolSubject, toolSays, readerSays string) {
	at := -1
	for i, e := range k.entries {
		if e.tool == tool && e.caseName == caseName && e.manifest == s.manifest && e.dep == s.dep {
			if at >= 0 {
				r.Errorf("%s / %s / %s %s: listed twice in the known differences", tool, caseName, s.manifest, s.dep)
			}
			at = i
		}
	}
	where := fmt.Sprintf("%s / %s / %s %s", tool, caseName, s.manifest, s.dep)
	// Two sides that both have NOTHING for the subject compared nothing: a
	// dependency misspelt in the case, or dropped from its tree, read as
	// agreement (review of 0.29.280). It is the case that is wrong.
	if toolSays == readerSays && (toolSays == answerNoRow || toolSays == answerNotInBuild) {
		r.Errorf("%s: neither %s nor the reader has this dependency (%s): the case compares nothing. Fix the case's subject or its tree", where, tool, toolSays)
		return
	}
	if at < 0 {
		if toolSays != readerSays {
			r.Errorf("%s: %s says %q, the reader says %q (class %s). Fix the reader, or list the difference in knownBuildToolDifferences",
				where, tool, toolSays, readerSays, classOfDifference(toolSays, readerSays))
		}
		return
	}
	k.met[at] = true
	e := k.entries[at]
	if toolSays == readerSays {
		r.Errorf("%s: a known difference is gone (both say %q). Delete its entry from knownBuildToolDifferences", where, toolSays)
		return
	}
	if toolSays != e.toolSays {
		r.Errorf("%s: %s says %q; the known difference records %q. The tool's rule is not the one recorded", where, tool, toolSays, e.toolSays)
	}
	if readerSays != e.readerSays {
		r.Errorf("%s: the reader says %q; the known difference records %q (%s says %q). The reader's answer changed and is still not the tool's",
			where, readerSays, e.readerSays, tool, toolSays)
	}
	if want := classOfDifference(e.toolSays, e.readerSays); e.class != want {
		r.Errorf("%s: the known difference is labelled %q; a reader's answer of %q where the tool's is %q is %q", where, e.class, e.readerSays, e.toolSays, want)
	}
}

// unmet reports every entry of one tool that no subject of the run matched:
// an entry whose case was renamed or removed asserts nothing.
func (k *knownDifferences) unmet(r differenceReporter, tool string) {
	for i, e := range k.entries {
		if e.tool == tool && !k.met[i] {
			r.Errorf("known difference %s / %s / %s %s matches no subject of any case: it asserts nothing", e.tool, e.caseName, e.manifest, e.dep)
		}
	}
}

// requireBuildTool skips unless the harness is asked for and the tool is
// there. Both reasons are the environment's.
func requireBuildTool(t *testing.T, tool string) {
	t.Helper()
	if os.Getenv("AVELOXIS_TEST_BUILD_TOOLS") != "1" {
		t.Skip("build-tool harness: set AVELOXIS_TEST_BUILD_TOOLS=1 to run it (needs mvn, gradle and a JDK on PATH)")
	}
	if _, err := exec.LookPath(tool); err != nil {
		t.Skipf("build-tool harness: AVELOXIS_TEST_BUILD_TOOLS=1 and %s is not on PATH", tool)
	}
}

// toolDir is the directory a tool keeps its own files in: the one the
// variable names, or one under t.TempDir().
func toolDir(t *testing.T, envVar string) string {
	t.Helper()
	dir := os.Getenv(envVar)
	if dir == "" {
		return t.TempDir()
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("%s=%q: %v", envVar, dir, err)
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		t.Fatalf("%s=%q: %v", envVar, dir, err)
	}
	return abs
}

// runBuildTool runs one tool in dir and returns what it printed. The tool
// is the leader of its own process group, and the whole group is killed
// when buildToolTimeout passes: both tools start a JVM, and Gradle can
// start more.
func runBuildTool(t *testing.T, dir string, extraEnv []string, name string, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), buildToolTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = append(buildToolEnv(os.Environ()), extraEnv...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		// The group the child leads, which this test started: never a
		// process it did not.
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	cmd.WaitDelay = buildToolWaitDelay
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("%s did not finish within %s and was killed with its process group; it had printed:\n%s", name, buildToolTimeout, out.String())
	}
	return out.String(), err
}

// buildToolEnv is the environment the tools run in: the caller's, less the
// variables through which a developer's shell changes what Maven or Gradle
// answers (review of 0.29.280). MAVEN_ARGS is put before Maven's command
// line and MAVEN_OPTS, JAVA_OPTS, GRADLE_OPTS and the JVM's own option
// variables can set system properties, which activate profiles;
// ORG_GRADLE_PROJECT_x sets the project property x, the very thing several
// Gradle cases compare. MAVEN_SKIP_RC keeps ~/.mavenrc unread. JAVA_HOME,
// PATH and the proxy variables are kept: they choose the tool and its
// route, and the run logs the tool's version.
func buildToolEnv(environ []string) []string {
	dropped := map[string]bool{"MAVEN_ARGS": true, "MAVEN_OPTS": true, "MAVEN_CONFIG": true, "GRADLE_OPTS": true, "JAVA_OPTS": true,
		"JAVA_TOOL_OPTIONS": true, "_JAVA_OPTIONS": true, "JDK_JAVA_OPTIONS": true, "MAVEN_SKIP_RC": true}
	out := make([]string, 0, len(environ)+1)
	for _, kv := range environ {
		name, _, _ := strings.Cut(kv, "=")
		if dropped[name] || strings.HasPrefix(name, "ORG_GRADLE_PROJECT_") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "MAVEN_SKIP_RC=1")
}

// The tools do not see the developer's Maven and Gradle option variables.
func TestBuildToolEnvDropsWhatChangesAToolsAnswer(t *testing.T) {
	got := buildToolEnv([]string{"PATH=/bin", "MAVEN_ARGS=-Pfast", "MAVEN_OPTS=-Dx=1", "GRADLE_OPTS=-Dy=2", "JAVA_TOOL_OPTIONS=-Dz=3",
		"ORG_GRADLE_PROJECT_libVersion=9", "JAVA_HOME=/jdk", "MAVEN_SKIP_RC=", "HTTPS_PROXY=http://p", "ORG_GRADLE=kept"})
	want := []string{"PATH=/bin", "JAVA_HOME=/jdk", "HTTPS_PROXY=http://p", "ORG_GRADLE=kept", "MAVEN_SKIP_RC=1"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("environment %v, want %v", got, want)
	}
}

// logToolVersion records which tool answered: a rule can differ between
// versions of a tool (Maven 4 finds a parent in the build that Maven 3 does
// not), and the known differences are one version's.
func logToolVersion(t *testing.T, extraEnv []string, name string) {
	t.Helper()
	out, err := runBuildTool(t, t.TempDir(), extraEnv, name, "--version")
	if err != nil {
		t.Fatalf("%s --version failed (%v): is a JDK on PATH?\n%s", name, err, out)
	}
	t.Logf("%s --version:\n%s", name, strings.TrimSpace(out))
}

// writeToolTree writes one tree under a new temporary directory.
func writeToolTree(t *testing.T, files, over map[string]string) string {
	t.Helper()
	root := t.TempDir()
	// The temporary directory is reached through a symbolic link on macOS
	// (/var to /private/var); the tools print resolved paths.
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	}
	write := func(rel, body string) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for rel, body := range files {
		write(rel, body)
	}
	for rel, body := range over {
		write(rel, body)
	}
	return root
}

// readerAnswer is what the reader says of one dependency of one manifest:
// its version; or that the version is withheld, and why; or that there is
// none; every row it has for the name, in order of version, when there is
// more than one. dependencyManagement entries are not dependencies and are
// not counted.
func readerAnswer(t *testing.T, root string, s toolSubject) string {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(s.manifest))
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the case names a manifest that is not in its tree: %v", err)
	}
	d := NewWalk(root, nil).Read(path, Options{})
	if !d.Claimed {
		return answerNotRead
	}
	if d.Failure != nil {
		t.Fatalf("%s: the reader failed: %v", s.manifest, d.Failure)
	}
	var rows []string
	for _, dep := range d.Deps {
		if dep.ManagedEntry || dep.Name != s.dep {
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

// The comparison's own rules, with no tool: they run in every run of the
// package. A harness that cannot report a planted difference proves nothing
// (the controls that plant one in a tree and run the real tools are
// TestBuildToolHarnessSeesAPlantedMavenDifference and its Gradle twin).
func TestBuildToolComparisonReportsEveryKindOfDrift(t *testing.T) {
	s := toolSubject{manifest: "m/pom.xml", module: "m", dep: "g:a"}
	entry := knownDifference{tool: "maven", caseName: "c", manifest: "m/pom.xml", dep: "g:a", toolSays: "1.2.3", readerSays: "9.9.9", class: classWrong}
	withClass := func(e knownDifference, class string) knownDifference { e.class = class; return e }
	withReader := func(e knownDifference, says string) knownDifference { e.readerSays = says; return e }
	for _, c := range []struct {
		name             string
		entries          []knownDifference
		toolSays, reader string
		wantReport       string // "" when nothing may be reported
	}{
		{"equal answers, nothing listed", nil, "1.2.3", "1.2.3", ""},
		{"a difference that is not listed", nil, "1.2.3", "9.9.9", `maven says "1.2.3", the reader says "9.9.9" (class wrong)`},
		{"a withheld version that is not listed", nil, "1.2.3", "withheld:profile_managed", "(class withheld)"},
		{"a version lost with no reason, not listed", nil, "1.2.3", answerNoVersion, "(class missing)"},
		{"a listed difference, as listed", []knownDifference{entry}, "1.2.3", "9.9.9", ""},
		{"a listed difference that is gone", []knownDifference{entry}, "1.2.3", "1.2.3", "a known difference is gone"},
		{"the reader's answer changed, still wrong", []knownDifference{entry}, "1.2.3", "8.8.8", `the reader says "8.8.8"; the known difference records "9.9.9"`},
		{"the tool's answer changed", []knownDifference{entry}, "1.2.4", "9.9.9", `maven says "1.2.4"; the known difference records "1.2.3"`},
		{"a wrong version labelled withheld", []knownDifference{withClass(entry, classWithheld)}, "1.2.3", "9.9.9", `labelled "withheld"`},
		{"a withheld version labelled wrong", []knownDifference{withReader(entry, "withheld:profile_managed")}, "1.2.3", "withheld:profile_managed", `labelled "wrong"`},
		{"listed twice", []knownDifference{entry, entry}, "1.2.3", "9.9.9", "listed twice"},
		{"a false row beside a right one", nil, "2.0", "1.0 + 2.0", "(class wrong)"},
		{"a withheld row beside a right one", nil, "2.0", "2.0 + withheld:profile_managed", "(class withheld)"},
		{"a false row beside a withheld one", nil, "1.2.3", "2.0 + withheld:profile_managed", "(class wrong)"},
		{"a version where the tool has none", nil, answerNoVersion, "1.2.3", "(class wrong)"},
		{"neither side has the dependency", nil, answerNoRow, answerNoRow, "the case compares nothing"},
		{"neither side has the module", nil, answerNotInBuild, answerNotInBuild, "the case compares nothing"},
		{"no version on either side is an answer", nil, answerNoVersion, answerNoVersion, ""},
	} {
		var rec recordedReports
		newKnownDifferences(c.entries).compare(&rec, "maven", "c", s, c.toolSays, c.reader)
		switch {
		case c.wantReport == "" && len(rec.msgs) != 0:
			t.Errorf("%s: reported %q; want nothing", c.name, rec.msgs)
		case c.wantReport != "" && (len(rec.msgs) != 1 || !strings.Contains(rec.msgs[0], c.wantReport)):
			t.Errorf("%s: reported %q; want one report holding %q", c.name, rec.msgs, c.wantReport)
		}
	}

	// An entry no subject matched is reported, for its own tool only.
	k := newKnownDifferences([]knownDifference{entry, withReader(entry, "8")})
	k.entries[1].caseName = "a case that was renamed"
	k.compare(&recordedReports{}, "maven", "c", s, "1.2.3", "9.9.9")
	var rec recordedReports
	k.unmet(&rec, "gradle")
	if len(rec.msgs) != 0 {
		t.Errorf("unmet for another tool reported %q", rec.msgs)
	}
	k.unmet(&rec, "maven")
	if len(rec.msgs) != 1 || !strings.Contains(rec.msgs[0], "a case that was renamed") {
		t.Errorf("unmet reported %q; want the one entry whose case no run had", rec.msgs)
	}
}

// Every entry of the table is well formed, in every run: a class that is one
// of the three and is the one its reader's answer has, two answers that
// differ, and a rule. (That its case exists, and that both answers are
// today's, needs the tools.)
func TestKnownBuildToolDifferencesAreWellFormed(t *testing.T) {
	cases := map[string]bool{}
	for _, c := range mavenToolCases() {
		cases["maven/"+c.name] = true
	}
	for _, c := range gradleToolCases() {
		cases["gradle/"+c.name] = true
	}
	for _, e := range knownBuildToolDifferences {
		where := e.tool + " / " + e.caseName + " / " + e.manifest + " " + e.dep
		if !cases[e.tool+"/"+e.caseName] {
			t.Errorf("%s: no such case", where)
		}
		if e.toolSays == e.readerSays || e.toolSays == "" || e.readerSays == "" {
			t.Errorf("%s: the two answers are %q and %q; a difference has two, and they differ", where, e.toolSays, e.readerSays)
		}
		if want := classOfDifference(e.toolSays, e.readerSays); e.class != want {
			t.Errorf("%s: labelled %q; a reader's answer of %q where the tool's is %q is %q", where, e.class, e.readerSays, e.toolSays, want)
		}
		if strings.TrimSpace(e.rule) == "" {
			t.Errorf("%s: no rule: say which rule of the tool the reader does not model", where)
		}
	}
}
