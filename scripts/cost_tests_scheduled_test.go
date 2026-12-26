// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"gopkg.in/yaml.v3"
)

// TestCostTestsRunOutsideTheRaceDetectorInCI — v0.29.67 review round 23: the
// cost tests (inputs four times apart, the growth of the work pinned) skip
// under the race detector, and CI's test job runs only -race, so without a
// separate step they would never run in CI. Every test that skips on
// raceBuild must be selected, in its package, by a go test step in test.yml
// that does not use -race.
//
// The convention that makes that exact (round 26): raceBuild is referenced
// only directly inside a Test function. Rounds 24-26 found skips the pin
// missed each time it followed indirection (a skip on a test's fourth line,
// a helper, a method, a func-valued var assigned in init, a struct field), so
// the pin follows none: any other reference fails it, and each Test that
// names raceBuild is a cost test. "Directly" is exact (round 27): only in an
// if condition of the Test, never inside a function literal, an assignment
// or an argument, so a Test cannot hand the value to another test. Every Go
// file of the module is read (round 27: a package outside internal/ and a
// non-test file both escaped), and only the ValueSpec that declares the
// constant is exempt (round 27: a second constant in its block escaped).
func TestCostTestsRunOutsideTheRaceDetectorInCI(t *testing.T) {
	root := srctest.Root(t)
	type costTest struct{ pkg, name string }
	var tests []costTest
	bad := func(path, what string) {
		rel, _ := filepath.Rel(root, path)
		t.Errorf("%s: raceBuild %s; reference it only in an if condition directly inside a Test function, so this pin can schedule it", filepath.ToSlash(rel), what)
	}
	isRace := func(n ast.Node) bool { id, ok := n.(*ast.Ident); return ok && id.Name == "raceBuild" }
	mentions := func(n ast.Node) bool {
		found := false
		ast.Inspect(n, func(c ast.Node) bool {
			found = found || isRace(c)
			return !found
		})
		return found
	}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case "testdata", "vendor", ".git", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, filepath.Dir(path))
		pkg := "./" + filepath.ToSlash(rel) + "/"
		for _, decl := range f.Decls {
			if gd, ok := decl.(*ast.GenDecl); ok {
				for _, sp := range gd.Specs {
					if vs, ok := sp.(*ast.ValueSpec); ok && len(vs.Names) == 1 && vs.Names[0].Name == "raceBuild" && gd.Tok == token.CONST {
						continue // the declaration itself (its value is a literal)
					}
					if mentions(sp) {
						bad(path, "is referenced in a package-level declaration")
					}
				}
				continue
			}
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || !mentions(fd) {
				continue
			}
			if fd.Recv != nil || !strings.HasPrefix(fd.Name.Name, "Test") || fd.Body == nil {
				bad(path, "is referenced outside a Test function (in "+fd.Name.Name+")")
				continue
			}
			// Inside the Test: every reference must sit in an if condition
			// and not inside a function literal.
			allowed := map[ast.Node]bool{}
			var walk func(n ast.Node, inCond, inLit bool)
			walk = func(n ast.Node, inCond, inLit bool) {
				ast.Inspect(n, func(c ast.Node) bool {
					switch c := c.(type) {
					case *ast.FuncLit:
						walk(c.Body, false, true)
						return false
					case *ast.IfStmt:
						if c.Init != nil {
							walk(c.Init, false, inLit)
						}
						walk(c.Cond, true, inLit)
						walk(c.Body, false, inLit)
						if c.Else != nil {
							walk(c.Else, false, inLit)
						}
						return false
					case *ast.Ident:
						if c.Name == "raceBuild" && inCond && !inLit {
							allowed[c] = true
						} else if c.Name == "raceBuild" {
							bad(path, "is used in "+fd.Name.Name+" other than in an if condition")
						}
					}
					return true
				})
			}
			walk(fd.Body, false, false)
			if len(allowed) > 0 {
				tests = append(tests, costTest{pkg: pkg, name: fd.Name.Name})
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(tests, func(i, j int) bool { return tests[i].pkg+tests[i].name < tests[j].pkg+tests[j].name })
	// The denominator: the cost tests of v0.29.67 at least.
	srctest.MinCount(t, "tests that skip on raceBuild", len(tests), 5)

	selected := nonRaceStepSelects(t)
	for _, ct := range tests {
		if !selected(ct.pkg, ct.name) {
			t.Errorf("%s in %s skips under the race detector, but no non-race go test step in test.yml runs it", ct.name, ct.pkg)
		}
	}
}

// nonRaceStepSelects reads test.yml and answers whether a go test step
// that does not use -race selects the named test of the package ("./x/y/").
func nonRaceStepSelects(t *testing.T) func(pkg, name string) bool {
	t.Helper()
	var wf struct {
		Jobs map[string]struct {
			Steps []struct {
				Run string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(srctest.Read(t, ".github/workflows/test.yml")), &wf); err != nil {
		t.Fatal(err)
	}
	runFlag := regexp.MustCompile(`-run '([^']+)'`)
	return func(pkg, name string) bool {
		for _, job := range wf.Jobs {
			for _, st := range job.Steps {
				if !strings.Contains(st.Run, "go test") || strings.Contains(st.Run, "-race") {
					continue
				}
				m := runFlag.FindStringSubmatch(st.Run)
				if m == nil || !strings.Contains(st.Run+" ", " "+pkg+" ") {
					continue
				}
				if regexp.MustCompile(m[1]).MatchString(name) {
					return true
				}
			}
		}
		return false
	}
}

// The collector's tests that do LESS under the race detector (summary/70
// 5.11 group D, review round 17): manifestRaceEnabled shrinks an input,
// loosens a bound or skips, and CI's test job runs only -race, so each such
// test must also be selected by a non-race go test step of a workflow
// (test.yml or integration.yml). A Test counts when it reads
// manifestRaceEnabled itself, or calls a function of the package that does.
// Helpers are followed ONE level deep and free functions only
// (manyHonestLockfiles is such a helper): a Test that reaches the variable
// through two helpers, a method or a function value is not seen (review
// round 1 of 0.29.297, C8). The package's test files are read (the variable
// is a test file's).
//
// A selected test that is DATABASE-GATED (it, or a free function it reaches
// at any depth, reads the AVELOXIS_TEST_DB variable) skips in a job that
// does not set that variable, so it must be selected by a non-race step
// whose job (or the step itself) sets AVELOXIS_TEST_DB, and by no non-race
// step that does not (review round 1 of 0.29.297, C1:
// TestUnreadLockfilesAreRecordedCautionedAndDoNotLockWhatIsGone was
// selected by test.yml's step, which has no database, and skipped there).
//
// The gate it can see (review round 2 of 0.29.297, R2B-4): a string literal
// "AVELOXIS_TEST_DB" in the body of a free function of the collector's test
// files, or a call of such a function at any depth. A test that reads the
// variable through a const, a method, a function value or a helper of
// another package (internal/testdb's openers) is not counted as gated, and
// the step rule above does not reach it.
func TestManifestRaceReducedTestsRunOutsideTheRaceDetectorInCI(t *testing.T) {
	const pkg = "./internal/collector/"
	paths, err := filepath.Glob(filepath.Join(srctest.Root(t), "internal", "collector", "*_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	srctest.MinCount(t, "test files of internal/collector", len(paths), 50)
	mentions := func(n ast.Node) bool {
		found := false
		ast.Inspect(n, func(c ast.Node) bool {
			if id, ok := c.(*ast.Ident); ok && id.Name == "manifestRaceEnabled" {
				found = true
			}
			return !found
		})
		return found
	}
	var funcs []*ast.FuncDecl
	for _, path := range paths {
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Body != nil {
				funcs = append(funcs, fd)
			}
		}
	}
	helpers := map[string]bool{}
	for _, fd := range funcs {
		if fd.Recv == nil && !strings.HasPrefix(fd.Name.Name, "Test") && mentions(fd.Body) {
			helpers[fd.Name.Name] = true
		}
	}
	callsOneOf := func(n ast.Node, set map[string]bool) bool {
		found := false
		ast.Inspect(n, func(c ast.Node) bool {
			if call, ok := c.(*ast.CallExpr); ok {
				if id, ok := call.Fun.(*ast.Ident); ok && set[id.Name] {
					found = true
				}
			}
			return !found
		})
		return found
	}
	var tests []string
	for _, fd := range funcs {
		if fd.Recv == nil && strings.HasPrefix(fd.Name.Name, "Test") && (mentions(fd.Body) || callsOneOf(fd.Body, helpers)) {
			tests = append(tests, fd.Name.Name)
		}
	}
	sort.Strings(tests)
	// The denominator: the ten Tests of 0.29.228's count (twelve sites).
	srctest.MinCount(t, "collector tests that read manifestRaceEnabled", len(tests), 10)

	// The database-gated functions: a string literal "AVELOXIS_TEST_DB" in
	// the body of a free function (a method, a const or another package's
	// helper is not read), or a call of a free function that is gated, to a
	// fixpoint.
	gated := map[string]bool{}
	for _, fd := range funcs {
		if fd.Recv != nil {
			continue
		}
		ast.Inspect(fd.Body, func(c ast.Node) bool {
			if lit, ok := c.(*ast.BasicLit); ok && lit.Kind == token.STRING && strings.Trim(lit.Value, "`\"") == "AVELOXIS_TEST_DB" {
				gated[fd.Name.Name] = true
			}
			return !gated[fd.Name.Name]
		})
	}
	for grew := true; grew; {
		grew = false
		for _, fd := range funcs {
			if fd.Recv == nil && !gated[fd.Name.Name] && callsOneOf(fd.Body, gated) {
				gated[fd.Name.Name], grew = true, true
			}
		}
	}

	steps := nonRaceGoTestSteps(t)
	gatedTests := 0
	for _, name := range tests {
		var withDB, withoutDB []string
		for _, st := range steps {
			if st.selects(pkg, name) {
				if st.db {
					withDB = append(withDB, st.where)
				} else {
					withoutDB = append(withoutDB, st.where)
				}
			}
		}
		switch {
		case len(withDB)+len(withoutDB) == 0:
			t.Errorf("%s in %s does less under the race detector, but no non-race go test step of a workflow runs it", name, pkg)
		case gated[name] && len(withDB) == 0:
			t.Errorf("%s in %s needs the database (AVELOXIS_TEST_DB), and the only non-race steps that select it (%s) are in jobs that do not set it: it skips there. Select it from a non-race step of integration.yml's migrate job", name, pkg, strings.Join(withoutDB, ", "))
		case gated[name] && len(withoutDB) > 0:
			t.Errorf("%s in %s needs the database, and %s selects it in a job with no AVELOXIS_TEST_DB, where it only skips: drop it from that step", name, pkg, strings.Join(withoutDB, ", "))
		}
		if gated[name] {
			gatedTests++
		}
	}
	// The gated arm is examined: the one such test of 0.29.297 at least.
	srctest.MinCount(t, "race-reduced collector tests that need the database", gatedTests, 1)

	// And the steps select no test that is not there: a pattern naming a
	// renamed test would run nothing for it and exit 0.
	found := false
	for _, st := range steps {
		if !strings.Contains(st.run+" ", " "+pkg+" ") {
			continue
		}
		m := regexp.MustCompile(`-run '\^\(([^)]+)\)\$'`).FindStringSubmatch(st.run)
		if m == nil {
			continue
		}
		found = true
		for _, name := range strings.Split(m[1], "|") {
			if !slices.Contains(tests, name) {
				t.Errorf("the step %s selects %s, which is not a collector Test that reads manifestRaceEnabled", st.where, name)
			}
		}
	}
	if !found {
		t.Error("no non-race go test step of a workflow selects the collector's tests by an exact list '^(A|B)$'")
	}
}

// nonRaceGoTestStep is one go test step of a workflow that does not use
// -race and selects its tests with -run.
type nonRaceGoTestStep struct {
	where string // workflow, job and step name
	run   string
	db    bool // the job or the step sets AVELOXIS_TEST_DB
}

func (st nonRaceGoTestStep) selects(pkg, name string) bool {
	m := regexp.MustCompile(`-run '([^']+)'`).FindStringSubmatch(st.run)
	return m != nil && strings.Contains(st.run+" ", " "+pkg+" ") && regexp.MustCompile(m[1]).MatchString(name)
}

// nonRaceGoTestSteps reads test.yml and integration.yml.
func nonRaceGoTestSteps(t *testing.T) []nonRaceGoTestStep {
	t.Helper()
	var out []nonRaceGoTestStep
	for _, file := range []string{"test.yml", "integration.yml"} {
		var wf struct {
			Jobs map[string]struct {
				Env   map[string]string `yaml:"env"`
				Steps []struct {
					Name string            `yaml:"name"`
					Run  string            `yaml:"run"`
					Env  map[string]string `yaml:"env"`
				} `yaml:"steps"`
			} `yaml:"jobs"`
		}
		if err := yaml.Unmarshal([]byte(srctest.Read(t, ".github/workflows/"+file)), &wf); err != nil {
			t.Fatal(err)
		}
		for job, j := range wf.Jobs {
			for _, st := range j.Steps {
				if !strings.Contains(st.Run, "go test") || strings.Contains(st.Run, "-race") || !strings.Contains(st.Run, "-run '") {
					continue
				}
				out = append(out, nonRaceGoTestStep{
					where: file + " " + job + " \"" + st.Name + "\"",
					run:   st.Run,
					db:    j.Env["AVELOXIS_TEST_DB"] != "" || st.Env["AVELOXIS_TEST_DB"] != "",
				})
			}
		}
	}
	// One below today's three (R2B-4): a step removed (the gated test moved
	// back to test.yml's no-database step) fails on its own rule above, not
	// on this floor; the floor still catches a reader that finds nothing.
	srctest.MinCount(t, "non-race go test steps of test.yml and integration.yml", len(out), 2)
	return out
}

// The CPU-margin test writes how near its line a run was only through
// t.Logf: the reference work's time on that machine and the child's CPU time
// scaled by it. On a pass that is the only record of the spread between
// runners, and go test prints t.Logf of a passing test only with -v, so
// every non-race step that selects the test runs verbose.
func TestTheCPUMarginTestLogsItsFiguresInCI(t *testing.T) {
	const pkg, name = "./internal/collector/", "TestTheLargestHonestBuildsAreFarInsideTheDefaultLimits"
	selecting := 0
	for _, st := range nonRaceGoTestSteps(t) {
		if !st.selects(pkg, name) {
			continue
		}
		selecting++
		if !goTestIsVerbose(st.run) {
			t.Errorf("the step %s runs %s without -v: a passing run then logs neither the reference work's time nor the scaled CPU time, and the margin's spread on CI runners stays unmeasured until a failure", st.where, name)
		}
	}
	if selecting == 0 {
		t.Fatalf("no non-race go test step of a workflow selects %s in %s: the test was renamed or its step removed, and this check has nothing to read", name, pkg)
	}
}

// goTestIsVerbose reports whether a go test command line asks for -v as a
// flag of its own: not as part of another flag (-vet=off) and not inside a
// -run pattern.
func goTestIsVerbose(run string) bool {
	for _, f := range strings.Fields(run) {
		if f == "-v" || f == "-v=true" || f == "-test.v" || f == "-test.v=true" {
			return true
		}
	}
	return false
}

func TestGoTestIsVerboseReadsTheFlagOnly(t *testing.T) {
	for run, want := range map[string]bool{
		"go test -v -count=1 -run '^(A|B)$' ./internal/collector/": true,
		"go test -count=1 -run '^(A|B)$' -v ./internal/collector/": true,
		"go test -count=1 -v=true ./x/":                            true,
		"go test -count=1 -run '^(A|B)$' ./internal/collector/":    false,
		"go test -count=1 -vet=off ./x/":                           false,
		"go test -count=1 -run 'Test-v' ./x/":                      false,
		"go test -count=1 -v=false ./x/":                           false,
	} {
		if got := goTestIsVerbose(run); got != want {
			t.Errorf("goTestIsVerbose(%q) = %v, want %v", run, got, want)
		}
	}
}
