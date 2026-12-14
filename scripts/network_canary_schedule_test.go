// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestEveryNetworkGatedTestIsScheduled (0.29.260; summary/70, 5.11, from
// Copilot's reviews of PR #263, which found two live tests no workflow
// ran). A test that needs the network skips in every ordinary run, so it
// protects nothing unless the canary workflow names it. Two rules:
//
//  1. every test function that is network-gated (it reads
//     AVELOXIS_TEST_NETWORK, calls skipUnlessNetwork, or calls a helper of
//     its package that does) is matched by a `go test <package> -run
//     <pattern>` line of .github/workflows/network-canary.yml;
//  2. every such line's pattern matches a test that exists in that
//     package: `go test -run` with a pattern that matches nothing exits 0.
func TestEveryNetworkGatedTestIsScheduled(t *testing.T) {
	root := srctest.Root(t)
	// Comment lines are not steps (review round 6: a commented-out
	// `go test` line still counted its canary as scheduled).
	var live []string
	for _, line := range strings.Split(srctest.Read(t, ".github/workflows/network-canary.yml"), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "#") {
			live = append(live, line)
		}
	}
	workflow := strings.Join(live, "\n")
	lineRE := regexp.MustCompile(`go test (\./[\w./-]+?)/? -run (?:'([^']+)'|"([^"]+)"|(\S+))`)
	scheduled := map[string][]*regexp.Regexp{}
	// networked: the lines of a step that enables the network. A gated
	// test run by a step that does not set the variable skips there too,
	// and the step passes (review round 1, D5).
	networked := map[string][]*regexp.Regexp{}
	patterns, steps := 0, 0
	for _, step := range workflowSteps(workflow) {
		steps++
		onNetwork := networkEnvRE.MatchString(step)
		for _, m := range lineRE.FindAllStringSubmatch(step, -1) {
			pat := m[2] + m[3] + m[4]
			re, err := regexp.Compile(pat)
			if err != nil {
				t.Errorf("network-canary.yml: -run %q does not compile: %v", pat, err)
				continue
			}
			pkg := strings.TrimPrefix(m[1], "./")
			scheduled[pkg] = append(scheduled[pkg], re)
			if onNetwork {
				networked[pkg] = append(networked[pkg], re)
			}
			patterns++
		}
	}
	srctest.MinCount(t, "steps of network-canary.yml", steps, 10)
	srctest.MinCount(t, "go test -run lines in network-canary.yml", patterns, 20)

	funcRE := regexp.MustCompile(`(?m)^func (?:\([^)]*\) )?(\w+)\(`)
	// The gate is CODE: a call of skipUnlessNetwork, or a read of the
	// variable. A test that only names either inside a string (the tests
	// that scan sources for them, this one included) is not gated, so
	// string literals are blanked before the call is looked for, and the
	// variable's read is looked for outside raw strings (inside a quoted
	// string its own quotes would be escaped).
	gateCall := regexp.MustCompile(`\bskipUnlessNetwork\(`)
	gateRead := regexp.MustCompile(`os\.(?:Getenv|LookupEnv)\("AVELOXIS_TEST_NETWORK"\)`)
	isGate := func(body string) bool {
		return gateCall.MatchString(blankGoStrings(body, true)) || gateRead.MatchString(blankGoStrings(body, false))
	}
	tests := map[string][]string{} // package dir -> its Test functions
	var gated []string             // "pkg TestName"
	files := 0
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == "node_modules" || n == "_build" || (strings.HasPrefix(n, ".") && path != root) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files++
		pkg, _ := filepath.Rel(root, filepath.Dir(path))
		src := srctest.StripGoComments(string(raw))
		locs := funcRE.FindAllStringSubmatchIndex(src, -1)
		bodies := map[string]string{}
		for i, loc := range locs {
			end := len(src)
			if i+1 < len(locs) {
				end = locs[i+1][0]
			}
			bodies[src[loc[2]:loc[3]]] = src[loc[0]:end]
		}
		// The package-local helpers that gate (one level: a helper that
		// reads the variable or calls skipUnlessNetwork).
		var helpers []string
		for name, body := range bodies {
			if !strings.HasPrefix(name, "Test") && name != "skipUnlessNetwork" && isGate(body) {
				helpers = append(helpers, name)
			}
		}
		for name, body := range bodies {
			if !strings.HasPrefix(name, "Test") || name == "TestMain" {
				continue
			}
			tests[pkg] = append(tests[pkg], name)
			isGated := isGate(body)
			for _, h := range helpers {
				if regexp.MustCompile(`\b` + regexp.QuoteMeta(h) + `\(`).MatchString(blankGoStrings(body, true)) {
					isGated = true
				}
			}
			if isGated {
				gated = append(gated, pkg+" "+name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	srctest.MinCount(t, "test files read", files, 300)
	srctest.MinCount(t, "network-gated tests found", len(gated), 20)

	sort.Strings(gated)
	for _, g := range gated {
		pkg, name, _ := strings.Cut(g, " ")
		if networkGatedNotACanary[g] != "" {
			continue
		}
		ok, anyStep := false, false
		for _, re := range networked[pkg] {
			if re.MatchString(name) {
				ok = true
			}
		}
		for _, re := range scheduled[pkg] {
			if re.MatchString(name) {
				anyStep = true
			}
		}
		switch {
		case ok:
		case anyStep:
			t.Errorf("%s in %s is network-gated, and the only step of network-canary.yml that runs it does not set AVELOXIS_TEST_NETWORK: it skips there too and the step passes", name, pkg)
		default:
			t.Errorf("%s in %s is network-gated and no `go test ./%s -run` line of network-canary.yml matches it: it skips in every ordinary run and nothing schedules it", name, pkg, pkg)
		}
	}
	for g := range networkGatedNotACanary {
		found := false
		for _, have := range gated {
			if have == g {
				found = true
			}
		}
		if !found {
			t.Errorf("networkGatedNotACanary lists %q, which is not a network-gated test any more: remove it", g)
		}
	}
	for pkg, res := range scheduled {
		for _, re := range res {
			matched := false
			for _, name := range tests[pkg] {
				if re.MatchString(name) {
					matched = true
				}
			}
			if !matched {
				t.Errorf("network-canary.yml runs `go test ./%s -run %s`, and no test of that package matches: the step would pass having run nothing", pkg, re)
			}
		}
	}
}

// networkGatedNotACanary: tests that read the network switch and are not
// canaries to schedule, each with the reason. Keyed "package TestName".
var networkGatedNotACanary = map[string]string{
	"internal/collector TestTheLiveCanaryGateResolvesForReal": "sets the switch itself, in a subtest, to check what the gate installs: it runs in every ordinary run and reaches no network",
}

// blankGoStrings empties the string literals of comment-free Go source:
// raw (backtick) literals always, quoted ones when quoted is set. Rune
// literals are stepped over so that a quote character in one opens
// nothing.
func blankGoStrings(src string, quoted bool) string {
	var b strings.Builder
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch {
		case c == '`':
			j := strings.IndexByte(src[i+1:], '`')
			if j < 0 {
				return b.String()
			}
			b.WriteString("``")
			i += j + 1
		case c == '"' || c == '\'':
			j := i + 1
			for j < len(src) && src[j] != c && src[j] != '\n' {
				if src[j] == '\\' {
					j++
				}
				j++
			}
			if c == '"' && quoted {
				b.WriteString(`""`)
			} else {
				b.WriteString(src[i:min(j+1, len(src))])
			}
			i = j
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// The blanker, on the shapes the rule depends on.
func TestBlankGoStrings(t *testing.T) {
	src := "a(`os.Getenv(\"X\")`); b(\"skipUnlessNetwork(\"); c('\"'); os.Getenv(\"X\"); skipUnlessNetwork(t)"
	if got := blankGoStrings(src, false); got != "a(``); b(\"skipUnlessNetwork(\"); c('\"'); os.Getenv(\"X\"); skipUnlessNetwork(t)" {
		t.Errorf("raw strings blanked: %q", got)
	}
	if got := blankGoStrings(src, true); got != "a(``); b(\"\"); c('\"'); os.Getenv(\"\"); skipUnlessNetwork(t)" {
		t.Errorf("all strings blanked: %q", got)
	}
}

// networkEnvRE is a step's own setting of the variable the canaries are
// gated on.
var networkEnvRE = regexp.MustCompile(`(?m)^\s+AVELOXIS_TEST_NETWORK:\s*"?1"?\s*$`)

// workflowSteps splits a workflow's text into its steps: a step begins at a
// line whose first non-blank characters are "- " at the indentation of the
// first such line under a "steps:" key, and ends where the next begins or
// its job ends.
func workflowSteps(workflow string) []string {
	var steps []string
	var cur []string
	indent := -1
	flush := func() {
		if len(cur) > 0 {
			steps = append(steps, strings.Join(cur, "\n"))
		}
		cur = nil
	}
	for _, line := range strings.Split(workflow, "\n") {
		trimmed := strings.TrimLeft(line, " ")
		lead := len(line) - len(trimmed)
		switch {
		case strings.TrimSpace(line) == "steps:":
			flush()
			indent = -1
			continue
		case strings.HasPrefix(trimmed, "- ") && (indent < 0 || lead == indent):
			flush()
			indent = lead
		case trimmed != "" && indent >= 0 && lead < indent:
			// Dedented past the steps: the job ended.
			flush()
			indent = -1
			continue
		}
		if indent >= 0 {
			cur = append(cur, line)
		}
	}
	flush()
	return steps
}

// The step splitter and the environment match, on a workflow written here:
// a gated line under a step with the variable counts, one under a step
// without it does not, and a job's end closes its last step.
func TestWorkflowStepsAndTheirNetworkSetting(t *testing.T) {
	wf := "jobs:\n  a:\n    steps:\n      - uses: x\n      - name: with\n        env:\n          AVELOXIS_TEST_NETWORK: \"1\"\n        run: go test ./p/ -run TestA\n" +
		"      - name: without\n        env:\n          OTHER: \"1\"\n        run: |\n          go test ./p/ -run TestB\n" +
		"  b:\n    env:\n      AVELOXIS_TEST_NETWORK: \"1\"\n    steps:\n      - run: go test ./p/ -run TestC\n"
	steps := workflowSteps(wf)
	if len(steps) != 4 {
		t.Fatalf("%d steps, want 4: %q", len(steps), steps)
	}
	on := map[string]bool{}
	for _, s := range steps {
		for _, name := range []string{"TestA", "TestB", "TestC"} {
			if strings.Contains(s, name) {
				on[name] = networkEnvRE.MatchString(s)
			}
		}
	}
	// TestC's job sets the variable for the whole job, which this check
	// does not read: a step must set it itself, as every canary step does.
	if !on["TestA"] || on["TestB"] || on["TestC"] {
		t.Errorf("network setting by step: %v; want it for TestA only", on)
	}
}
