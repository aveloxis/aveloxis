// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The cross-package shutdown-classification RATCHET — the P0 item from
// summary/26, and the enforcement the hand sweeps of passes 35-37 were
// standing in for.
//
// THE RULE: a failure log whose error came from a ctx-bound call must
// classify context.Canceled before it logs. A cancelled context is a
// `stop serve`, not a defect: logging it as one floods the operator log
// (v0.27.91: 4,011,288 lines from a single canceled job), records false
// failures, and — where the counter feeds a success predicate — reports
// a clean shutdown as a failed pass.
//
// WHY THIS EXISTS: internal/scheduler's structural analyzer enforces
// the same rule, but only inside its own package; its doc comment says
// so ("Delegates in OTHER packages … are outside this pin"). Copilot
// rounds 8-9 then found six sites sitting exactly one hop past that
// boundary, all missed by the hand sweep. A point-in-time sweep is not
// enforcement.
//
// SCOPE: every package under internal and cmd (shutdownScanRoots). The
// ratchet began over internal/db and internal/collector alone, and the same
// scan read over the rest of the program found sixty more logs it could not
// pass: seventeen logged a failure when a command or a worker was stopped,
// and the others were right in a way the scan could not read. A package
// added to either tree is audited from its first commit.
//
// WHY A RATCHET AND NOT AN EXEMPTION LIST: the first cut of this check
// flagged 94 sites across the two packages, most of them legitimate —
// migration steps, whose stop (of `serve` or of `migrate`) is said once by
// RunMigrations while the steps' own logger is quiet after it. A 94-entry exemption list is standing permission, which is
// the shape Copilot round 7 criticised in the pass-24 ticker pin. These
// make the rule precise instead:
//
//   - The producer rule: only errors whose PRODUCING statement names a
//     context count (producerNamesContext). A parse error is not a
//     shutdown.
//   - The migration exclusion: in internal/db, everything reachable
//     from RunMigrations is excluded by call-graph fixpoint, not by a
//     file list. That alone takes internal/db from 53 sites to 8.
//   - The background rule (producerOnBackground): a producing statement
//     whose contexts are context.Background() itself or a
//     context.WithoutCancel, or come from one through a timeout or through
//     parameters that every caller fills that way, cannot be ended by a
//     stop. A command that gains a signal context loses the rule for every
//     log under it, at once.
//
// What is left is a short REVIEWED list (shutdownReviewed): a log the audit
// reports and a person has read, with the reason as a fact about the code.
// An entry whose site is gone, renamed, reworded or classified fails the
// test, so the list cannot hold a claim about code that is no longer there.
//
// The residual tail of the first two packages was frozen in
// shutdown_classification_baseline.txt and burned down to ZERO in the same
// release: the baseline is empty and every ctx-bound failure log
// classifies, is on a context no stop can end, or is reviewed.
// The file stays as the mechanism — SHRINK-ONLY, so a new site is a
// build failure and a fixed site must leave the baseline in the same
// change. Regenerate after a burn-down wave:
// AVELOXIS_UPDATE_BASELINE=1 go test ./scripts/ -run ShutdownClassification
//
// The guard below counts sites EXAMINED, never violations found — an
// empty baseline is the GOAL state, and guarding on the violation
// count would make the completed burn-down fail forever (v0.27.122
// hit exactly that in the srctest ratchet). It counts them per area
// (shutdownFloors), so a scan that stops seeing one package fails even
// while the others still fill the total.
//
// Deliberately NOT go/types: the rules above buy the precision that
// mattered without it. Type information does not need golang.org/x/tools
// (this comment once said it did): the standard library's go/types with
// importer.ForCompiler(fset, "source", nil) type-checks the test packages —
// see test_close_ordering_test.go's sharedTypeChecker. If the residual ever
// needs interface-method resolution, that is the way in.
func TestShutdownClassificationRatchet(t *testing.T) {
	audit := scanShutdownClassification(t, shutdownReviewed, shutdownFloors)

	const baselineFile = "shutdown_classification_baseline.txt"
	if os.Getenv("AVELOXIS_UPDATE_BASELINE") == "1" {
		var b strings.Builder
		b.WriteString("# Shutdown-classification baseline — ctx-bound failure logs that do\n")
		b.WriteString("# not yet classify context.Canceled, frozen at ratchet introduction.\n")
		b.WriteString("# SHRINK-ONLY: fixing a site means deleting its line here in the same\n")
		b.WriteString("# change; a new site is a build failure.\n")
		b.WriteString("# Regenerate: AVELOXIS_UPDATE_BASELINE=1 go test ./scripts/ -run ShutdownClassification\n")
		for _, v := range audit.unreviewed {
			b.WriteString(v)
			b.WriteByte('\n')
		}
		if err := os.WriteFile(baselineFile, []byte(b.String()), 0o644); err != nil {
			t.Fatalf("write baseline: %v", err)
		}
		t.Logf("baseline regenerated with %d entries", len(audit.unreviewed))
		// A regenerated baseline does not excuse the reviewed list or the
		// scan's reach.
		for _, problem := range audit.problems {
			t.Error(problem)
		}
		return
	}

	raw, err := os.ReadFile(baselineFile)
	if err != nil {
		t.Fatalf("baseline missing (%v) — seed it: AVELOXIS_UPDATE_BASELINE=1 go test ./scripts/ -run ShutdownClassification", err)
	}
	baseline := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		baseline[line] = true
	}
	for _, failure := range shutdownRatchetFailures(audit, baseline) {
		t.Error(failure)
	}
}

// shutdownRatchetFailures is everything that fails the ratchet: what is
// wrong with the reviewed list or the scan's reach, each reported log that
// neither the reviewed list nor the baseline names, and each baseline entry
// that no longer violates (the baseline only shrinks).
func shutdownRatchetFailures(audit shutdownAudit, baseline map[string]bool) []string {
	failures := append([]string{}, audit.problems...)
	current := map[string]bool{}
	for _, v := range audit.unreviewed {
		current[v] = true
		if !baseline[v] {
			failures = append(failures, fmt.Sprintf("NEW unclassified ctx-bound failure log:\n  %s\n"+
				"A cancelled context is a `stop serve`, not a failure. Classify it "+
				"(`if errors.Is(err, context.Canceled) { return … }`) between the call and the log. "+
				"The audit reads the classification only as the condition of an `if` or a `case` of a switch with no tag, "+
				"in the block the log is in, and its arm must END in the return (or record the abort and `continue`): "+
				"one held in a variable or passed to a call is not followed, and a Warn or Error inside the cancelled arm "+
				"is itself a failure logged on shutdown. "+
				"If no stop can end the call's context, or the log must be written whatever ended the work, "+
				"review the site in shutdownReviewed with that fact — do not add it to the baseline.", v))
		}
	}
	var stale []string
	for entry := range baseline {
		if !current[entry] {
			stale = append(stale, entry)
		}
	}
	sort.Strings(stale)
	for _, entry := range stale {
		failures = append(failures, fmt.Sprintf("baseline entry no longer violates — delete it (the ratchet only shrinks; "+
			"AVELOXIS_UPDATE_BASELINE=1 go test ./scripts/ -run ShutdownClassification):\n  %s", entry))
	}
	return failures
}

// shutdownFunc is one function the audit reads. A planted function needs
// only name, file and body.
type shutdownFunc struct {
	name, file, body string
	// dir is the package directory under the repository root, and main
	// whether that package is a command's (nothing outside it calls into
	// it). recv and params are the declaration's receiver and parameter
	// list as written, so the body is parsed with them in scope.
	dir          string
	main         bool
	recv, params string
}

// key names a log of the function for a person: the file, the function and
// the log's message.
func (f shutdownFunc) key(msg string) string {
	file := f.file
	if f.dir != "" {
		file = f.dir + "/" + f.file
	}
	return fmt.Sprintf("%s::%s::%s", file, f.name, msg)
}

// shutdownPackageLevel is the name a package-level variable declaration is
// read under.
const shutdownPackageLevel = "(package level)"

// shutdownScanRoots are the trees the ratchet audits: every package of the
// program.
var shutdownScanRoots = []string{"internal", "cmd"}

// shutdownAudit is what one run of the ratchet's scan found.
type shutdownAudit struct {
	unreviewed []string       // reported logs no reviewed entry names, sorted
	problems   []string       // what is wrong with the reviewed list or with the scan's reach
	sites      []shutdownSite // every ctx-bound failure log examined
	examined   map[string]int // ctx-bound failure logs examined, by package directory
	functions  map[string]int // functions read, by package directory
}

// scanShutdownClassification audits every function of the program's
// packages, against a reviewed list and the floors of the scan's reach (the
// ratchet's own: shutdownReviewed and shutdownFloors).
func scanShutdownClassification(t *testing.T, reviewed []shutdownReviewedSite, floors []shutdownFloor) shutdownAudit {
	t.Helper()
	root := srctest.Root(t)
	var fns []shutdownFunc
	for _, tree := range shutdownScanRoots {
		fns = append(fns, parseFuncs(t, root, tree)...)
	}

	// internal/db: everything reachable from RunMigrations is migration
	// code, excluded by fixpoint rather than by a file list.
	var dbFns []shutdownFunc
	for _, f := range fns {
		if inShutdownArea(f.dir, "internal/db") {
			dbFns = append(dbFns, f)
		}
	}
	migration := reachableFrom(dbFns, "RunMigrations")
	if len(migration) < 30 {
		t.Fatalf("the RunMigrations reachability walk resolved only %d functions — it is not "+
			"resolving calls any more, so every migration site would be reported as a violation. "+
			"Re-anchor the walk before trusting this ratchet.", len(migration))
	}
	audit := shutdownAudit{examined: map[string]int{}, functions: map[string]int{}}
	audit.sites = auditSites(fns, func(f shutdownFunc) bool { return shutdownMigrationStep(f, migration) })
	for _, f := range fns {
		audit.functions[f.dir]++
	}
	for _, s := range audit.sites {
		audit.examined[s.fn.dir]++
	}

	var reviewProblems []string
	audit.unreviewed, reviewProblems = reviewShutdownSites(audit.sites, reviewed)
	audit.problems = append(audit.problems, reviewProblems...)
	// Guard on sites EXAMINED, never on violations found: an empty
	// baseline is the GOAL state, and guarding on the violation count
	// would make a completed burn-down fail forever (the v0.27.122
	// lesson, repeated here on the first day the burn-down finished).
	audit.problems = append(audit.problems, shutdownReachProblems(audit.functions, audit.examined, floors)...)
	return audit
}

// shutdownMigrationStep reports whether f is one of internal/db's migration
// steps, which the audit leaves out. The steps are known by name, and a name
// excuses nothing outside internal/db: a command's function called like a
// migration step is audited.
func shutdownMigrationStep(f shutdownFunc, migration map[string]bool) bool {
	return inShutdownArea(f.dir, "internal/db") && migration[f.name]
}

// inShutdownArea reports whether a package directory is the area's own or
// one below it.
func inShutdownArea(dir, area string) bool {
	return dir == area || strings.HasPrefix(dir, area+"/")
}

// parseFuncs reads every function declared in the non-test Go files under
// tree, a directory of the repository at root.
func parseFuncs(t *testing.T, root, tree string) []shutdownFunc {
	t.Helper()
	fns, err := readShutdownFuncs(root, tree)
	if err != nil {
		t.Fatalf("walk %s: %v", tree, err)
	}
	if len(fns) < 50 {
		t.Fatalf("%s yielded only %d functions — the corpus broke", tree, len(fns))
	}
	return fns
}

// readShutdownFuncs is parseFuncs without its floor, for a planted tree.
func readShutdownFuncs(root, tree string) ([]shutdownFunc, error) {
	var fns []shutdownFunc
	fset := token.NewFileSet()
	err := filepath.Walk(filepath.Join(root, tree), func(p string, i os.FileInfo, e error) error {
		if e != nil {
			// A directory or file the walk cannot read is not one with
			// nothing to audit.
			return e
		}
		if i.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, p, nil, 0)
		if perr != nil {
			return fmt.Errorf("parse %s: %w", p, perr)
		}
		src, rerr := os.ReadFile(p)
		if rerr != nil {
			return rerr
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		dir := srctest.SiteDir(rel)
		command := f.Name.Name == "main" // nothing outside a command's package calls into it
		text := func(from, to token.Pos) string {
			lo, hi := fset.Position(from).Offset, fset.Position(to).Offset
			if lo < 0 || hi > len(src) || lo >= hi {
				return ""
			}
			// Comment-stripped (worklist §4): the audit read raw bodies, so a
			// `// return` comment in place of the real one passed.
			return srctest.StripGoComments(string(src[lo:hi]))
		}
		for _, d := range f.Decls {
			if vars, ok := d.(*ast.GenDecl); ok && vars.Tok == token.VAR {
				// A package-level variable is read as a function of its own:
				// its value may hold a function literal that logs, and may
				// name a function, which is then used as a value.
				if decl := text(vars.Pos(), vars.End()); decl != "" {
					fns = append(fns, shutdownFunc{name: shutdownPackageLevel, file: filepath.Base(p), body: "{\n" + decl + "\n}", dir: dir, main: command})
				}
				continue
			}
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			body := text(fd.Body.Pos(), fd.Body.End())
			if body == "" {
				continue
			}
			fn := shutdownFunc{name: fd.Name.Name, file: filepath.Base(p), body: body, dir: dir, main: command}
			if fd.Recv != nil {
				fn.recv = text(fd.Recv.Pos(), fd.Recv.End()) + " "
			}
			if params := fd.Type.Params; params != nil && params.Opening+1 < params.Closing {
				fn.params = text(params.Opening+1, params.Closing)
			}
			fns = append(fns, fn)
		}
		return nil
	})
	return fns, err
}

var shutdownCallRe = regexp.MustCompile(`\b(\w+)\(`)

// reachableFrom is a call-name fixpoint from seed. Bare-name resolution
// is deliberately OVER-inclusive: for an EXCLUSION set, reaching too
// much only costs coverage, never a false accusation.
func reachableFrom(fns []shutdownFunc, seed string) map[string]bool {
	byName := map[string]shutdownFunc{}
	for _, f := range fns {
		byName[f.name] = f
	}
	reach := map[string]bool{}
	queue := []string{seed}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if reach[cur] {
			continue
		}
		reach[cur] = true
		f, ok := byName[cur]
		if !ok {
			continue
		}
		for _, m := range shutdownCallRe.FindAllStringSubmatch(f.body, -1) {
			if _, known := byName[m[1]]; known && !reach[m[1]] {
				queue = append(queue, m[1])
			}
		}
	}
	return reach
}

// shutdownLogHeadRe finds the start of a WARN/ERROR call and of its message:
// a string literal (its text is the first submatch), or the first character
// of any other expression (the second). A call with no argument
// (`err.Error()`) is neither. findShutdownLogs reads the arguments from
// there.
var shutdownLogHeadRe = regexp.MustCompile(`\.(?:Warn|Error)\(\s*(?:"([^"]*)"|([^\s")]))`)

// shutdownErrorAttrRe is the `"error", <var>` pair at the start of the text
// after a top-level string literal's opening quote.
var shutdownErrorAttrRe = regexp.MustCompile(`^"error",\s*(\w+)`)

// shutdownLog is one WARN/ERROR call that carries a top-level "error"
// attribute: where the call starts in the body, the message it is known by,
// and the variable its attribute names.
type shutdownLog struct {
	at     int
	msg    string
	errVar string
}

// shutdownExprMessagePrefix opens the message a log is known by when its
// message is not a string literal.
const shutdownExprMessagePrefix = "(expression) "

// shutdownExprMessage is what a log is known by when its message is a
// constant, a variable or a built expression: the source of that expression,
// its white space folded. It is the key a reviewed entry names.
//
// DECIDED: the expression's text, not the log's place among the function's
// logs. A place moves when a log is added or removed above it, and an entry
// would then name another log without failing. The text changes only when
// the message itself is rewritten, which is when a literal's key changes
// too. Two logs of one function that spell the same expression share a key,
// as two with the same literal do, and an entry states how many it reviews.
func shutdownExprMessage(expr string) string {
	return shutdownExprMessagePrefix + strings.Join(strings.Fields(expr), " ")
}

// findShutdownLogs finds every WARN/ERROR carrying a top-level "error"
// attribute. The arguments are read by a parenthesis-depth scan that skips
// string, raw-string and rune literals, so any nesting before the attribute
// is crossed: the old `[^)]*` stopped at the first `)` (three real
// shutdown-as-failure sites hid that way), and its one-level successor
// still never examined a log with `len(x.Items())` or
// `truncateForLog([]byte(s), n)` ahead of the error. An "error" key inside a
// nested call (slog.Any) is not the log's attribute, as before.
//
// The message may be any expression. A string literal is known by its text
// (the text before its first quote character, as it always was: a message
// that begins with a literal and goes on, `"a "+b`, is known by that
// literal). Anything else, a constant, a variable, a call or a built string,
// runs to the first comma at the call's own depth (argumentEnd) and is known
// by its source (shutdownExprMessage). Before, a log whose message was not a
// literal was never read, whatever its error came from.
//
// KNOWN LIMITS. The attribute is read only as the literal key "error" with a
// name after it: a log whose error rides under another key ("first_error"),
// in a slice handed on (`attrs...`), or inside a call (append, slog.Any) is
// not a failure log to this scan. Nor are the forms that are not a call of
// Warn or Error: `Log(ctx, level, ...)`, WarnContext, ErrorContext.
func findShutdownLogs(body string) []shutdownLog {
	var out []shutdownLog
	for _, h := range shutdownLogHeadRe.FindAllStringSubmatchIndex(body, -1) {
		log := shutdownLog{at: h[0]}
		from := h[1]
		if h[2] >= 0 {
			log.msg = body[h[2]:h[3]]
		} else {
			if httpErrorReply(body, h[0]) {
				continue // the reply to a request, not a log
			}
			// A message that is the call's only argument ends at the bracket
			// that closes the call, where the scan below ends too.
			from = argumentEnd(body, h[4])
			log.msg = shutdownExprMessage(body[h[4]:from])
		}
		depth := 0
	scan:
		for i := from; i < len(body); i++ {
			switch c := body[i]; c {
			case '(', '[', '{':
				depth++
			case ')', ']', '}':
				if depth == 0 {
					break scan // the call's closing paren: no error attribute
				}
				depth--
			case '"', '`', '\'':
				if c == '"' && depth == 0 {
					if m := shutdownErrorAttrRe.FindStringSubmatchIndex(body[i:]); m != nil {
						log.errVar = body[i+m[2] : i+m[3]]
						out = append(out, log)
						break scan
					}
				}
				i = skipLiteral(body, i)
			}
		}
	}
	return out
}

// httpErrorReply reports whether the call whose `.Error(` starts at dot is
// the standard library's http.Error(w, text, code): its first argument is
// the response, never a message, and a text of "error" would read as the
// attribute of a log.
func httpErrorReply(body string, dot int) bool {
	const pkg = "http"
	if !strings.HasPrefix(body[dot:], ".Error(") || !strings.HasSuffix(body[:dot], pkg) {
		return false
	}
	before := dot - len(pkg) - 1
	return before < 0 || !isIdentByte(body[before]) && body[before] != '.'
}

// isIdentByte reports whether c can be part of a Go identifier written in
// ASCII.
func isIdentByte(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// argumentEnd returns where the argument that starts at from ends: the
// offset of the comma after it, or of the bracket that closes its call,
// outside every bracket and every literal of the argument. It is the end of
// body when neither comes.
func argumentEnd(body string, from int) int {
	depth := 0
	for i := from; i < len(body); i++ {
		switch c := body[i]; c {
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			if depth == 0 {
				return i
			}
			depth--
		case '"', '`', '\'':
			i = skipLiteral(body, i)
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return len(body)
}

// skipLiteral returns the offset of the closing quote of the string, raw
// string or rune literal opening at i (the end of body when unterminated).
func skipLiteral(body string, i int) int {
	q := body[i]
	for j := i + 1; j < len(body); j++ {
		switch body[j] {
		case '\\':
			if q != '`' {
				j++
			}
		case q:
			return j
		}
	}
	return len(body)
}

// shutdownVerdict is what the audit decided about one ctx-bound failure log.
type shutdownVerdict int

const (
	// shutdownClassified: a classification the audit reads keeps a
	// cancellation from the log.
	shutdownClassified shutdownVerdict = iota
	// shutdownOnBackground: no stop can end the context of the producing
	// call (producerOnBackground).
	shutdownOnBackground
	// shutdownReported: nothing the audit reads keeps a cancellation from
	// the log.
	shutdownReported
	// shutdownUnparsed: the body does not parse. It is named, once, and none
	// of its logs is passed.
	shutdownUnparsed
)

// shutdownSite is one ctx-bound failure log the audit examined.
type shutdownSite struct {
	fn      shutdownFunc
	msg     string
	verdict shutdownVerdict
}

// reported is whether the audit could not pass the log.
func (s shutdownSite) reported() bool {
	return s.verdict == shutdownReported || s.verdict == shutdownUnparsed
}

// auditFuncs audits planted functions, or one package's: the keys of the
// logs it reports, and how many logs it examined.
func auditFuncs(fns []shutdownFunc, exclude map[string]bool) (violations []string, examined int) {
	sites := auditSites(fns, func(f shutdownFunc) bool { return exclude[f.name] })
	for _, s := range sites {
		if s.reported() {
			violations = append(violations, s.fn.key(s.msg))
		}
	}
	return violations, len(sites)
}

// auditSites examines every ctx-bound failure log of fns, but for the
// functions skip names. Every function, skipped or not, is a caller the
// background rule may read.
func auditSites(fns []shutdownFunc, skip func(shutdownFunc) bool) []shutdownSite {
	index := newShutdownIndex(fns)
	var sites []shutdownSite
	for _, decl := range index.decls {
		f := decl.fn
		if skip(f) {
			continue
		}
		for _, log := range findShutdownLogs(f.body) {
			prodAt, ok := producerOffset(f.body, log.at, log.errVar)
			if !ok {
				continue // no statement of the body produced the error: it was handed in
			}
			parsed, err := decl.read()
			if err != nil {
				// A body that cannot be read is not a body with nothing to
				// report: it is named, and none of its logs is passed.
				sites = append(sites, shutdownSite{fn: f, verdict: shutdownUnparsed,
					msg: fmt.Sprintf("(the audit cannot parse this body: %v)", err)})
				break
			}
			if !parsed.producerNamesContext(prodAt) {
				continue // not ctx-bound: a parse error is not a shutdown
			}
			// The classification must sit between the producing call and
			// the log (a guard elsewhere in the function does not count —
			// L14: a loop-top guard cannot see the in-flight call that
			// observed the cancellation) AND it must TERMINATE, or the
			// log is still reached. Checking only that the token exists
			// is the decorative-gate class: keeping
			// `if errors.Is(err, context.Canceled) {` and replacing its
			// `return` with a bare `continue` (or a Debug log) escapes a
			// presence check while restoring the exact defect.
			site := shutdownSite{fn: f, msg: log.msg, verdict: shutdownReported}
			switch {
			case logUnreachableOnCancel(parsed, prodAt, log.at, log.errVar):
				site.verdict = shutdownClassified
			case index.producerOnBackground(decl, prodAt):
				site.verdict = shutdownOnBackground
			}
			sites = append(sites, site)
		}
	}
	return sites
}

// shutdownBody is one function body as the audit reads it: the
// comment-stripped text the regexes run over, and its syntax tree, which
// says where a classification sits and how its arm ends. Offsets are into
// text.
type shutdownBody struct {
	text    string
	prefix  int // the length of what the body was parsed behind
	file    *token.File
	root    *ast.File
	decl    *ast.FuncDecl // the function the body was parsed in: its parameters are the audited function's
	parents map[ast.Node]ast.Node
}

// shutdownBodyOpening starts the file a body is parsed in.
const shutdownBodyOpening = "package p\n\nfunc "

// shutdownBodyHeader opens the function a body is parsed in, with the
// receiver and parameters of the function it was cut from, so that a name
// the body takes from them resolves to them. A body cut from a declaration
// brings its own braces and becomes a block of that function; the
// statements of a fixture become its statements.
func shutdownBodyHeader(f shutdownFunc) string {
	return shutdownBodyOpening + f.recv + "_(" + f.params + ") {\n"
}

// parseShutdownBody parses a comment-stripped function body, or the
// statements of a fixture, that takes nothing from a receiver or a
// parameter.
func parseShutdownBody(text string) (*shutdownBody, error) {
	return parseShutdownFunc(shutdownFunc{body: text})
}

// parseShutdownFunc parses a function's comment-stripped body behind its
// receiver and parameters. Names are resolved to their declarations in the
// body (the parser's own scopes), which the background rule reads.
func parseShutdownFunc(f shutdownFunc) (*shutdownBody, error) {
	header := shutdownBodyHeader(f)
	fset := token.NewFileSet()
	root, err := parser.ParseFile(fset, "body.go", header+f.body+"\n}\n", 0)
	if err != nil {
		return nil, err
	}
	b := &shutdownBody{text: f.body, prefix: len(header), file: fset.File(root.Pos()), root: root, parents: map[ast.Node]ast.Node{}}
	if len(root.Decls) == 1 {
		b.decl, _ = root.Decls[0].(*ast.FuncDecl)
	}
	if b.decl == nil {
		return nil, fmt.Errorf("the body does not parse as one function")
	}
	var stack []ast.Node
	ast.Inspect(root, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if len(stack) > 0 {
			b.parents[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return true
	})
	return b, nil
}

// offset returns where pos is in the body's text.
func (b *shutdownBody) offset(pos token.Pos) int {
	return b.file.Offset(pos) - b.prefix
}

// span returns the extent of n in the body's text as [start, end).
func (b *shutdownBody) span(n ast.Node) (start, end int) {
	return b.offset(n.Pos()), b.offset(n.End())
}

// logUnreachableOnCancel reports whether a cancellation classification
// between the producing call and the log makes the log UNREACHABLE when
// the error is context.Canceled. That is the property; "the token
// appears somewhere in between" is not.
//
// Checking only for the token is the decorative-gate class: keeping
// `if errors.Is(err, context.Canceled) {` and replacing its `return`
// with a bare `continue` escapes a presence check while restoring the
// exact defect — in a child-write loop the item is skipped, the
// enclosing row completes, and it is stamped processed with that child
// missing.
//
// Where a classification sits and what its arm does is read from the body's
// syntax tree (classificationSite, armLeaves), never from the text around
// it: text cannot tell the block of an `if` from the next brace after a
// variable, a call or the tag of a switch.
//
// Four shapes satisfy the property, all of them in the tree:
//
//	if errors.Is(err, ctx.Canceled) { … return … }; log   // the arm ends in a return
//	if errors.Is(err, ctx.Canceled) { abort = true; continue }; log
//	if errors.Is(err, ctx.Canceled) { … } else { log }    // guarded else
//	if !errors.Is(err, ctx.Canceled) { log }              // negated guard
//
// The second is "record the abort, then drain" (breadth.go sets
// aborted/abortErr and cancels the remaining fetches), so a
// continue/break counts only when the arm also ASSIGNS.
//
// The same classification written as a clause of a switch with no tag is
// judged the same way, by the body of the clause:
//
//	case errors.Is(err, ctx.Canceled): … return …
//	case errors.Is(err, ctx.Canceled): abort = true; continue
//	case !errors.Is(err, ctx.Canceled): log               // negated guard
//
// A negated classification guards only a log inside its own arm. A failure
// log inside the arm of one that is NOT negated is a failure logged on
// shutdown, whatever the arm does next: the cancellation runs that arm.
//
// An arm that leaves guards only a log in the block its statement is one of
// (blockOf). An `if` nested in a block the log is not in, that is under a
// further condition, in a loop body, in another clause or in a function
// literal, runs on some paths only. A loop the arm leaves holds that block,
// so it holds the log too: a break never lands on the log, and a continue
// never comes to it when the loop is done.
//
// DECIDED (the safe direction): the else arm is the block right after
// `else`, or the body of an `else if`. A log in a later arm of the chain is
// not reached on a cancellation either, and is refused.
func logUnreachableOnCancel(b *shutdownBody, prodAt, logAt int, errVar string) bool {
	if guardedByAnotherErrorClass(b.text, prodAt, logAt, errVar) {
		return true
	}
	for _, at := range classifyRe.FindAllStringIndex(b.text[prodAt:logAt], -1) {
		site, ok := b.classificationSite(prodAt+at[0], prodAt+at[1])
		if !ok {
			continue // not a condition the audit reads: it classifies nothing
		}
		inArm := logAt > site.armStart && logAt < site.armEnd
		if site.negated {
			if inArm {
				return true
			}
			continue
		}
		if inArm {
			continue // the cancellation runs this arm, and the log is in it
		}
		if logAt > site.blockStart && logAt < site.blockEnd && b.armLeaves(site.arm) {
			return true
		}
		if logAt > site.elseStart && logAt < site.elseEnd {
			return true
		}
	}
	return false
}

// cancelSite is a classification the audit can read: what runs when its
// condition holds.
type cancelSite struct {
	negated              bool       // written `!errors.Is(…)` or `ctx.Err() == nil`: the arm runs when there is NO cancellation
	arm                  []ast.Stmt // the block of the if, or the body of the clause
	armStart, armEnd     int        // the extent of the arm in the body's text
	elseStart, elseEnd   int        // the block right after `else`; equal when there is none
	blockStart, blockEnd int        // the block the if or the switch is a statement of
}

// classificationSite reads the classification spelled at [start, end) of the
// body: whether the audit can read it, and what runs when it holds.
//
// It is read only where it is TESTED: an operand of the condition of an `if`
// (an `else if` too), or of a `case` of a switch that has no tag, joined to
// the rest of the condition by `&&`, `||` and parentheses. A `!` written on
// the classification itself makes it negated, and `ctx.Err() == nil` is
// negated as written. A negated one is read only when nothing is joined to
// it by `||`: `a || !errors.Is(…)` runs its arm on a cancellation whenever a
// holds.
//
// Everywhere else it classifies nothing, and a log after it is reported:
// held in a variable (the init statement of an `if` too), passed to a call,
// returned, compared, the tag of a switch, a case of a switch that has a
// tag, under a `!` that is written on a group, or text in a string literal.
// The audit follows no value.
//
// DECIDED (the safe direction, as for the shapes isConjunct refuses): three
// shapes this refuses DO guard: `stopped := errors.Is(…)` then `if stopped {
// return }`; `switch true { case ctx.Err() != nil: return }`; and `if
// !(errors.Is(…)) { log }`. None is in the tree. Do not widen the reading to
// admit them one spelling at a time.
//
// KNOWN LIMITS. A classification that is not negated is read
// under `&&` too, although the other operand may be false on a cancellation
// (`if ctx.Err() != nil && verbose { return }`): the collectors write `err
// != nil && (errors.Is(err, context.Canceled) || ctx.Err() != nil)`, and the
// audit cannot tell the two apart. An `else if`, and a clause after the
// first, is read although an earlier arm may run in its place. And the
// `errors.Is` is not tied to the error the log carries.
func (b *shutdownBody) classificationSite(start, end int) (site cancelSite, ok bool) {
	read := b.exprHolding(start, end)
	if cmp, isCmp := read.(*ast.BinaryExpr); isCmp && cmp.Op == token.EQL {
		site.negated = true // `ctx.Err() == nil`: the context is not cancelled
	}
	var cond ast.Node = read
	widened := false
climb:
	for {
		switch up := b.parents[cond].(type) {
		case *ast.ParenExpr:
		case *ast.BinaryExpr:
			if up.Op != token.LAND && up.Op != token.LOR {
				break climb
			}
			widened = widened || up.Op == token.LOR
		case *ast.UnaryExpr:
			if up.Op != token.NOT || cond != ast.Node(read) {
				return site, false // a `!` on a group is not read
			}
			site.negated = true
		default:
			break climb
		}
		cond = b.parents[cond]
	}
	if site.negated && widened {
		return site, false
	}
	switch owner := b.parents[cond].(type) {
	case *ast.IfStmt:
		site.arm = owner.Body.List
		site.armStart, site.armEnd = b.span(owner.Body)
		switch after := owner.Else.(type) {
		case *ast.BlockStmt:
			site.elseStart, site.elseEnd = b.span(after)
		case *ast.IfStmt:
			site.elseStart, site.elseEnd = b.span(after.Body)
		}
		site.blockStart, site.blockEnd = b.span(b.blockOf(owner))
		return site, true
	case *ast.CaseClause:
		// The clause's parent is the switch's block.
		if sw, isSwitch := b.parents[b.parents[owner]].(*ast.SwitchStmt); isSwitch && sw.Tag == nil {
			site.arm = owner.Body
			site.armStart, site.armEnd = b.span(owner)
			site.blockStart, site.blockEnd = b.span(b.blockOf(sw))
			return site, true
		}
	}
	return site, false
}

// blockOf returns what a statement is one of the statements of: a block, or
// a clause of a switch or a select. An `else if` is where the first `if` of
// its chain is, and a labelled statement where its label is.
func (b *shutdownBody) blockOf(stmt ast.Node) ast.Node {
	for {
		switch up := b.parents[stmt].(type) {
		case *ast.IfStmt, *ast.LabeledStmt:
			stmt = up
		default:
			return up
		}
	}
}

// exprHolding returns the innermost expression that holds [start, end): for
// the text of a classification, the call or the comparison it spells. nil
// when no expression holds it.
func (b *shutdownBody) exprHolding(start, end int) ast.Expr {
	var found ast.Expr
	ast.Inspect(b.root, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		if s, e := b.span(n); s > start || e < end {
			return false
		}
		if x, isExpr := n.(ast.Expr); isExpr {
			found = x
		}
		return true
	})
	return found
}

// armLeaves reports whether the arm of a classification ends by leaving, so
// that nothing after it in its block runs on a cancellation:
//
//   - its last statement is a return; or
//   - its last statement is a continue or a break that leaves a `for` loop,
//     and the arm records the abort (recordsAbort).
//
// A jump is judged by what it leaves (leavesLoop). A break in a clause of a
// switch or a select, or in an `if` directly inside one, leaves only that
// statement, and what follows it runs.
//
// Only the LAST statement counts. A return under a further condition runs on
// some paths only, a return in a function literal is that function's, and a
// jump inside a loop of the arm leaves that loop.
//
// DECIDED (the safe direction): an arm that always leaves without ending in
// one of those statements (an inner `if` whose two arms both return, a
// panic, a goto) is refused. So is a clause that leaves its switch without
// leaving the function even where the log could not be reached: an empty
// cancelled clause with the log in a later clause, and a `fallthrough` into
// a clause that returns. Telling those from a clause that falls through into
// the log needs the whole switch; an arm that ends in a return says it on
// its own.
func (b *shutdownBody) armLeaves(arm []ast.Stmt) bool {
	if len(arm) == 0 {
		return false
	}
	switch last := arm[len(arm)-1].(type) {
	case *ast.ReturnStmt:
		return true
	case *ast.BranchStmt:
		return b.leavesLoop(last) && recordsAbort(arm)
	}
	return false
}

// leavesLoop reports whether a jump is a continue or a break that leaves a
// `for` loop: the nearest loop around it, unless the jump stops before that
// loop. A bare break stops at the nearest switch or select. A labelled jump
// stops at the statement its label names, which is a loop it leaves or
// starts again, or a switch or select it leaves.
func (b *shutdownBody) leavesLoop(jump *ast.BranchStmt) bool {
	if jump.Tok != token.CONTINUE && jump.Tok != token.BREAK {
		return false
	}
	for up := b.parents[jump]; up != nil; up = b.parents[up] {
		switch stmt := up.(type) {
		case *ast.ForStmt, *ast.RangeStmt:
			return true
		case *ast.SwitchStmt, *ast.TypeSwitchStmt, *ast.SelectStmt:
			if jump.Label == nil && jump.Tok == token.BREAK {
				return false
			}
		case *ast.LabeledStmt:
			if jump.Label != nil && stmt.Label.Name == jump.Label.Name {
				return false // its label names a switch or a select, and no loop is around the jump inside it
			}
		}
	}
	return false
}

// recordsAbort reports whether the arm holds an assignment or an increment
// statement of its own: what a later statement reads to know the work was
// cut short. One inside a function literal runs later or never, and the
// variable of a range loop records nothing.
func recordsAbort(arm []ast.Stmt) bool {
	found := false
	for _, stmt := range arm {
		ast.Inspect(stmt, func(n ast.Node) bool {
			switch n.(type) {
			case *ast.FuncLit:
				return false
			case *ast.AssignStmt, *ast.IncDecStmt:
				found = true
			}
			return !found
		})
	}
	return found
}

// guardedByAnotherErrorClass reports a log that a cancellation cannot reach
// because it sits inside an arm keyed on ANOTHER error class (worklist §4,
// v0.29.68: the wider shutdownLogRe made three such logs visible): the
// enclosing `if errors.Is(<err>, <sentinel>) {` with a sentinel that is not
// context.Canceled — a cancellation is never that sentinel — or a preceding
// `if <err> == nil || !<isPredicate>(<err>) { return … }`, after which the
// log runs only when the predicate held (a predicate on the error names a
// failure class, which a cancellation is not). Either way the arm itself
// is the classification. Both tests bind to the LOG's error variable, and
// a NEGATED sentinel arm (`!errors.Is(err, X)`) is no guard — a cancelled
// error is not X, so the negation holds and the log is reached (batch 7b
// review round 1: the first cut accepted a negated arm, a sentinel tested
// on another variable and a predicate on another variable; fixtures in
// TestShutdownExemptionShapes).
//
// Round 2 of the same review: the match must sit in an `if` HEADER (a
// `case` clause is not one), and the header's boolean structure decides —
// a sentinel arm widened by a top-level `||` (`errors.Is(err, X) || err !=
// nil`) is reached by a cancellation, and an early return narrowed by a
// top-level `&&` (`!isX(err) && retries > 3`) may not return at all.
//
// PR #218 review D6: the early return counts only as a SIBLING statement
// preceding the log in the log's own block (nested in another if or a loop
// body it runs on some paths only), and only when the predicate names
// another class — a name containing cancel, shutdown or context (any case)
// lets exactly the cancellation through to the log.
//
// PR #218 fix review r1 F3: two more some-paths-only shapes are refused. An
// `} else if …` header sits in the log's block but runs only when the prior
// condition was false; and a guard inside a switch's case clause shares the
// switch's brace with every other clause, so it counts only when the log is
// in the SAME clause. DECIDED (the safe direction): an early return that
// dominates a log nested one block deeper (`if err == nil || !isX(err) {
// return }` then `if verbose { log }`) does guard it, but is refused — the
// sibling test cannot tell that shape from the nested-guard escapes above,
// and a later round must not widen it.
func guardedByAnotherErrorClass(body string, prodAt, logAt int, errVar string) bool {
	span := body[prodAt:logAt]
	for _, m := range sentinelArmRe.FindAllStringSubmatchIndex(span, -1) {
		negated, v, sentinel := span[m[2]:m[3]] != "", span[m[4]:m[5]], span[m[6]:m[7]]
		if negated || v != errVar || sentinel == "context.Canceled" {
			continue
		}
		header, brace, ok := ifHeader(body, prodAt+m[0])
		if !ok || !isConjunct(header, "errors.Is("+v+", "+sentinel+")") {
			continue
		}
		start, end, ok := enclosingBlock(body, brace)
		if ok && logAt > start && logAt < end {
			return true
		}
	}
	for _, m := range negatedPredicateRe.FindAllStringSubmatchIndex(span, -1) {
		if span[m[4]:m[5]] != errVar || namesCancellation(span[m[2]:m[3]]) {
			continue
		}
		header, brace, ok := ifHeader(body, prodAt+m[0])
		if !ok || hasTopLevelOp(header, "&&") {
			continue
		}
		// The early return guards the log only as a SIBLING statement in the
		// log's own block (PR #218 review D6): nested in another if or a
		// loop body, it runs only on some paths and the log is reached on
		// the others.
		if strings.HasPrefix(strings.TrimSpace(header), "} else if") {
			continue // runs only when the prior condition was false (F3)
		}
		ifAt := brace - len(header) + strings.Index(header, "if")
		open := innermostOpenBrace(body, ifAt)
		if open != innermostOpenBrace(body, logAt) {
			continue
		}
		if caseClauseAt(body, open, ifAt) != caseClauseAt(body, open, logAt) {
			continue // another case clause of the same switch (F3)
		}
		start, end, ok := enclosingBlock(body, brace)
		if ok && end < logAt && strings.Contains(body[start:end+1], "return") {
			return true
		}
	}
	return false
}

// caseClauseAt returns the offset of the last `case …:` or `default:`
// label at the top level of the block opened at open that precedes at, or
// -1 when there is none (the block is not a switch or select body, or at
// precedes its first clause). Two offsets in one block share a clause
// exactly when the results are equal (PR #218 fix review r1 F3).
func caseClauseAt(body string, open, at int) int {
	label := -1
	depth := 0
	lineStart := open + 1
	for i := open + 1; i < at; i++ {
		switch body[i] {
		case '{':
			depth++
		case '}':
			depth--
		case '\n':
			lineStart = i + 1
			continue
		}
		if depth == 0 && startsClauseLabel(body, lineStart, i) {
			label = i
		}
	}
	return label
}

// startsClauseLabel reports whether a `case …:` or `default:` label opens at
// offset i, the first text of its line (lineStart is that line's offset).
func startsClauseLabel(body string, lineStart, i int) bool {
	if strings.TrimSpace(body[lineStart:i]) != "" {
		return false
	}
	rest := body[i:]
	return strings.HasPrefix(rest, "case ") || strings.HasPrefix(rest, "default:")
}

// namesCancellation reports whether a predicate's name (package qualifier
// included) is about cancellation — cancel, shutdown or context, in any
// case. `if err == nil || !isCanceled(err) { return }` lets exactly the
// cancellation through to the log, so such a predicate is no other error
// class (PR #218 review D6).
func namesCancellation(name string) bool {
	lower := strings.ToLower(name)
	for _, w := range []string{"cancel", "shutdown", "context"} {
		if strings.Contains(lower, w) {
			return true
		}
	}
	return false
}

// innermostOpenBrace returns the offset of the `{` of the innermost block
// enclosing offset at, or -1 at the top level of body. Like enclosingBlock
// it counts braces in comment-stripped source and does not skip string
// literals; a brace inside a string can only misplace a guard, and a
// misplaced guard is refused (the safe direction).
func innermostOpenBrace(body string, at int) int {
	depth := 0
	for i := at - 1; i >= 0; i-- {
		switch body[i] {
		case '}':
			depth++
		case '{':
			if depth == 0 {
				return i
			}
			depth--
		}
	}
	return -1
}

// ifHeader returns the `if` header that contains offset at — from the `if`
// (or `} else if`) that opens its line to the `{` that closes it — and the
// offset of that brace. A match on a line that does not start an if
// statement (a `case` clause, a plain expression) is not a header.
func ifHeader(body string, at int) (header string, brace int, ok bool) {
	lineStart := strings.LastIndex(body[:at], "\n") + 1
	// at may sit on the whitespace before the condition (the sentinel regex
	// admits leading spaces), so the lead is compared trimmed.
	lead := strings.TrimSpace(body[lineStart:at])
	if lead != "if" && !strings.HasPrefix(lead, "if ") && lead != "} else if" && !strings.HasPrefix(lead, "} else if ") {
		return "", 0, false
	}
	depth := 0
	for i := at; i < len(body); i++ {
		switch body[i] {
		case '(':
			depth++
		case ')':
			depth--
		case '{':
			if depth == 0 {
				return body[lineStart:i], i, true
			}
		case '\n':
			return "", 0, false
		}
	}
	return "", 0, false
}

// isConjunct reports whether want is, byte for byte, one of the top-level
// `&&`-joined conjuncts of the if header's condition (the text after the
// last top-level `;`, before the brace). Exactness is the guard (batch 7b
// review round 3): `errors.Is(err, X) == false`, `!= true`, `x := errors.Is(
// err, X); !x` and `!(errors.Is(err, X))` are all reached by a cancellation,
// and none is the bare call as a conjunct; a top-level `||` makes the whole
// condition one disjunction, in which the call is not a conjunct either.
// DECIDED (round 4): the shapes this refuses although they DO guard —
// `if (errors.Is(err, X)) {`, a no-space `errors.Is(err,X)` (gofmt forbids
// it), a multi-line header, a `;` inside a string outside parentheses — are
// reported as violations, the safe direction; none is in the corpus, and a
// later round must not widen the exemption to admit them.
func isConjunct(header, want string) bool {
	cond := header
	if i := strings.Index(cond, "if "); i >= 0 {
		cond = cond[i+3:]
	}
	if i := lastTopLevel(cond, ";"); i >= 0 {
		cond = cond[i+1:]
	}
	if hasTopLevelOp(cond, "||") {
		return false
	}
	for _, part := range splitTopLevel(cond, "&&") {
		if strings.TrimSpace(part) == want {
			return true
		}
	}
	return false
}

// lastTopLevel returns the offset of the last occurrence of op outside every
// parenthesis, or -1.
func lastTopLevel(s, op string) int {
	depth, last := 0, -1
	for i := 0; i+len(op) <= len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && s[i:i+len(op)] == op {
			last = i
		}
	}
	return last
}

// splitTopLevel splits s on op outside every parenthesis.
func splitTopLevel(s, op string) []string {
	var parts []string
	depth, start := 0, 0
	for i := 0; i+len(op) <= len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && s[i:i+len(op)] == op {
			parts = append(parts, s[start:i])
			start = i + len(op)
			i += len(op) - 1
		}
	}
	return append(parts, s[start:])
}

// hasTopLevelOp reports whether the boolean operator op appears in header
// outside every parenthesis.
func hasTopLevelOp(header, op string) bool {
	depth := 0
	for i := 0; i+len(op) <= len(header); i++ {
		switch header[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && header[i:i+len(op)] == op {
			return true
		}
	}
	return false
}

var (
	// `[!]errors.Is(<err>, <sentinel>)`: the negation, the error variable
	// and the sentinel are the submatches.
	sentinelArmRe = regexp.MustCompile(`(!?)\s*errors\.Is\((\w+),\s*([\w.]+)\)`)
	// `!isSomething(<err>)` or `!IsSomething(<err>)`: a negated predicate on the
	// error, whose enclosing block returns (the early-return shape). The
	// submatches are the predicate's name (qualifier included) and the error.
	negatedPredicateRe = regexp.MustCompile(`!\s*((?:\w+\.)?[iI]s\w*)\((\w+)\)`)

	// Two spellings make a log unreachable on cancel, and BOTH are in
	// the tree. `errors.Is(err, context.Canceled)` classifies the error;
	// `ctx.Err() != nil` asks the context directly — which a worker loop
	// prefers, because it catches the cancel however the error surfaced
	// (an exec'd child reports `signal: killed`, never context.Canceled
	// — the pass-35 lesson). Recognising only the first would have
	// reported ~60 already-correct sites as violations.
	//
	// Three more are read since the ratchet covers the whole program, each
	// in the tree before it did:
	//
	//   - `ctx.Err() == nil` is the second spelling turned round: it holds
	//     when the context is NOT cancelled, so it is read as a negated
	//     classification, and guards only a log inside its own arm.
	//   - `errors.Is(ctx.Err(), context.Canceled)` asks the context and tells
	//     a stop from a deadline the code set itself. The first argument may
	//     hold one call; a deeper one is not read.
	//   - `httpserver.RequestEnded(ctx, err)` is how a request path tells its
	//     own end (the client left, or the request's bound fired) from a
	//     failure: the one function for that, so the audit reads it and no
	//     request path needs a second spelling.
	//
	// The context is always spelled `ctx`, the whole name (a field s.ctx
	// too). A classification on a context of another name (hbCtx, tctx) is
	// not read: a step's own timeout context has one, and a log guarded by
	// it would hide the timeout. Until the audit read context names in any
	// case, the search had no word boundary and read `tctx.Err() != nil`.
	classifyRe = regexp.MustCompile(`errors\.Is\((?:[^()]|\([^()]*\))*context\.Canceled\)|\bctx\.Err\(\)\s*[!=]=\s*nil|httpserver\.RequestEnded\((?:[^()]|\([^()]*\))*\)`)
)

// enclosingBlock brace-matches the first `{` at or after from.
func enclosingBlock(body string, from int) (start, end int, ok bool) {
	open := strings.Index(body[from:], "{")
	if open < 0 {
		return 0, 0, false
	}
	start = from + open
	depth := 0
	for i := start; i < len(body); i++ {
		switch body[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return start, i, true
			}
		}
	}
	return 0, 0, false
}

// producerOffset finds the nearest assignment to v before the log: the
// statement that produced the log's error. It is found in the text, and
// producerNamesContext reads it in the tree.
//
// A KNOWN LIMIT: the NEAREST textual assignment is taken as the producer. An
// assignment that wraps or redacts the error (err = redact(err)), a second
// step that reuses the variable (if err == nil { err = decode(rows) }) or a
// shadowed err in a nested block hides the context-bound call before it, and
// the log is then not examined. The HTTP layer's two retry warnings are
// behind such a line; their quiet stop is held by a behavioural test, not by
// this scan.
func producerOffset(body string, upto int, v string) (int, bool) {
	assign := regexp.MustCompile(`\b` + regexp.QuoteMeta(v) + `\s*(?::=|=)[^=]`)
	locs := assign.FindAllStringIndex(body[:upto], -1)
	if len(locs) == 0 {
		return 0, false
	}
	return locs[len(locs)-1][0], true
}

// producerNamesContext reports whether the statement at prodAt, the one that
// produced a log's error, names a context. Only such an error can be a
// shutdown's: a parse error is not one.
//
// The statement is read whole, from the tree, for the contexts it names
// (contextsOf). Until then the audit only searched the statement's first
// line for the letters `ctx` in lower case: a call on relCtx, hbCtx or
// shutdownCtx alone, on a context under another name (detached, parent), on
// r.Context(), or with its context on a later line, was not bound to a
// context, and the log after it was never examined.
//
// That search of the first line still binds a statement, exactly as it did:
// the tree's reading adds to it and takes nothing from it, so no log the
// audit examined before is passed over now. It is also what reads a
// statement the tree cannot place (the text matched inside a string).
//
// DECIDED (the safe direction): the first line is text, so the letters in a
// string literal on it bind the statement too, as they always did, and so
// does a context named on that line after the statement (`if err := run();
// err != nil && ctx.Err() == nil`). A wrong yes costs a log that is examined
// and must classify or be reviewed; a wrong no is a log nobody reads.
func (b *shutdownBody) producerNamesContext(prodAt int) bool {
	line := b.text[prodAt:]
	if end := strings.Index(line, "\n"); end >= 0 {
		line = line[:end]
	}
	if strings.Contains(line, "ctx") {
		return true
	}
	values, _, found := b.producingValues(prodAt)
	return found && len(b.contextsOf(values)) > 0
}

// producingValues returns what the statement at prodAt computes: the right
// side of the assignment, or the values of the declaration, whose left side
// holds that offset, or the expression a `for ... range` runs over when the
// offset is in its key and value. ranged says it is the last. found is false
// when no such statement holds the offset. A statement around it (the
// assignment of a function literal the producer sits in) is not the
// producer.
func (b *shutdownBody) producingValues(prodAt int) (values []ast.Expr, ranged, found bool) {
	holds := func(first, last ast.Node) bool {
		start, _ := b.span(first)
		_, end := b.span(last)
		return start <= prodAt && prodAt < end
	}
	ast.Inspect(b.root, func(n ast.Node) bool {
		if n == nil {
			return false
		}
		if s, e := b.span(n); s > prodAt || e <= prodAt {
			return false
		}
		switch x := n.(type) {
		case *ast.AssignStmt:
			if holds(x.Lhs[0], x.Lhs[len(x.Lhs)-1]) {
				values, ranged, found = x.Rhs, false, true
			}
		case *ast.ValueSpec:
			if holds(x.Names[0], x.Names[len(x.Names)-1]) {
				values, ranged, found = x.Values, false, true
			}
		case *ast.RangeStmt:
			last := x.Value
			if last == nil {
				last = x.Key
			}
			if x.Key != nil && holds(x.Key, last) {
				values, ranged, found = []ast.Expr{x.X}, true, true
			}
		}
		return true
	})
	return values, ranged, found
}

// contextsOf returns the contexts that values name: every expression in them
// the audit reads as a context. It is the one reading of that, for the
// producer rule (a statement that names none is not bound by the tree) and
// for the background rule (every one named must be out of a stop's reach).
//
// A context is:
//
//   - an identifier whose name holds `ctx` in any case (holdsCtx): ctx,
//     relCtx, hbCtx, shutdownCtx, gctx, a field (s.ctx, w.runCtx);
//   - an identifier the body declares as a context under any name
//     (declaredContext): `detached := context.WithoutCancel(ctx)`, a
//     parameter `parent context.Context`;
//   - a context made in the statement: a call of the context package that
//     returns one, or of signal.NotifyContext (contextConstructor), and a
//     selector named Context that is called or handed to a call
//     (r.Context(), cmd.Context()).
//
// What context.WithoutCancel is given is not read: it cannot end the context
// that call makes.
//
// DECIDED (the safe direction): a name that merely holds the letters (a
// field Octx, a method PingWithCtx) is read as a context. The audit has no
// types, so it cannot tell, and the cost of a wrong yes is a log that is
// examined and must classify or be reviewed; the cost of a wrong no is a log
// nobody reads. Text in a string literal is not a name here: to the
// background rule a statement that spells ctx only in a string names no
// context, and is refused.
//
// KNOWN LIMITS. A context under another name that the body does not declare
// as one is not read: a field (s.base), a package-level variable, the result
// of another call (`base := s.baseContext()`), a variable that is declared
// empty and filled later. Nor is a value that carries a context inside it
// (the rows of a query, a command built with exec.CommandContext).
func (b *shutdownBody) contextsOf(values []ast.Expr) []ast.Expr {
	var contexts []ast.Expr
	for _, value := range values {
		ast.Inspect(value, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				if contextConstructor(x) {
					contexts = append(contexts, x)
				}
				if detachedContext(x) {
					return false
				}
			case *ast.SelectorExpr:
				if _, called := b.parents[x].(*ast.CallExpr); called && x.Sel.Name == "Context" {
					contexts = append(contexts, x)
				}
			case *ast.Ident:
				if holdsCtx(x.Name) || declaredContext(x) {
					contexts = append(contexts, x)
				}
			}
			return true
		})
	}
	return contexts
}

// holdsCtx reports whether a name holds the letters `ctx`, in any case.
func holdsCtx(name string) bool {
	return strings.Contains(strings.ToLower(name), "ctx")
}

// contextConstructor reports whether call makes a context: one of the
// context package's functions that return one (Background, TODO and the With
// family; Cause and AfterFunc return something else), or
// signal.NotifyContext. The package is the imported one, not a variable of
// its name.
func contextConstructor(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Obj != nil {
		return false
	}
	switch pkg.Name {
	case "context":
		return sel.Sel.Name == "Background" || sel.Sel.Name == "TODO" || strings.HasPrefix(sel.Sel.Name, "With")
	case "signal":
		return sel.Sel.Name == "NotifyContext"
	}
	return false
}

// declaredContext reports whether the body declares the variable or
// parameter id names as a context: with the type context.Context, or with a
// value that is one (madeContext). Only the declaration is read, never a
// later assignment. It ends: a declaration's value can name only what was
// declared before it.
func declaredContext(id *ast.Ident) bool {
	obj := id.Obj
	if obj == nil || obj.Kind != ast.Var {
		return false
	}
	switch decl := obj.Decl.(type) {
	case *ast.Field:
		return isContextType(decl.Type)
	case *ast.ValueSpec:
		if isContextType(decl.Type) {
			return true
		}
		for i, name := range decl.Names {
			if name.Obj == obj {
				return madeContext(decl.Values, len(decl.Names), i)
			}
		}
	case *ast.AssignStmt:
		for i, l := range decl.Lhs {
			if name, ok := l.(*ast.Ident); ok && name.Obj == obj {
				return madeContext(decl.Rhs, len(decl.Lhs), i)
			}
		}
	}
	return false
}

// isContextType reports whether a type is written context.Context. Where a
// type stands, only a package can come before the dot, so the name is not
// checked against a variable of the same name.
func isContextType(t ast.Expr) bool {
	sel, ok := t.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Context" {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "context"
}

// madeContext reports whether the name at position at of a declaration of
// names names is given a context. What it is given is its own value, or the
// first result of the one call that fills every name. That is a context when
// it is a call that makes one (contextConstructor), a call of a method named
// Context, another context name, or a field whose name holds the letters.
func madeContext(values []ast.Expr, names, at int) bool {
	var value ast.Expr
	switch {
	case len(values) == names:
		value = values[at]
	case len(values) == 1 && at == 0:
		value = values[0]
	default:
		return false
	}
	switch x := value.(type) {
	case *ast.CallExpr:
		if contextConstructor(x) {
			return true
		}
		sel, ok := x.Fun.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "Context"
	case *ast.Ident:
		return holdsCtx(x.Name) || declaredContext(x)
	case *ast.SelectorExpr:
		return holdsCtx(x.Sel.Name)
	}
	return false
}

// TestShutdownExemptionShapes drives guardedByAnotherErrorClass through the
// shapes batch 7b review round 1 found it accepting, and the two it is for
// (and, since PR #218 review D7, findShutdownLogs through a doubly nested
// argument).
// Each body has one failure log; the verdict is whether a cancellation can
// reach it.
func TestShutdownExemptionShapes(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		unreachable bool
	}{
		{"sentinel arm on the log's error", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		logger.Warn("no row", "error", err)
	}
`, true},
		{"negated sentinel arm: a cancelled error is not ErrNoRows, so the log is reached", `
	err := s.store.Ping(ctx)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel tested on another variable", `
	err := s.store.Ping(ctx)
	if errors.Is(other, pgx.ErrNoRows) {
		if err != nil {
			logger.Warn("ping failed", "error", err)
		}
	}
`, false},
		{"early return on a negated predicate of the log's error", `
	err := sendBatch(ctx, b)
	if err == nil || !isStalePreparedStatement(err) {
		return err
	}
	logger.Warn("stale prepared statement — retrying", "error", err)
`, true},
		{"negated predicate on another variable", `
	err := sendBatch(ctx, b)
	if !isSPDXLicense(id) {
		return err
	}
	if err != nil {
		logger.Warn("send failed", "error", err)
	}
`, false},
		// Round 2: the header's structure, not the token.
		{"sentinel arm widened by || with the canceled sentinel", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, context.Canceled) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel arm widened by || err != nil", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) || err != nil {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel arm widened by || another predicate", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) || isTransient(err) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"a case clause is not an if header", `
	err := s.store.Ping(ctx)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil
	default:
		if err != nil {
			logger.Warn("ping failed", "error", err)
		}
	}
`, false},
		{"early return narrowed by &&", `
	err := sendBatch(ctx, b)
	if !isStalePreparedStatement(err) && retries > 3 {
		return err
	}
	logger.Warn("stale prepared statement — retrying", "error", err)
`, false},
		{"a switch on the sentinel test is not an if header", `
	err := s.store.Ping(ctx)
	switch errors.Is(err, pgx.ErrNoRows) {
	case false:
		logger.Warn("ping failed", "error", err)
	}
`, false},
		// Round 3: negations of the call itself, and an init-clause alias.
		{"sentinel compared == false", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) == false {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel compared != true", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) != true {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel through an init-clause alias, negated", `
	err := s.store.Ping(ctx)
	if x := errors.Is(err, pgx.ErrNoRows); !x {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel negated in parentheses", `
	err := s.store.Ping(ctx)
	if !(errors.Is(err, pgx.ErrNoRows)) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"sentinel through an init-clause alias, plain", `
	err := s.store.Ping(ctx)
	if x := errors.Is(err, pgx.ErrNoRows); x {
		logger.Warn("no row", "error", err)
	}
`, false},
		{"parenthesised whole sentinel test (decided: refused, the safe direction)", `
	err := s.store.Ping(ctx)
	if (errors.Is(err, pgx.ErrNoRows)) {
		logger.Warn("no row", "error", err)
	}
`, false},
		{"sentinel arm narrowed by && is still a guard", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) && strict {
		logger.Warn("no row", "error", err)
	}
`, true},
		{"early return widened by || is still a return", `
	err := sendBatch(ctx, b)
	if err == nil || !isStalePreparedStatement(err) || tooMany(err) {
		return err
	}
	logger.Warn("stale prepared statement — retrying", "error", err)
`, true},
		// PR #218 review D6: the early return must be a sibling of the log
		// in the same block, and the predicate must name another class.
		{"early return nested in another if does not guard the log", `
	err := sendBatch(ctx, b)
	if retrying {
		if err == nil || !isStalePreparedStatement(err) {
			return err
		}
	}
	logger.Warn("stale prepared statement — retrying", "error", err)
`, false},
		{"early return inside a loop body does not guard a log after the loop", `
	err := sendBatch(ctx, b)
	for _, x := range xs {
		if err == nil || !isStalePreparedStatement(err) {
			return err
		}
	}
	logger.Warn("stale prepared statement — retrying", "error", err)
`, false},
		{"sibling early return inside the same nested block still guards", `
	if retrying {
		err := sendBatch(ctx, b)
		if err == nil || !isStalePreparedStatement(err) {
			return err
		}
		logger.Warn("stale prepared statement — retrying", "error", err)
	}
`, true},
		{"a predicate naming cancellation is not another class", `
	err := sendBatch(ctx, b)
	if err == nil || !isCanceled(err) {
		return err
	}
	logger.Warn("cancelled", "error", err)
`, false},
		{"a predicate naming shutdown is not another class", `
	err := sendBatch(ctx, b)
	if err == nil || !IsShutdownErr(err) {
		return err
	}
	logger.Warn("shutting down", "error", err)
`, false},
		{"a predicate naming the context is not another class", `
	err := sendBatch(ctx, b)
	if err == nil || !ctxutil.IsContextErr(err) {
		return err
	}
	logger.Warn("context ended", "error", err)
`, false},
		// PR #218 fix review r1 F3: an else-if runs only when the prior
		// condition was false, and a case body shares the switch's brace
		// with every other case.
		{"early return in an else-if arm does not guard the log", `
	err := sendBatch(ctx, b)
	if retrying {
		wait()
	} else if err == nil || !isStalePreparedStatement(err) {
		return err
	}
	logger.Warn("stale prepared statement — retrying", "error", err)
`, false},
		{"early return in another case clause does not guard the log", `
	err := sendBatch(ctx, b)
	switch mode {
	case 1:
		if err == nil || !isStalePreparedStatement(err) {
			return err
		}
	case 2:
		logger.Warn("stale prepared statement — retrying", "error", err)
	}
`, false},
		{"early return in the log's own case clause still guards", `
	err := sendBatch(ctx, b)
	switch mode {
	case 1:
		wait()
	case 2:
		if err == nil || !isStalePreparedStatement(err) {
			return err
		}
		logger.Warn("stale prepared statement — retrying", "error", err)
	}
`, true},
		{"an outer early return dominating a log one block deeper (decided: refused, the safe direction)", `
	err := sendBatch(ctx, b)
	if err == nil || !isStalePreparedStatement(err) {
		return err
	}
	if verbose {
		logger.Warn("stale prepared statement — retrying", "error", err)
	}
`, false},
		// PR #218 review D7: a log whose arguments nest parentheses two deep
		// before the error attribute is still examined.
		{"doubly nested parentheses before the error attribute", `
	err := s.store.Ping(ctx)
	logger.Warn("ping failed", "items", len(x.Items()), "body", truncateForLog([]byte(s), n), "error", err)
`, false},
	}
	for _, tc := range cases {
		if got := shutdownFixtureVerdict(t, tc.name, tc.body); got != tc.unreachable {
			t.Errorf("%s: unreachable on cancel = %v; want %v", tc.name, got, tc.unreachable)
		}
	}
}

// shutdownFixtureT is what shutdownFixtureVerdict needs of a *testing.T.
type shutdownFixtureT interface {
	Helper()
	Fatalf(format string, args ...any)
}

// shutdownFixtureVerdict runs the audit's own steps over a fixture body that
// holds exactly one failure log, and reports whether a cancellation cannot
// reach that log. A fixture the audit cannot judge fails the test.
func shutdownFixtureVerdict(t shutdownFixtureT, name, body string) bool {
	t.Helper()
	unreachable, err := shutdownVerdictOf(body)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return unreachable
}

// shutdownVerdictOf is shutdownFixtureVerdict's judgement of one fixture. It
// answers with an error, never with a verdict, for a fixture it cannot judge:
// one that does not hold exactly one failure log, whose error has no
// ctx-bound producer, or that does not parse.
func shutdownVerdictOf(body string) (unreachable bool, err error) {
	logs := findShutdownLogs(body)
	if len(logs) != 1 {
		return false, fmt.Errorf("fixture has %d failure logs; want one", len(logs))
	}
	log := logs[0]
	prodAt, ok := producerOffset(body, log.at, log.errVar)
	if !ok {
		return false, fmt.Errorf("fixture's producer not found")
	}
	parsed, err := parseShutdownBody(body)
	if err != nil {
		return false, fmt.Errorf("fixture does not parse: %w", err)
	}
	if !parsed.producerNamesContext(prodAt) {
		return false, fmt.Errorf("fixture's producer names no context")
	}
	return logUnreachableOnCancel(parsed, prodAt, log.at, log.errVar), nil
}

// TestShutdownCaseClauseShapes drives logUnreachableOnCancel through a
// classification written as a switch clause (`case ctx.Err() != nil:`). A
// clause has no brace of its own, so it is judged by its body: from its
// colon to the next `case` or `default` label at the same depth, or to the
// closing brace of the switch. Each body has one failure log; the verdict is
// whether a cancellation can reach it.
func TestShutdownCaseClauseShapes(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		unreachable bool
	}{
		// The clause itself must leave.
		{"a clause that returns, the log in a later clause", `
	err := s.store.Ping(ctx)
	switch {
	case errors.Is(err, context.Canceled):
		return nil
	case err != nil:
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"a clause that returns, the log after the switch", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a clause that only logs", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		logger.Warn("stopped", "error", err)
	}
`, false},
		{"a clause that logs and then returns: the log is in the cancelled arm", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		logger.Warn("stopped", "error", err)
		return nil
	}
`, false},
		// The blind spot: a clause used to be judged by the next braced block
		// anywhere after it, the far side of the log included.
		{"a clause that does not return, an unrelated returning block after the log", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		stopped++
	}
	logger.Warn("ping failed", "error", err)
	if other != nil {
		return other
	}
`, false},
		{"a clause that does not return, an unrelated returning block before the log", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		stopped++
	}
	if other != nil {
		return other
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a clause that logs, an unrelated returning block after it", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		logger.Warn("stopped", "error", err)
	}
	if other != nil {
		return other
	}
`, false},
		{"an empty cancelled clause, the log in a later clause (decided: refused, the clause itself must leave)", `
	err := s.store.Ping(ctx)
	switch {
	case errors.Is(err, context.Canceled):
	case err != nil:
		logger.Warn("ping failed", "error", err)
	}
`, false},
		// fallthrough: the clause is judged by its own body.
		{"a clause that falls through into the logging clause", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		fallthrough
	case err != nil:
		logger.Warn("ping failed", "error", err)
		return err
	}
`, false},
		{"a clause that falls through into a returning clause (decided: refused, judged by its own body)", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		fallthrough
	case stop:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		// default is a label like case: it ends the body before it.
		{"the cancelled clause returns, the log in the default clause", `
	err := s.store.Ping(ctx)
	switch {
	case errors.Is(err, context.Canceled):
		return nil
	default:
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"the default clause returns, the cancelled clause does not", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		stopped++
	default:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the next clause returns, the cancelled clause does not", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		stopped++
	case err == nil:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		// Nested switches: only a label at the depth of the clause ends it.
		{"the clause holds an inner switch and returns after it", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		switch mode {
		case 1:
			flush()
		case 2:
			drop()
		}
		return nil
	case err == nil:
		done++
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"an inner clause ends at the inner closing brace: the outer clause after it returns", `
	err := s.store.Ping(ctx)
	switch {
	case mode == 1:
		switch {
		case ctx.Err() != nil:
			stopped++
		}
		logger.Warn("ping failed", "error", err)
	case mode == 2:
		return nil
	}
`, false},
		{"an inner clause that returns", `
	err := s.store.Ping(ctx)
	switch {
	case mode == 1:
		switch {
		case ctx.Err() != nil:
			return nil
		}
		logger.Warn("ping failed", "error", err)
	case mode == 2:
		done++
	}
`, true},
		// A case list, and what else the expression may hold.
		{"a case list over two lines, the classification second", `
	err := s.store.Ping(ctx)
	switch {
	case stop,
		errors.Is(err, context.Canceled):
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"both spellings joined by ||", `
	err := s.store.Ping(ctx)
	switch {
	case err == nil:
		done++
	case errors.Is(err, context.Canceled) || ctx.Err() != nil:
		return err
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a slice colon and a string colon ahead of the classification", `
	err := s.store.Ping(ctx)
	switch {
	case name[1:] != "a:b" && errors.Is(err, context.Canceled):
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a brace in a string of the clause does not stretch its body", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		note("{")
	case err == nil:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"an opening brace in a string of an earlier clause does not hide the label", `
	err := s.store.Ping(ctx)
	switch {
	case mode == "{":
		flush()
	case ctx.Err() != nil:
		stopped++
	}
	logger.Warn("ping failed", "error", err)
	if other != nil {
		return other
	}
`, false},
		{"a closing brace in a string of an earlier clause does not hide the switch", `
	err := s.store.Ping(ctx)
	switch {
	case mode == "}":
		flush()
	case ctx.Err() != nil:
		stopped++
	}
	logger.Warn("ping failed", "error", err)
	if other != nil {
		return other
	}
`, false},
		{"the word return in a message of the clause is not a return", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		note("will return on the next pass")
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a case label in a raw string of the clause does not end its body", "\n" +
			"\terr := s.store.Ping(ctx)\n" +
			"\tswitch {\n" +
			"\tcase ctx.Err() != nil:\n" +
			"\t\tnote(`\n" +
			"\tcase other:\n" +
			"`)\n" +
			"\t\treturn nil\n" +
			"\t}\n" +
			"\tlogger.Warn(\"ping failed\", \"error\", err)\n", true},
		{"a word that ends in case, mid-line, is not a label", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		lowercase := strings.ToLower(name)
		note(lowercase)
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		// A negated classification: the log must sit in that clause.
		{"negated, the log inside the not-cancelled clause", `
	err := s.store.Ping(ctx)
	switch {
	case err != nil && !errors.Is(err, context.Canceled):
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"negated, the log after the switch", `
	err := s.store.Ping(ctx)
	switch {
	case !errors.Is(err, context.Canceled):
		failures++
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"negated, the log in another clause", `
	err := s.store.Ping(ctx)
	switch {
	case !errors.Is(err, context.Canceled):
		failures++
	case err != nil:
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"negated, the clause returns and the log is after the switch", `
	err := s.store.Ping(ctx)
	switch {
	case !errors.Is(err, context.Canceled):
		return err
	}
	logger.Warn("ping failed", "error", err)
`, false},
		// Record the abort and leave the iteration. A bare break leaves only
		// the switch.
		{"continue with a recorded abort", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			aborted = true
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"a bare continue", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"a break with a recorded abort leaves only the switch", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			aborted = true
			break
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"a labelled break with a recorded abort", `
walk:
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			aborted = true
			break walk
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"a labelled break that records nothing", `
walk:
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			break walk
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		// select: receiving from ctx.Done() is not one of the two
		// classifications, before this test and after it. A select takes any
		// ready case, so the Done case does not keep a log from being reached.
		{"a select on ctx.Done() is not a classification", `
	err := s.store.Ping(ctx)
	select {
	case <-ctx.Done():
		return nil
	default:
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a select clause that receives into a new variable: its := is not the colon of the label", `
	err := s.store.Ping(ctx)
	select {
	case ok := <-probe(errors.Is(err, context.Canceled)):
		note(ok)
	}
	logger.Warn("ping failed", "error", err)
	if other != nil {
		return other
	}
`, false},
		{"an if inside a select clause is the if form", `
	err := s.store.Ping(ctx)
	select {
	case <-tick:
		if errors.Is(err, context.Canceled) {
			return nil
		}
		logger.Warn("ping failed", "error", err)
	}
`, true},
		// The if form is judged by its own braces, as before.
		{"if: the block returns", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"if: the block only counts", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		stopped++
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"if: continue with a recorded abort", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			aborted = true
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"if: a bare continue", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"if: a break with a recorded abort", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			aborted = true
			break
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"if: the log in the else arm", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		stopped++
	} else {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"if: the log inside a negated guard", `
	err := s.store.Ping(ctx)
	if err != nil && !errors.Is(err, context.Canceled) {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"if in a clause body: judged by its own block, which returns", `
	err := s.store.Ping(ctx)
	switch mode {
	case 1:
		if ctx.Err() != nil {
			return nil
		}
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"if in a clause body: its block does not return, a later clause does", `
	err := s.store.Ping(ctx)
	switch mode {
	case 1:
		if ctx.Err() != nil {
			stopped++
		}
		logger.Warn("ping failed", "error", err)
	case 2:
		return nil
	}
`, false},
	}
	for _, tc := range cases {
		if got := shutdownFixtureVerdict(t, tc.name, tc.body); got != tc.unreachable {
			t.Errorf("%s: unreachable on cancel = %v; want %v", tc.name, got, tc.unreachable)
		}
	}
}

// TestShutdownClassificationReadShapes drives logUnreachableOnCancel through
// the places a classification can be written. It is read only where it is
// tested: an operand of the condition of an `if`, or of a `case` of a switch
// that has no tag, joined to the rest by `&&`, `||` and parentheses, with a
// `!` written on the classification itself. Anywhere else it classifies
// nothing, and the log after it is reported. Each body has one failure log;
// the verdict is whether a cancellation can reach it.
func TestShutdownClassificationReadShapes(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		unreachable bool
	}{
		// Not a condition: the value goes somewhere the audit does not follow.
		{"held in a variable that an if then tests (decided: refused, a variable is not followed)", `
	err := s.store.Ping(ctx)
	stopped := errors.Is(err, context.Canceled)
	if stopped {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"held in a variable, an unrelated returning block after the log", `
	err := s.store.Ping(ctx)
	stopped := errors.Is(err, context.Canceled)
	logger.Warn("ping failed", "error", err, "stopped", stopped)
	if other != nil {
		return other
	}
`, false},
		{"held in the init statement of an if (decided: refused, a variable is not followed)", `
	err := s.store.Ping(ctx)
	if stopped := errors.Is(err, context.Canceled); stopped {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the tag of a switch (decided: refused, a tag is not followed)", `
	err := s.store.Ping(ctx)
	switch errors.Is(err, context.Canceled) {
	case true:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"passed to a call, an unrelated returning block after the log", `
	err := s.store.Ping(ctx)
	note(ctx.Err() != nil)
	logger.Warn("ping failed", "error", err)
	if other != nil {
		return other
	}
`, false},
		{"passed to a call in the condition of an if", `
	err := s.store.Ping(ctx)
	if isStop(errors.Is(err, context.Canceled)) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"returned by a function literal that an if then calls", `
	err := s.store.Ping(ctx)
	stop := func() bool { return errors.Is(err, context.Canceled) }
	if stop() {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the text of a classification in a string is not a read", `
	err := s.store.Ping(ctx)
	note("ctx.Err() != nil")
	logger.Warn("ping failed", "error", err)
	if other != nil {
		return other
	}
`, false},
		{"compared with false: the block runs when the error is not a cancellation", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) == false {
		return err
	}
	logger.Warn("ping failed", "error", err)
`, false},
		// A `!` counts only when it is written on the classification itself.
		{"a negated group that returns: the block runs when it is not a cancellation", `
	err := s.store.Ping(ctx)
	if !(errors.Is(err, context.Canceled) || ctx.Err() != nil) {
		return err
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a negated parenthesis around the log (decided: refused, the ! is not on the classification)", `
	err := s.store.Ping(ctx)
	if !(errors.Is(err, context.Canceled)) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"negated and joined by ||: the other side lets a cancellation in", `
	err := s.store.Ping(ctx)
	if force || !errors.Is(err, context.Canceled) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"negated, with a || higher up", `
	err := s.store.Ping(ctx)
	if err != nil && (retry || !errors.Is(err, context.Canceled)) {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"negated and joined by && only", `
	err := s.store.Ping(ctx)
	if err != nil && (strict && !errors.Is(err, context.Canceled)) {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		// Conditions the audit reads, as the collectors write them.
		{"a condition over two lines", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) ||
		errors.Is(err, context.Canceled) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"an init statement over two lines ahead of the condition", `
	if err := s.store.SetStatus(ctx, name,
		"unavailable", source); err != nil && !errors.Is(err, context.Canceled) {
		logger.Warn("status not recorded", "error", err)
	}
`, true},
		{"a parenthesised pair joined by &&", `
	err := s.store.Ping(ctx)
	if err != nil && (errors.Is(err, context.Canceled) || ctx.Err() != nil) {
		return err
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a context held in a struct", `
	err := s.store.Ping(ctx)
	if s.ctx.Err() != nil {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"the condition of an else if", `
	err := s.store.Ping(ctx)
	if err == nil {
		done++
	} else if ctx.Err() != nil {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		// The block is the if's own, whatever braces its condition holds.
		{"a literal's brace in the condition is not the block", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) || in(mode, []int{1, 2}) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a function literal's return in the condition is not the block's", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil || each(func() bool { return true }) {
		stopped++
	}
	logger.Warn("ping failed", "error", err)
`, false},
		// The same rule in a case list.
		{"case: passed to a call", `
	err := s.store.Ping(ctx)
	switch {
	case isStop(errors.Is(err, context.Canceled)):
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case: a negated group that returns", `
	err := s.store.Ping(ctx)
	switch {
	case !(errors.Is(err, context.Canceled) || ctx.Err() != nil):
		return err
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case: negated and joined by ||", `
	err := s.store.Ping(ctx)
	switch {
	case force || !errors.Is(err, context.Canceled):
		logger.Warn("ping failed", "error", err)
	}
`, false},
		{"case of a switch whose tag is false: the clause runs when it is not a cancellation", `
	err := s.store.Ping(ctx)
	switch false {
	case ctx.Err() != nil:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case of a switch whose tag is true (decided: refused, a tag is not followed)", `
	err := s.store.Ping(ctx)
	switch true {
	case ctx.Err() != nil:
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case of a switch with an init statement and no tag", `
	err := s.store.Ping(ctx)
	switch n := len(batch); {
	case ctx.Err() != nil:
		return nil
	case n == 0:
		done++
	}
	logger.Warn("ping failed", "error", err)
`, true},
	}
	for _, tc := range cases {
		if got := shutdownFixtureVerdict(t, tc.name, tc.body); got != tc.unreachable {
			t.Errorf("%s: unreachable on cancel = %v; want %v", tc.name, got, tc.unreachable)
		}
	}
}

// TestShutdownCancelledArmShapes drives logUnreachableOnCancel through what
// the arm of a classification does: the block of the `if`, or the body of
// the `case`. A log inside the arm is reached by the cancellation. Otherwise
// the arm must end by leaving: its last statement is a return, or, with an
// assignment in the arm, a continue or a break out of a `for` loop that
// holds the log. And an arm that leaves guards only a log in the block its
// `if` or `switch` is a statement of. Each body has one failure log; the
// verdict is whether a cancellation can reach it.
func TestShutdownCancelledArmShapes(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		unreachable bool
	}{
		// A failure log inside the cancelled arm is a failure logged on
		// shutdown, whatever the arm does next.
		{"if: an Error in the cancelled block, which then returns", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		logger.Error("ping failed", "error", err)
		return
	}
`, false},
		{"if: a Warn nested in the cancelled block", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		if verbose {
			logger.Warn("ping stopped", "error", err)
		}
		return nil
	}
`, false},
		{"if: the block is entered on a cancellation or any error, and logs", `
	err := s.store.Ping(ctx)
	if err != nil || ctx.Err() != nil {
		logger.Warn("ping failed", "error", err)
		return err
	}
`, false},
		{"if: an Info line in the cancelled block is no failure log, and the Warn after the block is not reached", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		logger.Info("ping stopped by shutdown", "error", err)
		return nil
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"if: a Debug line in the cancelled block, the Warn in its else arm", `
	data, err := GenerateSBOM(ctx, store, repoID)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, db.ErrRepoNotFound) {
			logger.Debug("SBOM generation skipped", "error", err)
		} else {
			logger.Warn("SBOM generation failed", "error", err)
		}
	}
`, true},
		{"if: the log in the cancelled block under its own negated guard", `
	err := s.store.Ping(ctx)
	if err != nil || ctx.Err() != nil {
		if !errors.Is(err, context.Canceled) {
			logger.Warn("ping failed", "error", err)
		}
		return err
	}
`, true},
		// The else arm is the block right after else.
		{"if: the log in the body of an else if", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		stopped++
	} else if err != nil {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"if: the log in a later else of the chain (decided: refused, only the arm right after else is read)", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		stopped++
	} else if err == nil {
		done++
	} else {
		logger.Warn("ping failed", "error", err)
	}
`, false},
		// A break is judged by what it leaves.
		{"if in a switch clause: a break leaves only the switch, the log after it", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				break
			}
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"if in a switch clause: a break, the log later in the same clause (decided: refused, the break leaves only the switch)", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				break
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, false},
		{"if in a select clause: a break leaves only the select", `
	for {
		err := s.store.Ping(ctx)
		select {
		case <-tick:
			if ctx.Err() != nil {
				aborted = true
				break
			}
			logger.Warn("ping failed", "error", err)
		}
	}
`, false},
		{"if in a type switch clause: a break leaves only the switch", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch v := src.(type) {
		case fmt.Stringer:
			if ctx.Err() != nil {
				aborted = v.String()
				break
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, false},
		{"if in a loop inside a switch clause: the break leaves the loop", `
	switch mode {
	case 1:
		for _, id := range ids {
			err := s.store.Touch(ctx, id)
			if ctx.Err() != nil {
				aborted = true
				break
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, true},
		{"if in a three-clause loop: a break with a recorded abort", `
	for i := 0; i < len(ids); i++ {
		err := s.store.Touch(ctx, ids[i])
		if ctx.Err() != nil {
			aborted = true
			break
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"if in a switch clause: a labelled break out of the loop", `
walk:
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				break walk
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, true},
		{"if in a labelled switch clause: a labelled break out of the loop past it", `
walk:
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
	pick:
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				break walk
			}
			logger.Warn("touch failed", "error", err)
		case 2:
			break pick
		}
	}
`, true},
		{"a labelled break of a switch that holds the loop leaves the loop", `
pick:
	switch mode {
	case 1:
		for _, id := range ids {
			err := s.store.Touch(ctx, id)
			if ctx.Err() != nil {
				aborted = true
				break pick
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, true},
		{"if in a switch clause: a labelled break whose label is the switch", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
	pick:
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				break pick
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, false},
		{"case: a labelled break whose label is the switch", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
	pick:
		switch {
		case ctx.Err() != nil:
			aborted = true
			break pick
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"case: a bare continue passes the label of its switch", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
	pick:
		switch {
		case ctx.Err() != nil:
			aborted = true
			continue
		case id == 0:
			break pick
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"case: a fallthrough in a loop is no jump out of it", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			aborted = true
			fallthrough
		case id == 0:
			skipped++
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"if in a switch clause: a continue leaves the iteration", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				continue
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, true},
		{"a labelled continue of an outer loop that holds the log", `
outer:
	for _, batch := range batches {
		for _, id := range batch {
			err := s.store.Touch(ctx, id)
			if ctx.Err() != nil {
				aborted = true
				continue outer
			}
			logger.Warn("touch failed", "error", err)
		}
	}
`, true},
		// The loop that is left must hold the log: after the loop, a break
		// lands on it and a continue comes to it when the loop ends.
		{"a break out of the loop, the log after the loop", `
	var err error
	for _, id := range ids {
		err = s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			aborted = true
			break
		}
	}
	logger.Warn("touch failed", "error", err)
`, false},
		{"a continue, the log after the loop", `
	var err error
	for _, id := range ids {
		err = s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			aborted = true
			continue
		}
	}
	logger.Warn("touch failed", "error", err)
`, false},
		{"a break out of an inner loop, the log in the outer loop after it", `
	for _, batch := range batches {
		var err error
		for _, id := range batch {
			err = s.store.Touch(ctx, id)
			if ctx.Err() != nil {
				aborted = true
				break
			}
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"case: a continue, the log after the loop", `
	var err error
	for _, id := range ids {
		err = s.store.Touch(ctx, id)
		switch {
		case ctx.Err() != nil:
			aborted = true
			continue
		}
	}
	logger.Warn("touch failed", "error", err)
`, false},
		// The arm must END by leaving: a return or a jump somewhere inside
		// it runs on some paths only, or is not the arm's own.
		{"a return under a further condition", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		if verbose {
			return nil
		}
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case: a return under a further condition", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		if verbose {
			return nil
		}
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"both arms of an inner if return (decided: refused, the block must end in the return)", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		if partial {
			return out
		} else {
			return nil
		}
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"work before the return", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		if tx != nil {
			tx.Rollback(context.Background())
		}
		return err
	}
	logger.Warn("ping failed", "error", err)
`, true},
		{"a return in a function literal of the block is that function's", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		s.once.Do(func() {
			note("stopped")
			return
		})
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case: a return in a function literal of the clause", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		s.once.Do(func() {
			note("stopped")
			return
		})
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a name that holds the word return", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		returned++
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case: a name that holds the word return", `
	err := s.store.Ping(ctx)
	switch {
	case ctx.Err() != nil:
		returned++
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the word return in a message of the block", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
		note("will return on the next pass")
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"a name that holds the word continue, assigned", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			continueFrom = id
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"a break of a loop inside the block", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			aborted = true
			for _, w := range waiters {
				if w.done() {
					break
				}
			}
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"an empty block", `
	err := s.store.Ping(ctx)
	if ctx.Err() != nil {
	}
	logger.Warn("ping failed", "error", err)
`, false},
		// An arm that leaves guards only a log in the block its statement
		// is one of.
		{"the log one block deeper than the if", `
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		{"the if under a further condition, the log outside it", `
	err := s.store.Ping(ctx)
	if verbose {
		if ctx.Err() != nil {
			return nil
		}
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the if in a function literal between the call and the log", `
	err := walk(ctx, func(item Item) error {
		if _, ierr := resolve(ctx, item); errors.Is(ierr, context.Canceled) {
			return ierr
		}
		return nil
	})
	logger.Warn("walk failed", "error", err)
`, false},
		{"the if in a loop body, the log after the loop (decided: refused, the loop may not run)", `
	var err error
	for _, id := range ids {
		err = s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			return nil
		}
	}
	logger.Warn("touch failed", "error", err)
`, false},
		{"the if in a switch clause, the log after the switch", `
	err := s.store.Ping(ctx)
	switch mode {
	case 1:
		if ctx.Err() != nil {
			return nil
		}
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"the if in a switch clause: a labelled break out of the loop, the log after the switch", `
walk:
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		switch mode {
		case 1:
			if ctx.Err() != nil {
				aborted = true
				break walk
			}
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"case: the switch under a further condition, the log outside it", `
	err := s.store.Ping(ctx)
	if verbose {
		switch {
		case ctx.Err() != nil:
			return nil
		}
	}
	logger.Warn("ping failed", "error", err)
`, false},
		{"case: a labelled switch is where its label is", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
	pick:
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			break pick
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"an else if is where the first if of its chain is", `
	err := s.store.Ping(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		missing++
	} else if errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil {
		logger.Warn("ping failed", "error", err)
	}
`, true},
		// The recorded abort is an assignment statement of the arm.
		{"the abort recorded with +=", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			skipped += 1
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"the abort recorded with ++", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			skipped++
			break
		}
		logger.Warn("touch failed", "error", err)
	}
`, true},
		{"an assignment in a function literal of the block is not the block's", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			defer func() { aborted = true }()
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
		{"the variable of a range loop in the block records nothing", `
	for _, id := range ids {
		err := s.store.Touch(ctx, id)
		if ctx.Err() != nil {
			for _, c := range closers {
				c.Close()
			}
			continue
		}
		logger.Warn("touch failed", "error", err)
	}
`, false},
	}
	for _, tc := range cases {
		if got := shutdownFixtureVerdict(t, tc.name, tc.body); got != tc.unreachable {
			t.Errorf("%s: unreachable on cancel = %v; want %v", tc.name, got, tc.unreachable)
		}
	}
}

// A body the audit cannot parse is reported by name, once: a body that
// cannot be read is not a body with nothing to report, and none of its logs
// is passed.
func TestShutdownAuditNamesABodyItCannotParse(t *testing.T) {
	body := "{\n\terr := s.store.Ping(ctx)\n\tlogger.Warn(\"ping failed\", \"error\", err)\n" +
		"\terr = s.store.Ping(ctx)\n\tlogger.Warn(\"second ping failed\", \"error\", err)\n\tif {\n}"
	violations, examined := auditFuncs([]shutdownFunc{{name: "pingTwice", file: "ping.go", body: body}}, nil)
	if examined == 0 {
		t.Fatalf("the audit examined none of the body's two logs")
	}
	if len(violations) != 1 || !strings.HasPrefix(violations[0], "ping.go::pingTwice::(the audit cannot parse this body") {
		t.Errorf("violations = %q; want the one entry that names the body the audit cannot parse", violations)
	}
}

// The driver of the planted bodies answers with an error for a body it
// cannot judge. A verdict there would let a broken fixture pass as "the log
// is reached".
func TestShutdownFixtureDriverRefusesWhatItCannotJudge(t *testing.T) {
	for name, body := range map[string]string{
		"no failure log": `
	err := s.store.Ping(ctx)
	logger.Info("ping failed", "error", err)
`,
		"two failure logs": `
	err := s.store.Ping(ctx)
	logger.Warn("ping failed", "error", err)
	logger.Error("ping failed again", "error", err)
`,
		"an error no ctx-bound call produced": `
	err := parse(text)
	logger.Warn("parse failed", "error", err)
`,
		"statements that do not parse": `
	err := s.store.Ping(ctx)
	if {
	logger.Warn("ping failed", "error", err)
`,
	} {
		if unreachable, err := shutdownVerdictOf(body); err == nil {
			t.Errorf("%s: the driver answered unreachable = %v; want an error", name, unreachable)
		}
	}
	// And it judges a body it can read.
	unreachable, err := shutdownVerdictOf(`
	err := s.store.Ping(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	logger.Warn("ping failed", "error", err)
`)
	if err != nil || !unreachable {
		t.Errorf("a body the driver can read: unreachable = %v, error %v; want true and no error", unreachable, err)
	}
	// The error fails the test that planted the body.
	var planted failedFixture
	shutdownFixtureVerdict(&planted, "two failure logs", `
	err := s.store.Ping(ctx)
	logger.Warn("ping failed", "error", err)
	logger.Error("ping failed again", "error", err)
`)
	if planted.fatal != 1 {
		t.Errorf("a body the driver cannot judge failed its test %d times; want once", planted.fatal)
	}
}

// failedFixture counts the Fatalf calls of a test.
type failedFixture struct{ fatal int }

func (*failedFixture) Helper() {}

func (f *failedFixture) Fatalf(string, ...any) { f.fatal++ }
