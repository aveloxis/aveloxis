// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The whole-chunk review's round 7 (measurement round 3 of 3), answered in
// 0.29.315 by taking round 6's loop and list reading out (G6-1's unrolling,
// G6-6), under the operator's rule: an honestly withheld row is
// acceptable, a wrong value, a silently dropped row or unbounded memory is
// not. Each case is a round-7 probe (PAR/rv7-gradle-work, PAR/rv7-docs-work)
// where Gradle 9.9.1 gave rows and 0.29.314 stored a wrong value, dropped a
// row in silence, or grew without bound. Each must now leave the file
// unread (0.29.313 held the loops, and dropped a list's rows in silence).
func TestRoundSevensLoopAndListShapesLeaveTheFileUnread(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	const kw = "  implementation(\"g:w:3.0\")\n"
	g := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, false)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	k := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, true)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	gR4Run(t, []gR4Case{
		// D7-1: an element holding ':' (Gradle: org.s:spring-core:5.0;
		// 0.29.314 stored the version in the name).
		g("D7-1: each", "dependencies {\n"+w+"  ['spring-core:5.0', 'spring-beans:5.0'].each { implementation \"org.s:$it\" }\n}\n"),
		k("D7-1 M2: Kotlin's forEach", "dependencies {\n"+kw+"  listOf(\"spring-core:5.0\").forEach { implementation(\"org.s:$it\") }\n}\n"),
		g("D7-1 M3: a for loop", "dependencies {\n"+w+"  for (x in ['spring-core:5.0']) { implementation \"org.s:$x\" }\n}\n"),
		// D7-2: elements differing only in version (Gradle: two rows;
		// 0.29.314 kept one, its version withheld).
		g("D7-2: versions", "dependencies {\n"+w+"  ['1.0', '2.0'].each { implementation \"g:a:$it\" }\n}\n"),
		// G7-3: bodies the plain-statement rules dropped rows of.
		g("G7-3: an expression over the element", "dependencies {\n"+w+"  ['a'].each { implementation \"g:${it.toUpperCase()}:1.0\" }\n}\n"),
		g("G7-3: map notation", "dependencies {\n"+w+"  ['a'].each { implementation(group: 'g', name: it, version: '1.0') }\n}\n"),
		g("G7-3: a helper", "def dep(n) { \"g:$n:1.0\" }\ndependencies {\n"+w+"  ['a'].each { implementation dep(it) }\n}\n"),
		g("G7-3 M17: a platform", "dependencies {\n"+w+"  ['g:bom:1.0'].each { implementation platform(it) }\n}\n"),
		// G7-4: control flow in the body.
		g("G7-4 M25: return", "dependencies {\n"+w+"  ['a', 'b'].each { implementation \"g:$it:1.0\"; return }\n}\n"),
		g("G7-4: break in a for loop", "dependencies {\n"+w+"  for (x in ['a', 'b']) { implementation \"g:$x:1.0\"; break }\n}\n"),
		// G7-1: a list given many times (Gradle: one row per element).
		g("G7-1: a list given twice", "def deps = ['g:a:1.0', 'g:b:1.0']\ndependencies {\n"+w+"  implementation deps\n  implementation deps\n}\n"),
	})
}

// G7-3, the part 0.29.315 keeps: a loop whose body declares nothing
// external (the repository's own projects or files, nothing) is read
// (G6-1). apply from: in such a body applies a script, which can declare
// anything: the body may declare, and the file is not read (0.29.314
// counted apply as declaring nothing and dropped the script's rows in
// silence).
func TestApplyInALoopBodyMayDeclare(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	files, rel := gR6Projects("dependencies {\n"+w+"  ['a'].each { apply from: \"deps-${it}.gradle\" }\n}\n", false)
	files["app/deps-a.gradle"] = "dependencies { implementation 'g:a:1.0' }\n"
	gR4Run(t, []gR4Case{{"apply from: in a loop", files, rel, nil, errGradleDependencyUnread}})
}

// G7-1 at the size round 7 measured (2,000 coordinates given 2,000 times:
// 4,000,000 rows and 8.2 GB in 0.29.314): the file is not read, and no row
// is made. The bound probes (gradleRound6Probes, round 7's entries) time it.
func TestALargeListGivenManyTimesMakesNoRow(t *testing.T) {
	files, rel := gR6Projects(gradleListGivenManyTimes(2_000, 2_000), false)
	got, err := gR3Read(t, files, rel)
	if !errors.Is(err, errGradleDependencyUnread) || len(got) != 0 {
		t.Errorf("%d rows, %v; want none, not read", len(got), err)
	}
}

// gradleListGivenManyTimes is round 7's G7-1 shape: a list of n
// coordinates given to a configuration times times.
func gradleListGivenManyTimes(n, times int) string {
	var sb strings.Builder
	sb.WriteString("def deps = [")
	for i := range n {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "'g:a%d:1'", i)
	}
	sb.WriteString("]\ndependencies {\n")
	sb.WriteString(strings.Repeat("  implementation deps\n", times))
	sb.WriteString("}\n")
	return sb.String()
}

// The review of 0.29.315, F1 (High): the lookup shortcut (gEval.localNames)
// missed a key a dotted write put into a local map (def v = [:]; v.kx =
// ..), and the read then fell through to the project's ext or
// gradle.properties: g:a:1.0 or g:q:1.0 where Gradle 9.9.1 gives g:q:2.0
// (the review's probes lk/L1, L2, L6, L11; 0.29.314 was right). Every write
// into a scope goes through setLocal, which records the name.
func TestADottedWriteIntoALocalMapIsSeenByTheLookup(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	qw := []string{"g:q:2.0/", "g:w:3.0/"}
	g := func(name, body string, extra ...string) gR4Case {
		files, rel := gR6Projects(body, false)
		for i := 0; i+1 < len(extra); i += 2 {
			files[extra[i]] = extra[i+1]
		}
		return gR4Case{name, files, rel, qw, nil}
	}
	gR4Run(t, []gR4Case{
		g("L1: the project's ext holds a map of the name", "ext.v = [kx: 'g:a:1.0']\ndef v = [:]\nv.kx = 'g:q:2.0'\ndependencies {\n"+w+"  implementation v.kx\n}\n"),
		g("L2: interpolated", "ext.v = [ver: '1.0']\ndef v = [:]\nv.ver = '2.0'\ndependencies {\n"+w+"  implementation \"g:q:${v.ver}\"\n}\n"),
		g("L6: gradle.properties holds v.ver", "def v = [:]\nv.ver = '2.0'\ndependencies {\n"+w+"  implementation \"g:q:${v.ver}\"\n}\n", "gradle.properties", "v.ver=1.0\n"),
		g("L11: nothing else holds the name", "def v = [:]\nv.kx = 'g:q:2.0'\ndependencies {\n"+w+"  implementation v.kx\n}\n"),
	})
}

// The one owner of a scope's writes: a name put into a scope's map anywhere
// else is not in gEval.localNames, and findLocal answers that no scope
// holds it (F1). The pin reads the package's sources, comments stripped.
func TestEveryWriteIntoAScopeGoesThroughSetLocal(t *testing.T) {
	src := srctest.StripGoComments(srctest.PackageSource(t, "internal/manifest", 10))
	write := regexp.MustCompile(`\.m\[[^\]]*\]\s*=[^=]`)
	owner := srctest.StripGoComments(srctest.PackageFunc(t, "internal/manifest", "func (e *gEval) setLocal("))
	inOwner := len(write.FindAllString(owner, -1))
	if inOwner != 1 {
		t.Fatalf("setLocal writes a scope %d times; want once", inOwner)
	}
	if all := len(write.FindAllString(src, -1)); all != inOwner {
		t.Errorf("%d writes into a scope's map (x.m[..] = ..) in the package, %d of them in setLocal: every write goes through setLocal", all, inOwner)
	}
}

// The review of 0.29.315, F2 (Medium; since 0.29.314's G6-1, which 0.29.315
// kept and documented as read right): a loop body evBodyMayDeclare counted
// as declaring nothing (def, println, return, assert lead it) declared
// through an expression; Gradle 9.9.1 declares g:a:1.0 (and g:b:1.0), the
// reader gave g:w:3.0 alone, in silence. Such a statement may declare: the
// file is not read. From round 5 any println holds too (P4).
func TestALoopBodyThatDeclaresThroughAnExpressionLeavesTheFileUnread(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	const kw = "  implementation(\"g:w:3.0\")\n"
	g := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, false)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	k := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, true)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	files, rel := gR6Projects("dependencies {\n"+w+"  configurations.each { c -> println c.name }\n}\n", false)
	gR4Run(t, []gR4Case{
		g("B1: def", "dependencies {\n"+w+"  ['a', 'b'].each { def d = implementation(\"g:$it:1.0\") }\n}\n"),
		g("B2: println", "dependencies {\n"+w+"  ['a', 'b'].each { println implementation(\"g:$it:1.0\") }\n}\n"),
		g("B3: return", "dependencies {\n"+w+"  ['a', 'b'].each { return implementation(\"g:$it:1.0\") }\n}\n"),
		g("B4: assert", "dependencies {\n"+w+"  ['a', 'b'].each { assert implementation(\"g:$it:1.0\") }\n}\n"),
		k("B5: Kotlin's val and add", "dependencies {\n"+kw+"  listOf(\"a\").forEach { val d = add(\"implementation\", \"g:$it:1.0\") }\n}\n"),
		g("B6: def and add", "dependencies {\n"+w+"  ['a'].each { def d = add('implementation', \"g:$it:1.0\") }\n}\n"),
		g("B11: times", "dependencies {\n"+w+"  2.times { def d = implementation('g:a:1.0') }\n}\n"),
		{"P4: println of a name (held since round 5)", files, rel, nil, errGradleDependencyUnread},
	})
}

// The review of 0.29.315, round 2, R9-1 (pre-existing in 0.29.313 and
// 0.29.314): a closure Gradle runs later reads v.kx where v is the
// project's ext map; a local map v declared after the closure was read is
// not visible there, and neither is its entry (Gradle 9.9.1: g:a:1.0; the
// reader gave g:q:2.0). An entry is taken from a scope only where its map's
// own name is visible in that scope.
func TestAMapEntryIsReadOnlyWhereItsMapIsVisible(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	files, rel := gR6Projects("ext.v = [kx: 'g:a:1.0']\nafterEvaluate {\n  dependencies {\n  implementation v.kx\n  }\n}\ndef v = [:]\nv.kx = 'g:q:2.0'\ndependencies {\n"+w+"}\n", false)
	gR4Run(t, []gR4Case{{"N8: the map declared after the closure", files, rel, []string{"g:a:1.0/", "g:w:3.0/"}, nil}})
}

// Round 2, R9-2, R9-3, R9-6: a println whose argument holds a call where
// the first look does not see it (a GString's ${..}, a closure inside
// parentheses, after a +), and a def whose value is a command expression
// (def d = implementation "g:..", no parenthesis), declare in Gradle 9.9.1
// (g:a:1.0); each leaves the file unread.
func TestALoopBodyThatHidesADeclarationLeavesTheFileUnread(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	g := func(name, body string) gR4Case {
		files, rel := gR6Projects("dependencies {\n"+w+"  "+body+"\n}\n", false)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	gR4Run(t, []gR4Case{
		g("P4: a GString's ${..}", "['a'].each { println \"r ${implementation(\"g:$it:1.0\")}\" }"),
		g("P20: a lazy GString", "['a'].each { println \"${-> implementation(\"g:$it:1.0\")}\" }"),
		g("P19: a closure inside parentheses", "['a'].each { println([\"g:$it:1.0\"].each { implementation it }) }"),
		g("P23: after a +", "['a'].each { println 'x ' + implementation(\"g:$it:1.0\") }"),
		g("P6: def of a command expression", "['a'].each { def d = implementation \"g:$it:1.0\" }"),
		g("P6b: def of a command expression, no template", "['a'].each { def d = implementation 'g:a:1.0' }"),
	})
}

// R9-5: the scope's map is touched in declare, findLocal and setLocal only
// (every .m of the package is in one of them), so no write can bypass
// setLocal through an index the first pin's pattern misses or an alias.
func TestAScopesMapIsTouchedOnlyByItsOwners(t *testing.T) {
	// The Gradle evaluator's files (the Maven half has a field m of its own).
	names, err := filepath.Glob("gradle*.go")
	if err != nil || len(names) < 5 {
		t.Fatalf("the Gradle sources: %v, %v", names, err)
	}
	var sb strings.Builder
	for _, n := range names {
		if strings.HasSuffix(n, "_test.go") {
			continue
		}
		b, err := os.ReadFile(n)
		if err != nil {
			t.Fatal(err)
		}
		sb.WriteString(srctest.StripGoComments(string(b)))
	}
	src := sb.String()
	field := regexp.MustCompile(`\.m[^A-Za-z0-9_]`)
	inOwners := 0
	for _, sig := range []string{"func (ev *gEvalCtx) declare(", "func (ev *gEvalCtx) findLocal(", "func (e *gEval) setLocal("} {
		inOwners += len(field.FindAllString(srctest.StripGoComments(srctest.PackageFunc(t, "internal/manifest", sig)), -1))
	}
	if inOwners == 0 {
		t.Fatal("the owners touch no .m: the pin has lost its subject")
	}
	if all := len(field.FindAllString(src, -1)); all != inOwners {
		t.Errorf("%d uses of a .m field in the Gradle evaluator, %d of them in declare, findLocal and setLocal: a scope's map is touched only there", all, inOwners)
	}
}

// The review of 0.29.315, round 3, G10-1 and G10-2: where a local map v is
// visible, Groovy and Kotlin read v and then its entry; the project's ext
// or extra is never asked. An entry the reader did not record in v's own
// scope (a key it does not evaluate: ('k'+'x'), ("kx"); Kotlin's inner val
// v shadowing an outer one) is not known: the file is not read. 0.29.315's
// round-2 tree gave the project's g:z:9.0 (X2, X6, X1; Gradle 9.9.1:
// g:q:2.0) or no row and no reason (V1).
func TestAVisibleLocalMapsUnknownEntryIsNotTheProjects(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	const kw = "  implementation(\"g:w:3.0\")\n"
	g := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, false)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	k := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, true)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	gR4Run(t, []gR4Case{
		g("X2: a computed key", "ext.v = [kx: 'g:z:9.0']\ndef v = [('k' + 'x'): 'g:q:2.0']\ndependencies {\n"+w+"  implementation v.kx\n}\n"),
		g("X6: a parenthesised key", "ext.v = [kx: 'g:z:9.0']\ndef v = [(\"kx\"): 'g:q:2.0']\ndependencies {\n"+w+"  implementation v.kx\n}\n"),
		k("V1: Kotlin's inner val shadows the outer", "val v = mapOf(\"kx\" to \"g:a:1.0\")\ndependencies {\n"+kw+"  val v = mapOf(\"k\" + \"x\" to \"g:q:2.0\")\n  implementation(v[\"kx\"]!!)\n}\n"),
	})
}

// Rounds 3, 4 and 5 of the review of 0.29.315 (G10-6..8, R11-1, R12-1,
// R12-3): every narrowing of "a println in a loop's body declares nothing"
// missed a declaring form the next round found. A command expression in
// parentheses (println(implementation 'g:a:1.0')), a getter, a Kotlin
// by lazy, a local closure named println (println(foo), println(it)), an
// elvis or comparison after it. Under the operator's simpler, safer rule,
// 0.29.316 takes the exception out: any println in such a body leaves the
// file unread, plain values too. Gradle 9.9.1 declares g:a:1.0 for each
// declaring case; for the plain ones it declares nothing, and the reader
// holds (an honest withholding, not a wrong row).
func TestAnyPrintlnInALoopBodyLeavesTheFileUnread(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	const kw = "  implementation(\"g:w:3.0\")\n"
	read := func(name, body string, kts bool) gR4Case { // plain values: held too
		files, rel := gR6Projects(body, kts)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	held := func(name, body string) gR4Case {
		files, rel := gR6Projects(body, false)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	gR4Run(t, []gR4Case{
		read("S3: Kotlin's println(it)", "dependencies {\n"+kw+"  listOf(\"a\").forEach { println(it) }\n}\n", true),
		read("S4: Kotlin's println(it.length)", "dependencies {\n"+kw+"  listOf(\"a\").forEach { println(it.length) }\n}\n", true),
		read("a plain string in parentheses", "dependencies {\n"+kw+"  listOf(\"a\").forEach { println(\"x\") }\n}\n", true),
		read("P2: println(c.name)", "dependencies {\n"+w+"  configurations.each { c -> println(c.name) }\n}\n", false),
		held("Y1: a + before a call, no template", "dependencies {\n"+w+"  ['a'].each { println 'x ' + implementation('g:a:1.0') }\n}\n"),
		held("S24: a template in parentheses", "dependencies {\n"+w+"  ['a'].each { println(\"r ${implementation('g:a:1.0')}\") }\n}\n"),
		// Round 4, R11-1: Groovy takes a command expression as the one
		// argument in parentheses (Gradle 9.9.1 declares g:a:1.0 for each;
		// 0.29.316's first form dropped them in silence).
		held("P31: println(implementation 'g:a:1.0')", "dependencies {\n"+w+"  ['a'].each { println(implementation 'g:a:1.0') }\n}\n"),
		held("P44: println(add 'implementation', ..)", "dependencies {\n"+w+"  ['a'].each { println(add 'implementation', 'g:a:1.0') }\n}\n"),
		held("P49: through project.dependencies", "dependencies {\n"+w+"  ['a'].each { println(project.dependencies.add 'implementation', 'g:a:1.0') }\n}\n"),
		held("P52: a space before the parenthesis", "dependencies {\n"+w+"  ['a'].each { println (implementation 'g:a:1.0') }\n}\n"),
		held("A1: a script getter", "def getFoo() { project.dependencies.add('implementation', 'g:a:1.0'); 'x' }\ndependencies {\n"+w+"  ['a'].each { println(foo) }\n}\n"),
		held("A8: a local closure named println", "def println = { project.dependencies.add('implementation', 'g:a:1.0') }\ndependencies {\n"+w+"  ['a'].each { println(it) }\n}\n"),
		held("C1: an elvis after it", "dependencies {\n"+w+"  ['a'].each { println(it) ?: implementation('g:a:1.0') }\n}\n"),
		// Round 6, R13-3 and R13-4: a println of the repository's own files
		// or project is a println too (E5, E6: Gradle declares nothing, held
		// honestly), and a local closure named println declares through a
		// plain argument (K1: Gradle declares g:a:1.0).
		held("E5: println files(..)", "dependencies {\n"+w+"  ['a'].each { println files('a.jar') }\n}\n"),
		held("E6: print(project(..))", "dependencies {\n"+w+"  ['a'].each { print(project(':core')) }\n}\n"),
		held("K1: a local println and a plain argument", "def println = { project.dependencies.add('implementation', 'g:a:1.0') }\ndependencies {\n"+w+"  ['a'].each { println 'x' }\n}\n"),
		// R13-5: a call of files(..) or project(..) is no coordinate only
		// whole; a coordinate after it declares (K2, K3: g:a:1.0).
		held("K2: files(..) and a coordinate", "dependencies {\n"+w+"  ['a'].each { implementation files('a.jar'), 'g:a:1.0' }\n}\n"),
		held("K3: project(..) and a coordinate", "dependencies {\n"+w+"  ['a'].each { implementation project(':core'), 'g:a:1.0' }\n}\n"),
	})
}

// Round 7 of the review of 0.29.315, R14-1 (pre-existing since 0.29.314's
// G6-1): a control-flow word over the repository's own project or files
// was read as "declares nothing", and its block skipped, with a
// declaration in it (Gradle 9.9.1: g:a:1.0). The walk's own set of such
// words (gradleControlFlow) applies here too, with switch and
// synchronized. R14-2, R14-3: a return or assert of them holds, as every
// statement those words lead does (accepted). R14-4: Kotlin's quoted
// configuration given its own files is still read (Gradle: g:w:3.0 only).
func TestAControlFlowWordOverTheProjectsFilesIsNoDeclaration(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	const kw = "  implementation(\"g:w:3.0\")\n"
	held := func(name, body string, kts bool) gR4Case {
		files, rel := gR6Projects(body, kts)
		return gR4Case{name, files, rel, nil, errGradleDependencyUnread}
	}
	files, rel := gR6Projects("dependencies {\n"+kw+"  listOf(\"a\").forEach { \"implementation\"(files(\"a.jar\")) }\n}\n", true)
	gR4Run(t, []gR4Case{
		held("C1: if over project(..)", "dependencies {\n"+w+"  ['a'].each { if (project(':core')) { implementation 'g:a:1.0' } }\n}\n", false),
		held("C2: while over fileTree(..)", "dependencies {\n"+w+"  ['a'].each { while (fileTree('libs')) { implementation 'g:a:1.0'; break } }\n}\n", false),
		held("C3: switch over project(..)", "dependencies {\n"+w+"  ['a'].each { switch (project(':core')) { default: implementation 'g:a:1.0' } }\n}\n", false),
		held("C4: synchronized over project(..)", "dependencies {\n"+w+"  ['a'].each { synchronized (project(':core')) { implementation 'g:a:1.0' } }\n}\n", false),
		held("C11: Kotlin's when", "dependencies {\n"+kw+"  listOf(\"a\").forEach { when (project(\":core\")) { else -> implementation(\"g:a:1.0\") } }\n}\n", true),
		held("X3: return project(..)", "dependencies {\n"+w+"  ['a'].each { return project(':core') }\n}\n", false),
		{"R4: Kotlin's quoted configuration given its files", files, rel, []string{"g:w:3.0/"}, nil},
	})
}
