// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// The whole-branch review of 0.29.315 to 0.29.323, round 5, S-2: a
// statement of a project's Kotlin plugins {} block that is not an entry
// the reader parses (its head neither id, alias, kotlin, embeddedKotlin
// nor a backtick accessor) never reached pluginRow: no row and no mark,
// so a child's versionless entry stored pluginManagement's 2.0 where
// Gradle 9.9.3 declares the root's x and nothing in the child
// (WB/r5-S/out/oracle-s2.txt c05, oracle-s3.txt d03-d06;
// WB/fix11/fx/oracle-f1.txt k05):
//
//	c05  if (true) id("x") version "1.0"          root x:1.0, a none
//	d03  listOf("x").forEach { id(it) version .. } root x:1.0, a none
//	d04  run { id("x") version "1.0" }            root x:1.0, a none
//	d05  "x".also { id(it) version "1.0" }        root x:1.0, a none
//	d06  if (true) id("x")                        root x:2.0, a none
//	k05  if (true) { id("x") version "1.0" }      root x:1.0, a none
//
// The statement may be any plugin: the project is marked
// (markLogicPlugin), so the child's versionless entry is withheld (the
// O-3 answer), never pluginManagement's 2.0. Under a false condition
// (d01, d02) Gradle declares the child's 2.0; the reader cannot decide
// the condition and withholds it, honestly.
func TestWB5SAPluginsStatementThatIsNoEntryMarksTheProject(t *testing.T) {
	child := "plugins { id(\"com.example.x\") }\n"
	withheld := wb4oX + "/value_not_read"
	for _, c := range []struct{ name, root string }{
		{"c05", "plugins {\n    if (true) id(\"com.example.x\") version \"1.0\"\n}\n"},
		{"d03", "plugins {\n    listOf(\"com.example.x\").forEach { id(it) version \"1.0\" }\n}\n"},
		{"d04", "plugins {\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n"},
		{"d05", "plugins {\n    \"com.example.x\".also { id(it) version \"1.0\" }\n}\n"},
		{"d06", "plugins {\n    if (true) id(\"com.example.x\")\n}\n"},
		{"k05", "plugins {\n    if (true) {\n        id(\"com.example.x\") version \"1.0\"\n    }\n}\n"},
		{"d01", "plugins {\n    if (System.getenv(\"NOPE\") != null) id(\"com.example.x\") version \"1.0\"\n}\n"},
		{"d02", "plugins {\n    if (System.getenv(\"NOPE\") != null) {\n        id(\"com.example.x\") version \"1.0\"\n    }\n}\n"},
		// The lambda on the line after a lone word: not an accessor.
		{"run-next-line", "plugins {\n    run\n    { id(\"com.example.x\") version \"1.0\" }\n}\n"},
	} {
		files := wb4oKts(c.root, child)
		if got := wb1Markers(t, files, "a/build.gradle.kts"); got != withheld {
			t.Errorf("%s a: %q; want %q (never pluginManagement's 2.0)", c.name, got, withheld)
		}
	}
	// Groovy refuses every such statement (Gradle 9.9.3,
	// WB/fix11/fx/oracle-f1.txt g01-g03: "only id(String), alias(Provider),
	// or alias(ProviderConvertible) method calls allowed in plugins {}
	// script block"): no answer to match, and none of pluginManagement's
	// 2.0 in the child either.
	for _, c := range []struct{ name, root string }{
		{"g01", "plugins {\n    if (true) { id 'com.example.x' version '1.0' }\n}\n"},
		{"g03", "plugins {\n    if (true) id 'com.example.x' version '1.0'\n}\n"},
	} {
		files := wb4oGroovy(c.root, "plugins { id 'com.example.x' }\n")
		if got := wb1Markers(t, files, "a/build.gradle"); got != withheld {
			t.Errorf("%s a: %q; want %q", c.name, got, withheld)
		}
	}
}

// What must still work (Gradle 9.9.3, WB/fix11/fx/oracle-f1.txt and
// oracle-f2.txt): a Kotlin accessor written alone, a core plugin's
// (`java`, `application`, `base`, `idea`, `jacoco`) or a precompiled
// script plugin's of buildSrc, dotted or not (`calcite.fmpp`,
// calcite.`my-conv`, `myconv`), adds nothing a child resolves: the child
// keeps pluginManagement's 2.0 (k01, k02, k03, k08, v03; k07 the control,
// buildSrc and `java`). A block of plain entries keeps its rows (p01,
// p02), and an entry continued on the next lines by what pluginContinued
// follows does not mark: the child's y stays (v01 "1." + NEWLINE "0", v04
// a trailing dot then apply(false), v05 the infix split).
func TestWB5SAccessorsAndContinuationsDoNotMarkTheProject(t *testing.T) {
	x2 := wb4oX + ":2.0"
	bsrc := func(root, script, body string) map[string]string {
		f := wb4oKts(root, "plugins { id(\"com.example.x\") }\n")
		f["buildSrc/build.gradle"] = "plugins { id 'groovy-gradle-plugin' }\n"
		f["buildSrc/src/main/groovy/"+script] = body
		return f
	}
	// The reader's answer for the child of a root with buildSrc and only
	// `java` (k07): the accessors below must give the same.
	control := wb1Markers(t, bsrc("plugins {\n    java\n}\n", "myconv.gradle", "plugins { id 'base' }\n"), "a/build.gradle.kts")
	if control != x2 {
		t.Fatalf("k07 a: %q; want %q (Gradle 9.9.3, oracle-f1.txt)", control, x2)
	}
	wb4oCheck(t, []wb4oCase{
		{"k01 a", wb4oKts("plugins {\n    java\n    application\n    base\n    `java-library`\n}\n", "plugins { id(\"com.example.x\") }\n"), "a/build.gradle.kts", x2},
		{"k08 a", wb4oKts("plugins {\n    `maven-publish`\n    idea\n    jacoco\n}\n", "plugins { id(\"com.example.x\") }\n"), "a/build.gradle.kts", x2},
		{"k02 a", bsrc("plugins {\n    calcite.fmpp\n}\n", "calcite.fmpp.gradle", "plugins { id 'base' }\n"), "a/build.gradle.kts", x2},
		{"k03 a", bsrc("plugins {\n    myconv\n}\n", "myconv.gradle", "plugins { id 'base' }\n"), "a/build.gradle.kts", x2},
		{"v03 a", bsrc("plugins {\n    calcite.`my-conv`\n}\n", "calcite.my-conv.gradle", "plugins { id 'base' }\n"), "a/build.gradle.kts", x2},
		{"p01 root", wb4oKts("plugins {\n    java\n    id(\"com.example.y\") version \"1.0\"\n}\n", "plugins { id(\"com.example.x\") }\n"), "build.gradle.kts", wb4oY + ":1.0"},
		{"p01 a", wb4oKts("plugins {\n    java\n    id(\"com.example.y\") version \"1.0\"\n}\n", "plugins { id(\"com.example.x\") }\n"), "a/build.gradle.kts", x2},
		{"p02 root", wb4oGroovy("plugins {\n    id 'java'\n    id 'com.example.y' version '1.0'\n}\n", "plugins { id 'com.example.x' }\n"), "build.gradle", wb4oY + ":1.0"},
		{"p02 a", wb4oGroovy("plugins {\n    id 'java'\n    id 'com.example.y' version '1.0'\n}\n", "plugins { id 'com.example.x' }\n"), "a/build.gradle", x2},
		{"v01 root", wb4oKts("plugins {\n    id(\"com.example.x\") version \"1.\" +\n        \"0\"\n}\n", "plugins { id(\"com.example.y\") }\n"), "build.gradle.kts", wb4oX + ":1.0"},
		{"v01 a", wb4oKts("plugins {\n    id(\"com.example.x\") version \"1.\" +\n        \"0\"\n}\n", "plugins { id(\"com.example.y\") }\n"), "a/build.gradle.kts", wb4oY + ":1.0"},
		{"v04 a", wb4oKts("plugins {\n    id(\"com.example.x\").\n        version(\"1.0\").\n        apply(false)\n}\n", "plugins { id(\"com.example.y\") }\n"), "a/build.gradle.kts", wb4oY + ":1.0"},
		{"v05 a", wb4oKts("plugins {\n    id(\"com.example.x\") version\n        \"1.0\"\n}\n", "plugins { id(\"com.example.y\") }\n"), "a/build.gradle.kts", wb4oY + ":1.0"},
	})
}

// Round 5, U-1: pluginContinued followed a chain past lines that begin
// entries of their own, and the walk calls pluginRow at every line head,
// so plugins { then n lines of id("pN"). (or Kotlin id("pN") version)
// re-followed the chain from every line: the square of the block. Gradle
// 9.9.3 refuses all three shapes (WB/r5-U/oq/out: q1 "Unresolved
// reference 'id' on receiver of type 'PluginDependencySpec'", q2
// "Argument type mismatch", q3 "only id(String) ... allowed"). A
// continuation now stops at a line that begins an entry, which pluginRow
// reads as its own (its version unread): linear.
//
// The cost is compared between two blocks of n lines whose baselines
// match: the chain against n plain entries (the same tokens less the
// dots). The square of 4,000 lines is about 8,000,000 lines walked; the
// difference must stay below 40 per line.
func TestWB5UAPluginsChainIsLinear(t *testing.T) {
	const n = 4000
	work := func(file, line string) int {
		var sb strings.Builder
		sb.WriteString("plugins {\n")
		for k := 0; k < n; k++ {
			fmt.Fprintf(&sb, line, k)
		}
		sb.WriteString("}\n")
		settings := "include(\"a\")\n"
		if !strings.HasSuffix(file, ".kts") {
			settings = "include 'a'\n"
		}
		sname := "settings.gradle"
		if strings.HasSuffix(file, ".kts") {
			sname += ".kts"
		}
		root := writeTree(t, map[string]string{sname: settings, file: sb.String()})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, file)).work
	}
	for _, c := range []struct{ name, file, chain, plain string }{
		{"kts trailing dot", "build.gradle.kts", "    id(\"p%d\").\n", "    id(\"p%d\")\n"},
		{"groovy trailing dot", "build.gradle", "    id('p%d').\n", "    id('p%d')\n"},
		{"kts infix version", "build.gradle.kts", "    id(\"p%d\") version\n", "    id(\"p%d\")\n"},
	} {
		chain, plain := work(c.file, c.chain), work(c.file, c.plain)
		if chain-plain >= 40*n {
			t.Errorf("%s: %d lines charged %d more than as plain entries; want under %d", c.name, n, chain-plain, 40*n)
		}
	}
}

// The 10,000-line chain is read in bounded work, every entry its own row
// with its version unread (head323 stopped it with
// errGradleBuildTooCostly after about 4 s).
func TestWB5UATenThousandLinePluginsChainIsRead(t *testing.T) {
	const n = 10000
	var sb strings.Builder
	sb.WriteString("plugins {\n")
	for k := 0; k < n; k++ {
		fmt.Fprintf(&sb, "    id(\"com.example.p%d\").\n", k)
	}
	sb.WriteString("}\n")
	root := writeTree(t, map[string]string{"settings.gradle.kts": "rootProject.name = \"r\"\n", "build.gradle.kts": sb.String()})
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, "build.gradle.kts"), Options{})
	if d.Failure != nil {
		if errors.Is(d.Failure, errGradleBuildTooCostly) {
			t.Fatalf("a %d-line chain refused as too costly", n)
		}
		t.Fatalf("a %d-line chain: %v", n, d.Failure)
	}
	unread := 0
	for _, x := range d.Deps {
		if strings.HasSuffix(x.Name, ".gradle.plugin") && x.Version == "" && x.VersionReason != "" {
			unread++
		}
	}
	if unread != n {
		t.Errorf("%d entries read with their version unread; want %d", unread, n)
	}
}

// pluginOther's accessor scan is charged: a lone accessor of n backtick
// parts (about 4n tokens, all looked at) costs at least 3n more than the
// same tokens in parentheses, which the scan leaves at the first token.
// The two walk the same statement otherwise: their baselines match.
func TestWB5SAPluginsAccessorScanIsCharged(t *testing.T) {
	const n = 2000
	path := "a" + strings.Repeat(".`x`", n)
	work := func(stmt string) int {
		root := writeTree(t, map[string]string{"settings.gradle.kts": "include(\"a\")\n", "build.gradle.kts": "plugins {\n    " + stmt + "\n}\n", "a/build.gradle.kts": ""})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle.kts")).work
	}
	if lone, paren := work(path), work("("+path+")"); lone-paren < 3*n {
		t.Errorf("a lone accessor of %d parts charged %d more than in parentheses; want at least %d", n, lone-paren, 3*n)
	}
}
