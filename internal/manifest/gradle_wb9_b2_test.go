// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
	"testing"
	"time"
)

// wb9uTree is round 9's u fixture (WB/r9-B/fx/u.json): pluginManagement
// gives x 2.0 and y 1.0, the root's plugins {} block is body, and a asks
// for x with no version.
func wb9uTree(body string) map[string]string {
	return map[string]string{
		"settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.x\") version \"2.0\"; id(\"com.example.y\") version \"1.0\" } }\ninclude(\"a\")\n",
		"build.gradle.kts":    "plugins {\n" + body + "\n}\n",
		"a/build.gradle.kts":  "plugins { id(\"com.example.x\") }\n",
	}
}

// The whole-branch review of 0.29.315 to 0.29.327, round 9, B9-1 (L10 of
// round 8's unclosed entry): a tokenizer misread (Kotlin's nested comment
// /* a /* b */ ( */, a '{' character in a ${..} template) leaves a bracket
// of an entry open, and the entry's row was dropped and the project
// marked: the root's y gave no row and a's x was withheld, where Gradle
// 9.9.3 declares the root's y 1.0 and a's x 2.0, and 0.29.326 withheld y
// and kept 2.0 (WB/r9-B/out/oracle-q1.txt u01, u10, u16;
// WB/fix20/fx/oracle-20.txt p06, p07). An entry whose head is read is
// read as an entry continued in a way the reader does not read: its row
// withheld. One whose head is not read either (p01: id( unclosed) gives no
// row (a known difference). Either marks the project (round 10, B10-2:
// the rest of an unclosed entry, which the reader does not delimit, may
// ask for a plugin; unmarked, a's x took 2.0 where Gradle 9.9.3 declares
// nothing in a, WB/r10-B/out/oracle-b10.txt u20, u21, u23): a's x is
// withheld, never a wrong value, where Gradle declares 2.0 (u01, u10,
// u16, p07: 0.29.327's answer). A '{' in a template (p06) leaves no
// bracket of the index open: not an unclosed entry, a's 2.0 stands.
func TestWB9UnclosedEntryKeepsItsHead(t *testing.T) {
	x2, xw := wb4oX+":2.0", wb4oX+"/value_not_read"
	y1, yw := wb4oY+":1.0", wb4oY+"/value_not_read"
	z1 := "com.example.z:com.example.z.gradle.plugin:1.0"
	// Since round 10's u24 fix (Kotlin's block comments nest), the nested
	// comment no longer leaves the entry open: these are read as Gradle
	// 9.9.3 reads them (WB/r9-B/out/oracle-q1.txt u01, u10, u16;
	// WB/fix20/fx/oracle-20.txt p07: the root's y 1.0, a's x 2.0). The
	// unclosed arm is pinned by the twins below with an open "(", which
	// Gradle refuses: the head's row withheld, the project marked.
	u01 := wb9uTree(`    id("com.example.y") version "1.0" /* a /* b */ ( */`)
	u10 := wb9uTree("    id(\"com.example.y\") version \"1.0\" /* a /* b */ ( */\n    id(\"com.example.z\") version \"1.0\" apply false")
	u16 := wb9uTree("    id(\"com.example.z\") version \"1.0\" apply false\n    id(\"com.example.y\") version \"1.0\" /* a /* b */ ( */")
	p01 := wb9uTree(`    id(/* a /* b */ ( */ "com.example.y") version "1.0"`)
	p06 := wb9uTree("    id(\"com.example.y\") version \"${'{'.let { \"1.0\" }}\"\n    id(\"com.example.z\") version \"1.0\" apply false")
	p07 := wb9uTree("    `java-library` /* a /* b */ ( */\n    id(\"com.example.y\") version \"1.0\"")
	u01o := wb9uTree(`    id("com.example.y") version "1.0" (`)
	u10o := wb9uTree("    id(\"com.example.y\") version \"1.0\" (\n    id(\"com.example.z\") version \"1.0\" apply false")
	u16o := wb9uTree("    id(\"com.example.z\") version \"1.0\" apply false\n    id(\"com.example.y\") version \"1.0\" (")
	p01o := wb9uTree(`    id( ( "com.example.y") version "1.0"`)
	p07o := wb9uTree("    `java-library` (\n    id(\"com.example.y\") version \"1.0\"")
	wb4oCheck(t, []wb4oCase{
		{"u01 a", u01, "a/build.gradle.kts", x2},
		{"u01 root", u01, "build.gradle.kts", y1},
		{"u10 a", u10, "a/build.gradle.kts", x2},
		{"u10 root", u10, "build.gradle.kts", y1 + " " + z1},
		{"u16 a", u16, "a/build.gradle.kts", x2},
		{"u16 root", u16, "build.gradle.kts", y1 + " " + z1},
		{"p01 a", p01, "a/build.gradle.kts", x2},
		{"p01 root", p01, "build.gradle.kts", y1},
		{"p07 a", p07, "a/build.gradle.kts", x2},
		{"u01o a", u01o, "a/build.gradle.kts", xw},
		{"u01o root", u01o, "build.gradle.kts", yw},
		{"u10o a", u10o, "a/build.gradle.kts", xw},
		{"u10o root", u10o, "build.gradle.kts", yw},
		{"u16o a", u16o, "a/build.gradle.kts", xw},
		{"u16o root", u16o, "build.gradle.kts", yw + " " + z1},
		{"p01o a (head not read)", p01o, "a/build.gradle.kts", xw},
		{"p01o root (head not read)", p01o, "build.gradle.kts", ""},
		{"p06 a", p06, "a/build.gradle.kts", x2},
		{"p06 root", p06, "build.gradle.kts", yw},
		{"p07o a", p07o, "a/build.gradle.kts", xw},
		// What must still work: the control (u00) and a closed entry.
		{"u00 a", wb9uTree(`    id("com.example.y") version "1.0"`), "a/build.gradle.kts", x2},
		{"u00 root", wb9uTree(`    id("com.example.y") version "1.0"`), "build.gradle.kts", y1},
	})
}

// B9-1's head is read in O(1) for each unclosed entry (unclosedHead): N
// lines of an entry left open, every later one beginning inside it, cost
// linear work and time for a readable head (id("x") ... /* a /* b */ ( */),
// an unreadable one (id( left open) and a backtick accessor left open
// (`a` (), as round 8's guard pins for the others
// (TestGradleHostileFamiliesScaleLinearly r5-b_head_unclosed). The time is
// asked too: a scan the work bound is not charged for (the head's
// parentheses scanned to the end of the file, the whole statement parsed
// as a request) shows in the clock only. Each size's best of three runs;
// four times the lines may take at most ten times as long (N squared
// would take sixteen).
func TestWB9UnclosedHeadIsLinear(t *testing.T) {
	for _, c := range []struct{ name, line string }{
		// An open "(" (a nested comment holding one no longer leaves the
		// entry open since round 10's u24 fix: Kotlin's comments nest).
		{"head read", "    id(\"x\") version \"1.0\" ( .also { }\n"},
		{"head not read", "    id( ( \"x\").also { }\n"},
		{"backtick", "    `a` ( .also { }\n"},
		{"backtick open", "    `a ( b .also { }\n"},
	} {
		run := func(n int) (int, time.Duration) {
			root := gradleWriteFiles(t, map[string]string{"settings.gradle.kts": "rootProject.name = \"r\"\n",
				"build.gradle.kts": "plugins {\n" + strings.Repeat(c.line, n) + "}\n"})
			best := time.Duration(1 << 62)
			eval := 0
			for range 3 {
				start := time.Now()
				d, _, w := gradleWork(t, root, "build.gradle.kts")
				best = min(best, time.Since(start))
				eval = w
				if d.Failure != nil {
					t.Errorf("%s, %d lines: %v", c.name, n, d.Failure)
				}
			}
			return eval, best
		}
		small, ts := run(4000)
		big, tb := run(16000)
		if big > 5*small {
			t.Errorf("%s: work %d for 4,000 lines, %d for 16,000 (x%.1f): not linear", c.name, small, big, float64(big)/float64(small))
		}
		if tb > 10*ts {
			t.Errorf("%s: %v for 4,000 lines, %v for 16,000 (x%.1f): not linear", c.name, ts, tb, float64(tb)/float64(ts))
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.327, round 9, B9-2 and B9-4:
// a request through a function reference (this::id given to map or let,
// (this::id)("x"), this::id.invoke("x")) asks for a plugin as a call does,
// and escaped the request rule: a's x took pluginManagement's 2.0 where
// Gradle 9.9.3 declares the root's x and nothing in a
// (WB/r9-B/out/oracle-q1.txt r01-r03, r06; in a template, in the entry's
// lambda and in the lambda its line ends in, WB/fix20/fx/oracle-20.txt
// p03-p05). A word after "::" whose first part is a request word marks
// the project: a's x withheld. A reference to anything else (String::length)
// asks for nothing: a's 2.0 stands (p02).
func TestWB9RequestThroughAFunctionReference(t *testing.T) {
	x2, xw := wb4oX+":2.0", wb4oX+"/value_not_read"
	for _, c := range []struct{ name, body, want string }{
		{"r01 map(this::id)", `    id("com.example.y").version("1.0").apply(listOf("com.example.x").map(this::id).isNotEmpty())`, xw},
		{"r02 (this::id)(..)", `    id("com.example.y") version "1.0" apply ((this::id)("com.example.x") != null)`, xw},
		{"r03 let(this::id)", `    id("com.example.y") version "1.0" apply ("com.example.x".let(this::id) != null)`, xw},
		{"r06 this::id.invoke", `    id("com.example.y") version "1.0" apply (this::id.invoke("com.example.x") != null)`, xw},
		{"p03 template", `    id("com.example.y") version "${this::id.invoke("com.example.x").let { "1.0" }}"`, xw},
		{"p04 the entry's lambda", `    id("com.example.y").version("1.0").also { this::id.invoke("com.example.x") }`, xw},
		{"p05 the line's lambda", "    id(\"com.example.y\") version \"1.0\" apply run {\n        this::id.invoke(\"com.example.x\") != null\n    }", xw},
		{"p02 String::length", `    id("com.example.y") version "1.0" apply (listOf("a").map(String::length).isNotEmpty())`, x2},
	} {
		if got := wb1Markers(t, wb9uTree(c.body), "a/build.gradle.kts"); got != c.want {
			t.Errorf("%s: a %q; want %q", c.name, got, c.want)
		}
	}
}

// gradleRequestRef's and gradleTemplateRef's edges, on the tokens and the
// template text the reader keeps.
func TestWB9RequestRefEdges(t *testing.T) {
	for _, c := range []struct {
		src  string
		want bool
	}{
		{"this::id", true},
		{"::id", true},
		{"this :: id", true},
		{"this::id.invoke", true},
		{"x::alias", true},
		{"::kotlin", true},
		{"::embeddedKotlin", true},
		{"String::length", false},
		{"this::identity", false},
		{"this.id", false},
		{"a ? b : id", false},
	} {
		toks := gradleTokens(c.src, gradleGroovy)
		k := len(toks) - 1
		if got := gradleRequestRef(toks, k); got != c.want {
			t.Errorf("tokens %q: %v; want %v", c.src, got, c.want)
		}
		src := "${" + c.src + "}"
		i := strings.LastIndexAny(src, ": .?")
		if strings.HasSuffix(c.src, ".invoke") {
			i = strings.LastIndex(src, ":")
		}
		j := len(src) - 1
		if got := gradleTemplateRef(src, i+1, j); got != c.want {
			t.Errorf("template %q (%q): %v; want %v", src, src[i+1:j], got, c.want)
		}
	}
}
