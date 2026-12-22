// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// JSON examples in the docs (0.30.4's documentation test). A reader copies
// an example into aveloxis.json or compares it with an API answer, so every
// example parses: a "json" fence as JSON, a "jsonc" fence once its comments
// are removed (comments are what jsonc adds; placeholders such as a bare
// "..." and trailing commas are not). A partial block is written inside the
// object it belongs to, with a comment for what is left out, so the reader
// also sees where each key lives.

// A jsonc fence's comments are removed with the shared Go stripper,
// srctest.StripGoComments (SR-12): Go and jsonc share "//", "/* */" and
// double-quoted strings with backslash escapes, and Go's other quote forms
// (a rune literal, a raw string) can occur in jsonc only inside a comment,
// which is removed first, or inside a string, which is kept as it is. The
// planted inputs: comment markers inside strings stay, an escaped quote does
// not end a string, both comment forms go, and what jsonc does not allow
// stays a defect.
func TestJSONCFencesStripWithTheSharedGoStripper(t *testing.T) {
	cases := map[string]bool{
		`{"a": "x // not a comment"} // c`:   true,
		`{"a": 1 /* c */}`:                   true,
		`{"a": "/* s */"}`:                   true,
		`{"a": "q\"//", "b": 2} // c`:        true,
		"{\n  // c\n  \"a\": 1\n}":           true,
		"{\n  \"a\": 1,\n  // c\n}":          false, // a trailing comma stays a defect
		"{\n  \"a\": 1,\n  ...\n}":           false, // a placeholder stays a defect
		`"a": 1`:                             false, // a fragment stays a defect
		`{"a": "unterminated /* inside"} //`: true,
	}
	for in, want := range cases {
		if got := json.Valid([]byte(srctest.StripGoComments(in))); got != want {
			t.Errorf("%q: valid after stripping = %v, want %v (stripped: %q)", in, got, want, srctest.StripGoComments(in))
		}
	}
	if got := srctest.StripGoComments(`{"a": "/* s */"}`); got != `{"a": "/* s */"}` {
		t.Errorf("a comment marker inside a string was removed: %q", got)
	}
}

// Every json and jsonc fence of README.md and docs/ parses.
func TestDocsJSONFencesParse(t *testing.T) {
	root, files := docsMarkdownFiles(t)
	read := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		rel := filepath.ToSlash(must(filepath.Rel(root, f)))
		marker, lang, start := "", "", 0
		var body []string
		for i, line := range strings.Split(string(b), "\n") {
			if m := fenceOpen.FindStringSubmatch(line); m != nil {
				if marker == "" {
					marker, lang, start, body = m[1], m[2], i+1, nil
				} else if strings.HasPrefix(strings.TrimSpace(line), marker) {
					src := strings.Join(body, "\n")
					switch lang {
					case "json":
						read++
						if !json.Valid([]byte(src)) {
							t.Errorf("%s:%d: this json example does not parse; a reader copying it gets an error — make it valid JSON (a comment makes it jsonc)", rel, start)
						}
					case "jsonc":
						read++
						if !json.Valid([]byte(srctest.StripGoComments(src))) {
							t.Errorf("%s:%d: this jsonc example does not parse once its comments are removed — no bare \"...\" placeholders or trailing commas; write a partial block inside its object with a comment for what is left out", rel, start)
						}
					}
					marker = ""
				}
				continue
			}
			if marker != "" {
				body = append(body, line)
			}
		}
	}
	// The denominator: the json and jsonc fences read.
	srctest.MinCount(t, "json and jsonc fences read", read, 30)
}
