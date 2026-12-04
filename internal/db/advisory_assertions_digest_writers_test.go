// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// assertionsDigestAssignment is an SQL assignment to the column: its name,
// then "=" (never "<>", ">=", "<=" or "!=", which put another character
// first).
var assertionsDigestAssignment = regexp.MustCompile(`\bassertions_digest\s*=`)

// R44-4 (review round 1 of 0.29.301): two statements may assign
// assertions_digest, each beside the guard that makes it what it is. The
// recompute assigns the digest of what the sources say now, and its WHERE
// compares the stored digest (IS DISTINCT FROM): a changed digest is a
// changed row and owes the stamp. The migrate's baseline fill assigns it
// only where there is none (IS NULL), and owes nothing. A third assignment
// anywhere in the module's sources (Go outside tests, SQL files) would
// either move the digest without owing what its change means, or owe a
// stamp for what the baseline must not; it fails here.
func TestOnlyTwoStatementsAssignTheAssertionsDigest(t *testing.T) {
	root := srctest.Root(t)
	sites := map[string]int{}
	examined := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			if strings.HasPrefix(d.Name(), ".") || rel == filepath.Join("docs", "_build") || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		var code string
		switch {
		case strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go"):
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			code = srctest.StripGoComments(string(b))
		case strings.HasSuffix(path, ".sql"):
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			code = srctest.StripSQLComments(string(b))
		default:
			return nil
		}
		examined++
		if n := len(assertionsDigestAssignment.FindAllStringIndex(code, -1)); n > 0 {
			sites[filepath.ToSlash(rel)] = n
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	srctest.MinCount(t, "Go and SQL source files examined", examined, 200)
	// The two are in the one file that declares both statements (found by
	// its declarations, not by name).
	owner := ""
	for rel := range sites {
		code := srctest.StripGoComments(srctest.Read(t, rel))
		if strings.Contains(code, "const recomputeAdvisoryFactsSQL =") && strings.Contains(code, "const fillAdvisoryAssertionsDigestSQL =") {
			owner = rel
		}
	}
	if len(sites) != 1 || owner == "" || sites[owner] != 2 {
		t.Errorf("assertions_digest is assigned at %v; want exactly the recompute and the baseline fill, in the file that declares both", sites)
	}
	for _, c := range []struct {
		name, sql, assign, guard string
	}{
		{"recomputeAdvisoryFactsSQL", recomputeAdvisoryFactsSQL, "assertions_digest = d.digest", "OR a.assertions_digest IS DISTINCT FROM d.digest)"},
		{"fillAdvisoryAssertionsDigestSQL", fillAdvisoryAssertionsDigestSQL, "SET assertions_digest = d.digest", "AND a.assertions_digest IS NULL"},
	} {
		flat := srctest.NormalizeWS(c.sql)
		if strings.Count(flat, c.assign) != 1 || strings.Count(flat, c.guard) != 1 {
			t.Errorf("%s: want its one assignment %q beside its guard %q:\n%s", c.name, c.assign, c.guard, flat)
		}
	}
}
