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

// displayLoginOwnerDecl declares the one text of the login a reader shows
// for a contributor; the file of internal/db that holds it is the owner.
const displayLoginOwnerDecl = "const contributorDisplayLoginSQL = `"

// loginKeySites are the functions outside the owner whose statements hold a
// COALESCE over cntrb_login and gh_login or gl_username, with how many and
// why each is not the display login. They are KEYS: each decides which row
// or which GitHub login a statement means, and a later step of the
// contributor identity work changes them one by one. The count is exact, so
// a new fallback beside a reviewed one fails too.
var loginKeySites = []struct {
	dir, sig string
	n        int
	why      string
}{
	{"internal/db", "func (s *PostgresStore) FindLoginByEmail(", 2, "returns the GitHub login the commit resolver looks up (gh_login, required non-empty by its WHERE): a lookup key, not a label"},
	{"internal/db", "func (s *PostgresStore) BackfillPRMetaOwners(", 1, "joins a pull request's owner name to a contributor on gh_login, else cntrb_login: a join key"},
	{"internal/db", "func (s *PostgresStore) BackfillPRRepoOwners(", 1, "joins a repository's owner name to a contributor on gh_login, else cntrb_login: a join key"},
}

// matviewsFile writes the owner's text out at each of its login labels (it
// is plain SQL); internal/db's TestMatviewsSpellTheDisplayLoginAsItsOwnerDoes
// holds every one of them to the owner's rendering.
const (
	matviewsFile       = "internal/db/matviews.sql"
	matviewsLoginSites = 24
)

var (
	coalesceRe       = regexp.MustCompile(`(?i)\bCOALESCE\s*\(`)
	cntrbLoginRe     = regexp.MustCompile(`\bcntrb_login\b`)
	forgeLoginRe     = regexp.MustCompile(`\b(gh_login|gl_username)\b`)
	loginLabelRe     = regexp.MustCompile(`(?i)\b(\w+\.)?(cntrb_login|gh_login|gl_username)\s+AS\s+login\b`)
	displayLoginCall = regexp.MustCompile(`\bcontributorDisplayLoginSQL\b`)
)

// loginFallbacks returns the COALESCE calls of src (comments already
// stripped) whose arguments read cntrb_login and a forge login column: a
// fallback from one login column to another, which is what a display login
// is and what a second spelling of it would be.
func loginFallbacks(src string) []string {
	var out []string
	for _, loc := range coalesceRe.FindAllStringIndex(src, -1) {
		depth, end := 1, -1
		for i := loc[1]; i < len(src) && end < 0; i++ {
			switch src[i] {
			case '(':
				depth++
			case ')':
				if depth--; depth == 0 {
					end = i
				}
			}
		}
		if end < 0 {
			continue
		}
		args := src[loc[1]:end]
		if cntrbLoginRe.MatchString(args) && forgeLoginRe.MatchString(args) {
			out = append(out, srctest.NormalizeWS(src[loc[0]:end+1]))
		}
	}
	return out
}

// stripped is src without its Go comments (a Go file) and without the SQL
// comments its statements carry.
func stripped(src string, isGo bool) string {
	if isGo {
		src = srctest.StripGoComments(src)
	}
	return srctest.StripSQLComments(src)
}

// TestContributorDisplayLoginHasOneSpelling is SR-17 for the login a reader
// shows: the first non-empty of cntrb_login, gh_login and gl_username. The
// spelling it replaced applied NULLIF to cntrb_login only, was written out
// at five sites and was wrong at all of them (gh_login and gl_username
// default to the empty string, which COALESCE does not skip), and the 8Knot
// views labelled with cntrb_login alone. Every non-test Go file and every SQL file under cmd/ and internal/
// is read with its comments stripped, and outside the owner:
//
//   - a COALESCE over cntrb_login and a forge login column is inside one of
//     the reviewed functions of loginKeySites, in exactly the number listed;
//   - no statement projects a bare login column AS login.
//
// A new reader uses db.contributorDisplayLoginSQL; a new key site is added
// to the list with its reason.
func TestContributorDisplayLoginHasOneSpelling(t *testing.T) {
	root := srctest.Root(t)
	// The files that may hold a fallback, and how many: the reviewed
	// functions' files, found through the functions themselves.
	owner := ""
	for file, src := range srctest.PackageFiles(t, "internal/db", 100) {
		if strings.Contains(srctest.StripGoComments(src), displayLoginOwnerDecl) {
			if owner != "" {
				t.Fatalf("%s and %s both declare the display login: it has one owner", owner, file)
			}
			owner = file
		}
	}
	if owner == "" {
		t.Fatalf("no file of internal/db declares %q: the display login has lost its owner, or this scan cannot read it", displayLoginOwnerDecl)
	}
	reviewed := map[string]int{matviewsFile: matviewsLoginSites}
	why := map[string][]string{matviewsFile: {"the 8Knot views write the owner's text out"}}
	for _, k := range loginKeySites {
		body, file := srctest.PackageFuncAt(t, k.dir, k.sig)
		if got := len(loginFallbacks(stripped(body, true))); got != k.n {
			t.Errorf("%s has %d COALESCE calls over cntrb_login and a forge login column, %d are reviewed (%s)", k.sig, got, k.n, k.why)
		}
		reviewed[file] += k.n
		why[file] = append(why[file], k.sig+" "+k.why)
	}
	scanned, calls := 0, 0
	found := map[string][]string{}
	for _, top := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			isGo := strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go")
			if !isGo && !strings.HasSuffix(path, ".sql") {
				return nil
			}
			raw, rerr := os.ReadFile(path)
			if rerr != nil {
				return rerr
			}
			scanned++
			rel := filepath.ToSlash(strings.TrimPrefix(path, root+string(filepath.Separator)))
			src := stripped(string(raw), isGo)
			calls += len(displayLoginCall.FindAllString(src, -1))
			if rel == owner {
				return nil
			}
			if sites := loginFallbacks(src); len(sites) > 0 {
				found[rel] = sites
			}
			for _, m := range loginLabelRe.FindAllString(src, -1) {
				t.Errorf("%s projects %q: a contributor's login is shown through db.contributorDisplayLoginSQL (%s), which falls back to the other login columns when this one is empty", rel, srctest.NormalizeWS(m), owner)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	srctest.MinCount(t, "Go and SQL files scanned", scanned, 300)
	// The owner's declaration and the readers' uses: zero would mean the
	// scan cannot see the thing it guards.
	srctest.MinCount(t, "uses of the display login found by the scan", calls, 6)

	files := make([]string, 0, len(found))
	for f := range found {
		files = append(files, f)
	}
	sort.Strings(files)
	for _, f := range files {
		want, ok := reviewed[f]
		if !ok {
			t.Errorf("%s spells its own fallback between login columns:\n  %s\nshow a login through db.contributorDisplayLoginSQL (%s); if this is a key and not a label, list its function in loginKeySites with the reason", f, strings.Join(found[f], "\n  "), owner)
			continue
		}
		if len(found[f]) != want {
			t.Errorf("%s has %d COALESCE calls over cntrb_login and a forge login column, and %d are reviewed (%s):\n  %s", f, len(found[f]), want, strings.Join(why[f], "; "), strings.Join(found[f], "\n  "))
		}
	}
	for f := range reviewed {
		if _, ok := found[f]; !ok {
			t.Errorf("%s is listed as holding reviewed login fallbacks (%s) and the scan finds none there: the scan no longer reads the file", f, strings.Join(why[f], "; "))
		}
	}
}

// The scan reads what it is meant to: the replaced spelling and a new
// private one are fallbacks, a write that keeps a stored login and a
// fallback inside a comment are not.
func TestLoginFallbackScanReadsItsCorpus(t *testing.T) {
	for _, tc := range []struct {
		src  string
		want int
	}{
		{"SELECT COALESCE(NULLIF(c.cntrb_login, ''), c.gh_login, c.gl_username, '') AS login", 1},
		{"SELECT coalesce ( nullif(gl_username,''), cntrb_login )", 1},
		{"SELECT COALESCE(NULLIF(c.gh_login, ''), LOWER(COALESCE(c.cntrb_login, '')))", 1},
		{"cntrb_login = COALESCE(NULLIF(contributors.cntrb_login,''), EXCLUDED.cntrb_login)", 0},
		{"gh_login = COALESCE(NULLIF(gh_login,''), $3)", 0},
		{"SELECT 1 -- COALESCE(cntrb_login, gh_login)\n", 0},
	} {
		if got := len(loginFallbacks(srctest.StripSQLComments(tc.src))); got != tc.want {
			t.Errorf("loginFallbacks(%q) found %d, want %d", tc.src, got, tc.want)
		}
	}
	if !loginLabelRe.MatchString("SELECT contributors.cntrb_login AS login") || !loginLabelRe.MatchString("gl_username  as login") {
		t.Error("the bare-label pattern misses a login column projected AS login")
	}
	if loginLabelRe.MatchString("c.cntrb_login AS loser_login") || loginLabelRe.MatchString("END AS login") {
		t.Error("the bare-label pattern matches a projection that is not a bare login column AS login")
	}
}
