// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The key's forge is the SERVER (its platform_id, summary/77 option P): a
// user of a second GitLab server derives PlatformUUID of that server, an id
// that differs from server 2's user of the same number in byte 0 alone. A
// key that names no user derives none.
func TestTheForgeUserKeyIsPerServerAndRefusesAnUnnumberedUser(t *testing.T) {
	const uid = 42
	for _, p := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab, model.GitLabInstanceIDMin, 198, model.GitLabInstanceIDMax} {
		got, err := forgeUser{platform: int16(p), userID: uid}.contributorID()
		if want := PlatformUUID(int(p), uid).String(); err != nil || got != want {
			t.Errorf("platform %d: contributorID = (%q, %v), want %s", p, got, err, want)
		}
		if o := (observation{platform: int16(p), userID: uid}); o.deterministicID() != got {
			t.Errorf("platform %d: an observation derives %v, its key %s", p, o.deterministicID(), got)
		}
		for _, bad := range []int64{0, -1} {
			if id, err := (forgeUser{platform: int16(p), userID: bad}).contributorID(); !errors.Is(err, ErrForgeUserNotIdentified) || id != "" {
				t.Errorf("platform %d, user id %d: contributorID = (%q, %v), want no id and ErrForgeUserNotIdentified", p, bad, id, err)
			}
		}
	}
	two, _ := forgeUser{platform: int16(model.PlatformGitLab), userID: uid}.contributorID()
	other, _ := forgeUser{platform: 198, userID: uid}.contributorID()
	if two == other || two[2:] != other[2:] {
		t.Errorf("server 2's user %d is %s and server 198's %s: want two ids that differ in byte 0 alone", uid, two, other)
	}
	if id, err := (forgeUser{userID: 1}).contributorID(); !errors.Is(err, ErrForgeUserNotIdentified) || id != "" {
		t.Errorf("no forge: contributorID = (%q, %v), want ErrForgeUserNotIdentified", id, err)
	}
}

// The key names a forge user only on a FORGE (0.29.309, review round 1,
// IS-2): github.com (1), the historical GitLab server (2) or another GitLab
// server (100..199, model.Platform.IsForge). Before, any platform other than
// 0 derived an id: a git-only host (3) or a number no server has, and the
// derivation keeps the platform's low byte only, so -1 derived server 255's
// id and 257 github.com's. Every one of them names no forge user now: no
// id, ErrForgeUserNotIdentified, and the short obs sends no number and no
// id; an observation of such a platform is not identified either.
func TestTheForgeUserKeyRefusesAPlatformThatIsNotAForge(t *testing.T) {
	const uid = 42
	for _, p := range []int16{3, 4, 99, 200, 255, 256, 257, 258, 356, -1, -255, -32768, 32767} {
		u := forgeUser{platform: p, userID: uid}
		if u.identified() {
			t.Errorf("platform %d: the key is identified, want not (no forge)", p)
		}
		if id, err := u.contributorID(); !errors.Is(err, ErrForgeUserNotIdentified) || id != "" {
			t.Errorf("platform %d: contributorID = (%q, %v), want no id and ErrForgeUserNotIdentified", p, id, err)
		}
		if args := u.obsArgs(); args[1] != nil || args[4] != nil {
			t.Errorf("platform %d: the short obs sends user id %v and id %v, want neither", p, args[1], args[4])
		}
		o := observation{platform: p, userID: uid, login: "someone", address: "someone@example.org"}
		if o.identified() || o.deterministicID() != nil {
			t.Errorf("platform %d: the observation is identified=%v with id %v, want neither", p, o.identified(), o.deterministicID())
		}
	}
	// The forges still derive, at both ends of the GitLab servers' range.
	for _, p := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab, model.GitLabInstanceIDMin, model.GitLabInstanceIDMax} {
		if id, err := (forgeUser{platform: int16(p), userID: uid}).contributorID(); err != nil || id != PlatformUUID(int(p), uid).String() {
			t.Errorf("platform %d: contributorID = (%q, %v), want %s", p, id, err, PlatformUUID(int(p), uid))
		}
	}
}

// For every server the derived id is exactly PlatformUUID, in both of its
// byte layouts: no existing id changes.
func TestTheForgeUserKeyDerivesPlatformUUIDForEveryServer(t *testing.T) {
	const maxUint32 = int64(1)<<32 - 1
	compared := 0
	for _, p := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab, 198} {
		for _, uid := range []int64{1, 5, 255, 65_536, 250_000_000, maxUint32 - 1, maxUint32, maxUint32 + 1, 5_000_000_123, 5 << 32, 1<<63 - 1} {
			got, err := forgeUser{platform: int16(p), userID: uid}.contributorID()
			if want := PlatformUUID(int(p), uid).String(); err != nil || got != want {
				t.Errorf("platform %d, user id %d: contributorID = (%s, %v), PlatformUUID gives %s", p, uid, got, err, want)
			}
			compared++
		}
	}
	srctest.MinCount(t, "(platform, user id) pairs compared", compared, 30)
	if got, _ := gitHubUser(7).contributorID(); got != GithubUUID(7).String() {
		t.Errorf("gitHubUser(7) derives %s, GithubUUID gives %s", got, GithubUUID(7))
	}
}

// ONE owner (SR-17). The derivation of a contributor id from a forge user
// and the SQL that compares a row's user numbers with the observed one are
// spelled in forge_user.go and nowhere else in the program: every non-test
// Go file under internal/ and cmd/ is read (a second derivation lived in
// the collector's commit resolver, outside the one package the first form
// of this pin read). A second spelling is where the next "platform + number
// is a person" assumption would hide when a second forge instance arrives.
//
// What it reads, with comments stripped:
//
//   - a call of the Go derivation (PlatformUUID, GithubUUID, or the byte
//     layout itself) outside the owner and the file that declares the
//     layout;
//   - a derived id spelled in SQL: the id built from a number's hex digits,
//     or told by its tail (layout A's zeros, layout B's marker) or its first
//     byte. The SQL twins of the layout are declared ONCE, in the file that
//     declares the layout (identityDerivedIDSQL, contributorRowIDIsDerivedSQL,
//     contributorRowIDForgeSQL), with the count of markers they have; a
//     marker anywhere else fails, the owner and the two operator commands
//     that rewrite ids set-wise (the id migration and the collision merge)
//     included: they take the twins (summary/77 §1, item 4);
//   - a stored user number compared for INEQUALITY with another value: the
//     number on the left (<>, !=, IS DISTINCT FROM), on the right (the
//     operands reversed), or as NOT (number = value) either way round. A
//     comparison with the literal 0 is "has a number", not "another
//     account", and is left alone.
//
// What a scan of the source cannot see, so that nobody takes this for more
// than it is: a number read into Go and compared there; a number compared
// under another name (a column alias, a CTE that renames it, as the owner
// itself does with n.user_id); set forms (NOT IN, EXCEPT, an anti-join);
// a pair of < and >; a derivation done by hand with neither the function
// names nor the SQL markers; and SQL put together at run time.
func TestForgeUserIdentityHasOneOwner(t *testing.T) {
	// The two files are found by what they declare, not by their names: the
	// owner declares the derivation, and one other file declares the byte
	// layout it derives by.
	const ownerDeclares, layoutDeclares = "func (u forgeUser) contributorID(", "func platformUUIDInternal("
	// The Go derivation is counted as CALLS in the parsed file (a mention
	// in a help text or an error message is none).
	derivers := map[string]bool{"PlatformUUID": true, "GithubUUID": true, "platformUUIDInternal": true}
	callsOfTheDerivation := func(file string, src []byte) int {
		parsed, err := parser.ParseFile(token.NewFileSet(), file, src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		n := 0
		ast.Inspect(parsed, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch fun := call.Fun.(type) {
			case *ast.Ident:
				if derivers[fun.Name] {
					n++
				}
			case *ast.SelectorExpr:
				if derivers[fun.Sel.Name] {
					n++
				}
			}
			return true
		})
		return n
	}
	const number = `(?:\b\w+\.)?\b(?:gh_user_id|gl_id|platform_user_id)\b`
	const unequal = `(?:<>|!=|IS\s+DISTINCT\s+FROM)`
	// The number on the left; group 1 is what it is compared with.
	differsLeft := regexp.MustCompile(`(?i)` + number + `(?:::\w+)?\s*` + unequal + `\s*(\S+)`)
	// The number on the right; group 1 is what it is compared with.
	differsRight := regexp.MustCompile(`(?i)(\S+)\s*` + unequal + `\s*` + number)
	notEqual := regexp.MustCompile(`(?i)\bNOT\s*\(\s*(?:` + number + `(?:::\w+)?\s*=|[^\s()]+\s*=\s*` + number + `)`)
	sqlDerived := regexp.MustCompile(`(?i)to_hex\(\s*(?:\w+\.)?(?:platform_user_id|gh_user_id|gl_id|platform_id)\b|'00-00000000000[0-9a-f]'|'%?0{12}'|cntrb_id::text,\s*2\)\)::bit\(8\)`)
	ownerDiffer := regexp.MustCompile(`\bn\.user_id\s*<>\s*obs\.user_id\b`)
	// The SQL twins of the layout: the constants of the layout's file that
	// hold the markers (found by their names), with the number each has.
	// Each must still be there (a list that excuses what is gone pins
	// nothing), and a marker outside them fails.
	layoutSQLTwins := map[string]int{
		"identityDerivedIDSQL":         3, // the derivation: the platform's and the number's hex digits (twice: A and B')
		"contributorRowIDIsDerivedSQL": 2, // the reading: the tails of A and of B'
		"contributorRowIDForgeSQL":     1, // the reading: byte 0
	}
	unequalToANumber := func(code string) int {
		n := 0
		for _, m := range differsLeft.FindAllStringSubmatch(code, -1) {
			if !strings.HasPrefix(m[1], "0") {
				n++
			}
		}
		for _, m := range differsRight.FindAllStringSubmatch(code, -1) {
			if strings.TrimLeft(m[1], "(") != "0" {
				n++
			}
		}
		return n + len(notEqual.FindAllString(code, -1))
	}
	ownerDerives, ownerDiffers, examined, owners := 0, 0, 0, 0
	sqlDerivations := map[string]int{} // by the reviewed statement's name
	root := srctest.Root(t)
	for _, tree := range []string{"internal", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			// internal/testdb is the test harness: its write-policy registry
			// holds the statements of forge_user.go verbatim, as pins.
			if d.IsDir() && filepath.Base(path) == "testdb" && filepath.Base(filepath.Dir(path)) == "internal" {
				return filepath.SkipDir
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			file := filepath.ToSlash(strings.TrimPrefix(path, root+string(filepath.Separator)))
			examined++
			code := srctest.StripGoComments(string(src))
			derivations, comparisons := callsOfTheDerivation(file, src), unequalToANumber(code)
			isLayout := strings.Contains(code, layoutDeclares)
			if n := len(sqlDerived.FindAllString(code, -1)); n > 0 {
				reviewed := 0
				if isLayout {
					for name, value := range srctest.PackageValues(t, code) {
						if _, known := layoutSQLTwins[name]; known {
							in := len(sqlDerived.FindAllString(value, -1))
							sqlDerivations[name] += in
							reviewed += in
						}
					}
				}
				if n != reviewed {
					t.Errorf("%s spells a derived contributor id in SQL (%d markers, %d of them in the layout's SQL twins): take identityDerivedIDSQL, contributorRowIDIsDerivedSQL and contributorRowIDForgeSQL (github_uuid.go)", file, n, reviewed)
				}
			}
			if strings.Contains(code, ownerDeclares) {
				owners++
				// The owner compares the numbers it has read off the row (n)
				// with the observed one.
				ownerDerives, ownerDiffers = derivations, len(ownerDiffer.FindAllString(code, -1))
				if comparisons > 0 {
					t.Errorf("%s compares a stored number column directly (%d places) beside its one reading of the row's numbers", file, comparisons)
				}
				return nil
			}
			if !strings.Contains(code, layoutDeclares) && derivations > 0 {
				t.Errorf("%s derives a contributor id itself (%d calls of PlatformUUID/GithubUUID): take it from forgeUser.contributorID (forge_user.go; db.GitHubUserContributorID outside the store)", file, derivations)
			}
			if comparisons > 0 {
				t.Errorf("%s compares a stored forge user number with another itself (%d places): use the fragments of forge_user.go", file, comparisons)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	srctest.MinCount(t, "non-test Go files of internal/ and cmd/ examined", examined, 400)
	if n := callsOfTheDerivation("example.go", []byte("package x\nfunc f() { _ = db.GithubUUID(1); _ = PlatformUUID(1, 2); _ = \"PlatformUUID(x)\" }\n")); n != 2 {
		t.Errorf("the call reader counts %d derivations in an example with two calls and one mention, want 2", n)
	}
	for name, n := range layoutSQLTwins {
		if sqlDerivations[name] != n {
			t.Errorf("the layout's SQL twin %s is listed with %d markers and has %d: correct the list", name, n, sqlDerivations[name])
		}
	}
	if owners != 1 {
		t.Fatalf("%d files declare %s, want the one owner: this pin no longer reads it", owners, ownerDeclares)
	}
	if ownerDerives != 1 {
		t.Errorf("forge_user.go derives the id in %d places, want the one in contributorID: this pin no longer reads the owner", ownerDerives)
	}
	if ownerDiffers != 1 {
		t.Errorf("forge_user.go compares the row's numbers with the observed one in %d places, want the one in forgeNumbersOfRowSQL: this pin no longer reads the owner", ownerDiffers)
	}

	// The patterns read what they are for. Each line is a second spelling
	// (or none), with the count the patterns must give for it.
	for _, c := range []struct {
		code string
		want int
	}{
		{"WHERE gh_user_id <> $2", 1},
		{"WHERE c.gl_id != $2", 1},
		{"WHERE i.platform_user_id IS DISTINCT FROM obs.user_id", 1},
		{"WHERE $2 <> gh_user_id", 1},
		{"WHERE obs.user_id IS DISTINCT FROM c.gl_id", 1},
		{"WHERE NOT (gh_user_id = $2)", 1},
		{"WHERE NOT ($2 = c.platform_user_id)", 1},
		{"WHERE gh_user_id <> 0", 0},
		{"WHERE 0 <> gh_user_id", 0},
		{"WHERE gh_user_id = $2", 0},
		{"WHERE d.author_gh_user_id IS DISTINCT FROM EXCLUDED.author_gh_user_id", 0},
	} {
		if got := unequalToANumber(c.code); got != c.want {
			t.Errorf("the comparison patterns count %d in %q, want %d", got, c.code, c.want)
		}
	}
	for _, c := range []struct {
		code string
		want bool
	}{
		{"lpad(to_hex(ci.platform_user_id::bigint), 8, '0')", true},
		{"WHERE right(cntrb_id::text, 15) = '00-000000000000'", true},
		{"WHERE right(cntrb_id::text, 15) = '00-000000000001'", true},
		{"AND c.cntrb_id::text LIKE '%000000000000'", true},
		{"'0000000000000000000000')::uuid", false},
		{"('x' || left(c.cntrb_id::text, 2))::bit(8)::int", true},
		{"encode(sha256(convert_to(token, 'UTF8')), 'hex')", false},
	} {
		if got := sqlDerived.MatchString(c.code); got != c.want {
			t.Errorf("the SQL derivation pattern matches %q: %v, want %v", c.code, got, c.want)
		}
	}
}
