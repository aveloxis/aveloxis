// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// 0.30.5, the committer fallback removed. Until this release the commit
// lookup answered with the COMMITTER's account when no account was linked
// to the author's address, and the run then credited the author's commits
// to the committer and wrote the author's address as an alias of the
// committer's contributor row: every later commit of that address, in
// every repository, went to whoever had applied the first one (GitHub's
// own web-edit and merge account, mirror bots, maintainers who apply
// patches). The committer is the account that applied a commit, never the
// person who wrote it (SR-6: never fabricate identity).

// TestCommitterIsNeverTakenForTheAuthor: the commit API answers "no account
// is linked to the author" and names a committer account. The commit stays
// unresolved: no login and no contributor on it, no contributor row for the
// committer, and nothing that names the author's address as anyone's. The
// address goes on down the chain as any unlinked address does: searched
// once, and recorded with GitHub's "no".
func TestCommitterIsNeverTakenForTheAuthor(t *testing.T) {
	f := newHoldFixture(t)
	author := f.addr("author")
	hash := f.commit(author)

	res := f.mustCycle()

	if res.ResolvedAPI != 0 || res.Unresolved != 1 || res.resolved() != 0 {
		t.Errorf("api=%d unresolved=%d resolved=%d; want the commit unresolved (0, 1, 0)", res.ResolvedAPI, res.Unresolved, res.resolved())
	}
	if c := f.credit(hash); c.login != "" || c.authorID != "" {
		t.Errorf("the commit is credited to (%q, %q); its author has no linked account and the committer is not its author", c.login, c.authorID)
	}
	if n := f.contributorsOf(f.committerLogin); n != 0 {
		t.Errorf("%d contributor row(s) were written for the committer", n)
	}
	if n := f.identityWrites(author); n != 0 {
		t.Errorf("the author's address was written as someone's identity %d time(s) (alias, e-mail or canonical)", n)
	}
	if res.ContribsCreated != 0 || res.ContribsUpdated != 0 || res.AliasesCreated != 0 {
		t.Errorf("contribs created %d, updated %d, aliases %d; want none", res.ContribsCreated, res.ContribsUpdated, res.AliasesCreated)
	}
	// The address follows the chain of an unlinked address.
	if u, c := f.search.calls(author); u != 1 || c != 1 {
		t.Errorf("the address was searched (%d user, %d commit) times, want once each", u, c)
	}
	if row := f.row(author); row.rows != 1 || row.stamps != 1 {
		t.Errorf("the record of the address: %+v, want one row, stamped (GitHub said no account, both searches no match)", row)
	}
	if res.LookupNoLink != 1 || res.AddressesStamped != 1 {
		t.Errorf("lookup_no_link=%d addresses_stamped=%d, want 1 and 1", res.LookupNoLink, res.AddressesStamped)
	}
	f.accountedFor(res)
}

// TestNoCommitOfAnAddressGoesToTheCommitter: several commits of one address,
// the first answered "author: null, committer: X". The run's cache must not
// carry the committer: no commit of the address goes to X, and nothing is
// written for X, whoever the later commits' committers are.
func TestNoCommitOfAnAddressGoesToTheCommitter(t *testing.T) {
	f := newHoldFixture(t)
	author := f.addr("patches")
	hashes := f.commits(author, 4)
	// A second address in between, linked: the run does resolve what is
	// linked, so "nothing resolved" is not the whole run failing.
	linked := f.addr("linked")
	linkedHash := f.commit(linked)
	linkedLogin, linkedID := f.tag+"_linked", f.committerID+1
	f.api.set(linkedHash, answerLinked(linkedLogin, linkedID, f.committerLogin, f.committerID))
	hashes = append(hashes, f.commits(author, 2)...)

	res := f.mustCycle()

	for _, h := range hashes {
		if c := f.credit(h); c.login != "" || c.authorID != "" {
			t.Errorf("commit %s of the unlinked address is credited to (%q, %q)", h[32:], c.login, c.authorID)
		}
	}
	if c := f.credit(linkedHash); c.login != linkedLogin || c.authorID == "" {
		t.Errorf("the linked author's commit is credited to (%q, %q), want %q and its contributor", c.login, c.authorID, linkedLogin)
	}
	if n := f.contributorsOf(f.committerLogin); n != 0 {
		t.Errorf("%d contributor row(s) were written for the committer", n)
	}
	if n := f.identityWrites(author); n != 0 {
		t.Errorf("the unlinked address was written as someone's identity %d time(s)", n)
	}
	if res.ResolvedAPI != 1 || res.Unresolved != len(hashes) {
		t.Errorf("api=%d unresolved=%d, want 1 and %d", res.ResolvedAPI, res.Unresolved, len(hashes))
	}
	// One lookup answered for the whole address (the run's cache holds the
	// miss), and it was the first commit's.
	if n := f.api.lookupsOf(hashes[0]); n != 1 {
		t.Errorf("the first commit was looked up %d times, want once", n)
	}
	for _, h := range hashes[1:] {
		if n := f.api.lookupsOf(h); n != 0 {
			t.Errorf("commit %s was looked up %d times; the address was answered for already", h[32:], n)
		}
	}
	f.accountedFor(res)
}

// TestLinkedAuthorIsStillTaken: an author whose address IS linked to an
// account is credited as before, whoever committed: the author's login on
// the commit, the author's contributor row, the address as its alias. The
// committer gets nothing, and the address is not recorded as unresolved.
func TestLinkedAuthorIsStillTaken(t *testing.T) {
	f := newHoldFixture(t)
	author := f.addr("linked")
	hash := f.commit(author)
	login, id := f.tag+"_author", f.committerID+1
	f.api.set(hash, answerLinked(login, id, f.committerLogin, f.committerID))

	res := f.mustCycle()

	c := f.credit(hash)
	if c.login != login || c.authorID == "" {
		t.Fatalf("the commit is credited to (%q, %q), want the author %q and its contributor", c.login, c.authorID, login)
	}
	if n := f.contributorsOf(login); n != 1 {
		t.Errorf("%d contributor rows for the author, want 1", n)
	}
	if n := f.contributorsOf(f.committerLogin); n != 0 {
		t.Errorf("%d contributor row(s) were written for the committer", n)
	}
	var aliasOwner string
	if err := f.pool.QueryRow(f.ctx, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, author).Scan(&aliasOwner); err != nil || aliasOwner != c.authorID {
		t.Errorf("the address's alias names %q (err %v), want the author's row %q", aliasOwner, err, c.authorID)
	}
	if res.ResolvedAPI != 1 || res.Unresolved != 0 || res.LookupNoLink != 0 || res.AddressesStamped != 0 {
		t.Errorf("api=%d unresolved=%d lookup_no_link=%d stamped=%d, want 1, 0, 0, 0", res.ResolvedAPI, res.Unresolved, res.LookupNoLink, res.AddressesStamped)
	}
	if row := f.row(author); row.rows != 0 {
		t.Errorf("a resolved address is in the unresolved record: %+v", row)
	}
	if n := f.search.totalCalls(); n != 0 {
		t.Errorf("%d searches ran for an address the commit lookup resolved", n)
	}
	f.accountedFor(res)
}

// TestAuthorWithoutALoginIsNotTheCommitter: an author object that carries no
// login names no account. It is "no account linked", whatever the committer
// is: unresolved, not the committer.
func TestAuthorWithoutALoginIsNotTheCommitter(t *testing.T) {
	for name, authorJSON := range map[string]string{
		"an empty object":         `{}`,
		"an id and no login":      `{"id": 4242}`,
		"an empty login":          `{"login": "", "id": 4242}`,
		"a login of another type": `{"login": null, "id": 4242}`,
	} {
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t)
			author := f.addr("nologin")
			hash := f.commit(author)
			f.api.set(hash, answerBody(`{"sha":"%s","author":`+authorJSON+`,"committer":{"login":"`+f.committerLogin+`","id":77}}`))

			res := f.mustCycle()

			if c := f.credit(hash); c.login != "" || c.authorID != "" {
				t.Errorf("the commit is credited to (%q, %q)", c.login, c.authorID)
			}
			if n := f.contributorsOf(f.committerLogin) + f.identityWrites(author); n != 0 {
				t.Errorf("%d identity row(s) were written", n)
			}
			if res.Unresolved != 1 || res.ResolvedAPI != 0 || res.LookupNoLink != 1 {
				t.Errorf("unresolved=%d api=%d lookup_no_link=%d, want 1, 0, 1", res.Unresolved, res.ResolvedAPI, res.LookupNoLink)
			}
		})
	}
}

// TestDecodeCommitLookup (pure): what each answer of the commit API is.
// Only an author object with a login is an account. A 200 with no such
// author is "no account linked" when the body is the commit that was asked
// about, and proves nothing when it is not. The committer is in none of
// them.
func TestDecodeCommitLookup(t *testing.T) {
	const sha = "00000000000000000000000000000000030500aa"
	for _, tc := range []struct {
		name, body string
		want       lookupOutcome
		login      string
		id         int64
	}{
		{"linked author", `{"sha":"` + sha + `","author":{"login":"octo","id":7,"node_id":"n","type":"User"},"committer":{"login":"web-flow","id":19864447}}`, lookupLinked, "octo", 7},
		{"linked author, committer null", `{"sha":"` + sha + `","author":{"login":"octo","id":7},"committer":null}`, lookupLinked, "octo", 7},
		// A linked author is taken as before whatever the body says of the
		// commit: this release changes nothing for an author that is found.
		{"linked author, no sha in the body", `{"author":{"login":"octo","id":7}}`, lookupLinked, "octo", 7},
		{"author null, committer an account", `{"sha":"` + sha + `","author":null,"committer":{"login":"web-flow","id":19864447}}`, lookupNoLink, "", 0},
		{"author null, committer null", `{"sha":"` + sha + `","author":null,"committer":null}`, lookupNoLink, "", 0},
		{"author absent", `{"sha":"` + sha + `","commit":{"author":{"name":"n","email":"e"}}}`, lookupNoLink, "", 0},
		{"author an object with no login", `{"sha":"` + sha + `","author":{"id":7},"committer":{"login":"web-flow","id":19864447}}`, lookupNoLink, "", 0},
		{"author with an empty login", `{"sha":"` + sha + `","author":{"login":"","id":7}}`, lookupNoLink, "", 0},
		{"the sha in upper case", `{"sha":"` + strings.ToUpper(sha) + `","author":null}`, lookupNoLink, "", 0},
		// Not the commit that was asked about: no proof of anything.
		{"an empty object", `{}`, lookupNotTheCommit, "", 0},
		{"another commit's sha", `{"sha":"ffffffffffffffffffffffffffffffffffffffff","author":null,"committer":{"login":"web-flow","id":1}}`, lookupNotTheCommit, "", 0},
		{"an error document with status 200", `{"message":"Not Found","documentation_url":"https://docs.github.com/rest"}`, lookupNotTheCommit, "", 0},
		{"null", `null`, lookupNotTheCommit, "", 0},
	} {
		got, err := decodeCommitLookup(strings.NewReader(tc.body), sha)
		if err != nil {
			t.Errorf("%s: error %v", tc.name, err)
			continue
		}
		if got.outcome != tc.want || got.author.Login != tc.login || got.author.UserID != tc.id {
			t.Errorf("%s: outcome %d, author (%q, %d); want outcome %d, author (%q, %d)", tc.name, got.outcome, got.author.Login, got.author.UserID, tc.want, tc.login, tc.id)
		}
		if got.outcome != lookupLinked && got.author != (ghCommitAuthor{}) {
			t.Errorf("%s: an answer with no linked author carries an account: %+v", tc.name, got.author)
		}
	}
	// A body that does not decode is an error, never an answer (SR-16).
	for name, body := range map[string]string{
		"not JSON":         `<html>rate limited</html>`,
		"cut off":          `{"sha":"` + sha + `","author":{"login":"oc`,
		"empty":            ``,
		"an array":         `[]`,
		"author a string":  `{"sha":"` + sha + `","author":"octo"}`,
		"login not a text": `{"sha":"` + sha + `","author":{"login":{"x":1}}}`,
	} {
		got, err := decodeCommitLookup(strings.NewReader(body), sha)
		if err == nil || got.outcome != 0 {
			t.Errorf("%s: (%+v, %v); want an error and no outcome", name, got, err)
		}
	}
	// A lookup that was asked about no commit proves nothing either: an
	// empty hash never "equals" a body that names no commit.
	for _, body := range []string{`{"author":null}`, `{"sha":"","author":null,"committer":{"login":"web-flow","id":1}}`} {
		if got, err := decodeCommitLookup(strings.NewReader(body), ""); err != nil || got.outcome != lookupNotTheCommit {
			t.Errorf("asked about an empty hash, body %s: (outcome %d, %v); want not-the-commit", body, got.outcome, err)
		}
	}
	// The zero outcome is none of the answers.
	if lookupLinked == 0 || lookupNoLink == 0 || lookupNotOnForge == 0 || lookupNotTheCommit == 0 {
		t.Error("an outcome is the zero value: a lookup that returned nothing would read as an answer")
	}
}

// TestCommitLookupTellsItsAnswersApart (no database): through the HTTP
// client, a 404 is "not on the forge", a 200 without a linked author is "no
// account linked", and any other failure is the error, never one of the
// answers.
func TestCommitLookupTellsItsAnswersApart(t *testing.T) {
	lg := slog.New(slog.NewTextHandler(io.Discard, nil))
	const sha = "00000000000000000000000000000000030500bb"
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		want    lookupOutcome
		wantErr error
	}{
		{"404", http.StatusNotFound, ``, lookupNotOnForge, nil},
		{"200, author null, committer set", http.StatusOK, `{"sha":"` + sha + `","author":null,"committer":{"login":"web-flow","id":19864447}}`, lookupNoLink, nil},
		{"200, linked", http.StatusOK, `{"sha":"` + sha + `","author":{"login":"octo","id":7}}`, lookupLinked, nil},
		{"200, not the commit", http.StatusOK, `{}`, lookupNotTheCommit, nil},
		{"422", http.StatusUnprocessableEntity, `{"message":"No commit found for SHA"}`, 0, platform.ErrUnprocessableEntity},
		{"410", http.StatusGone, ``, 0, platform.ErrGone},
	} {
		keys := platform.NewKeyPool([]string{"x"}, lg)
		r := NewCommitResolver(nil, keys, "", lg)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		}))
		r.http = platform.NewHTTPClient(ts.URL, keys, lg, platform.AuthGitHub)
		got, err := r.githubCommitLookup(context.Background(), "o", "r", sha)
		ts.Close()
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) || got.outcome != 0 {
				t.Errorf("%s: (%+v, %v); want the error %v and no outcome", tc.name, got, err, tc.wantErr)
			}
			continue
		}
		if err != nil || got.outcome != tc.want {
			t.Errorf("%s: (outcome %d, %v); want outcome %d", tc.name, got.outcome, err, tc.want)
		}
	}
}

// committerDecodes finds, in Go source whose comments have been taken out
// (comments are not source), what would read the committer's account out
// of a forge answer: a struct tag for the JSON key "committer" (alone or
// with options), or the key as a string of its own (a lookup in a decoded
// map). It returns what it matched.
func committerDecodes(stripped string) []string {
	return regexp.MustCompile("json:\"committer[\",]|[\"`]committer[\"`]").FindAllString(stripped, -1)
}

// TestCollectorDecodesNoCommitterAccount: the fallback is deleted, not
// narrowed. Nothing in the collector package reads a "committer" key out of
// an API answer, so no later change can take the committer for the author
// without first adding the read back (the behavioural tests above then
// fail). The package's facade reads the committer's NAME and ADDRESS from
// git, as columns of the commit: those are not this key.
func TestCollectorDecodesNoCommitterAccount(t *testing.T) {
	// The scan, held against planted inputs first.
	for _, tc := range []struct {
		name, src string
		found     bool
	}{
		{"the removed field", "type t struct {\n\tCommitter *struct{ Login string } `json:\"committer\"`\n}", true},
		{"the field renamed", "type t struct {\n\tAppliedBy *user `json:\"committer\"`\n}", true},
		{"with an option", "type t struct {\n\tC *user `json:\"committer,omitempty\"`\n}", true},
		{"a map lookup", "func f(m map[string]any) any { return m[\"committer\"] }", true},
		{"a raw-string key", "func f(m map[string]any) any { return m[`committer`] }", true},
		{"the tag in a comment", "// the API's `json:\"committer\"` is never read\ntype t struct{ A int }", false},
		{"the key in a block comment", "/* m[\"committer\"] */\ntype t struct{ A int }", false},
		{"git's committer name and address", "type t struct {\n\tN string `json:\"committer_name\"`\n\tE string `json:\"committer_email\"`\n}", false},
		{"a field named so with another key", "type t struct {\n\tCommitterName string\n}", false},
		{"a word in a longer string", "var s = \"the committer is not the author\"", false},
	} {
		if got := committerDecodes(srctest.StripGoComments("package p\n" + tc.src)); (len(got) > 0) != tc.found {
			t.Errorf("planted %q: the scan found %v, want found = %v", tc.name, got, tc.found)
		}
	}
	// The package: every non-test file, wherever the lookup's decoding
	// lives (the tag in another file of the package counts).
	files := srctest.PackageFiles(t, "internal/collector", 40)
	for name, src := range files {
		if got := committerDecodes(srctest.StripGoComments(src)); len(got) != 0 {
			t.Errorf("%s reads the committer out of an answer (%v): the committer is never taken for the author", name, got)
		}
	}
	// The scan reads the file the lookup is in.
	// comments-kept: only the name of the lookup's file is taken; no text of it is matched here.
	if _, file := srctest.PackageFuncAt(t, "internal/collector", "func (r *CommitResolver) githubCommitLookup("); files[file] == "" {
		t.Fatalf("the commit lookup is in %s, which the scan did not read", file)
	}
}
