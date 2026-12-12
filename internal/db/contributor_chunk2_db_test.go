// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A batch identity with no forge user id writes no identity row (0.29.278;
// the operator's decision of 2026-11-29). Identity rows are keyed by
// (platform, user id): with id 0 every such identity of a platform funnels
// into ONE row whose login is overwritten by each and whose contributor
// stays the first one's. v0.27.108 fixed this in Resolve and deleted the
// rows; the batch path went on writing them. The observation of the login
// is still recorded, and an identity with a real id beside it is written.
func TestABatchIdentityWithNoUserIDWritesNoIdentityRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	uid := time.Now().UnixNano()%1_000_000_000 + 9_600_000_000
	loginOnly := fmt.Sprintf("c2-noid-%d", uid)
	other := fmt.Sprintf("c2-noid-other-%d", uid)
	withID := fmt.Sprintf("c2-withid-%d", uid)
	t.Cleanup(func() {
		c := context.Background()
		for _, l := range []string{loginOnly, other, withID} {
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_identities WHERE login = $1`, l)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_login_history WHERE cntrb_id IN (SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login = $1)`, l)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login = $1`, l)
		}
	})
	// The premise is about rows this test makes: none with id 0 may be
	// left by another test for these logins.
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{
		{Login: loginOnly, Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: 0, Login: loginOnly, Type: "User"}}},
		{Login: other, Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: 0, Login: other, Type: "User"}}},
		{ID: PlatformUUID(int(model.PlatformGitHub), uid), Login: withID,
			Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: uid, Login: withID, Type: "User"}}},
	}); err != nil {
		t.Fatal(err)
	}
	var zero, real, history int
	if err := store.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE i.platform_user_id <= 0), count(*) FILTER (WHERE i.platform_user_id = $4)
		  FROM aveloxis_data.contributor_identities i
		 WHERE i.login IN ($1, $2, $3)
		    OR i.cntrb_id IN (SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login IN ($1, $2, $3))`,
		loginOnly, other, withID, uid).Scan(&zero, &real); err != nil {
		t.Fatal(err)
	}
	if zero != 0 {
		t.Errorf("%d identity row(s) with no forge user id were written; an identity row is keyed by that id and none may carry 0", zero)
	}
	if real != 1 {
		t.Errorf("%d identity row(s) for the identity that has an id, want 1", real)
	}
	if err := store.pool.QueryRow(ctx, `
		SELECT count(*) FROM aveloxis_data.contributor_login_history h
		  JOIN aveloxis_data.contributors c ON c.cntrb_id = h.cntrb_id
		 WHERE c.cntrb_login IN ($1, $2) AND h.login = c.cntrb_login`, loginOnly, other).Scan(&history); err != nil {
		t.Fatal(err)
	}
	if history != 2 {
		t.Errorf("%d login observations recorded for the two identities with no id, want 2: only the identity row is withheld", history)
	}
}

// The profile enrichment looks logins up on GitHub, and only a login there
// is GitHub evidence for (0.29.283; the operator's decision of 2026-11-29,
// "Option 1, require GitHub evidence"; SR-6). 0.29.278 also offered a row
// with no forge evidence at all, and that is what a GitLab project's git
// contributors are: stored with the git author's NAME as the login and
// nothing else, so "alex" was looked up as GitHub's alex and that person's
// profile and GitHub identity were written onto the row (review of
// 0.29.278). An identity row with no forge user id is evidence of nothing.
func TestOnlyContributorsWithGitHubEvidenceAreOfferedForGitHubEnrichment(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := pathsTag("forge")
	uid := time.Now().UnixNano()%1_000_000_000 + 9_700_000_000
	seed := func(suffix string) string {
		return seedR6Contributor(t, store, tag+suffix, tag+suffix+"@example.org", nil)
	}
	identity := func(id string, platform model.Platform, userID int64, login string) {
		t.Helper()
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
			VALUES ($1::uuid, $2, $3, $4)`, id, int16(platform), userID, login)
	}
	set := func(id, assignments string, args ...any) {
		t.Helper()
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+assignments+` WHERE cntrb_id = $1::uuid`, append([]any{id}, args...)...)
	}
	seed("-name-only") // a GitLab git contributor: a name in the login column
	set(seed("-gh-login"), `gh_login = upper(cntrb_login)`)
	identity(seed("-gh-identity"), model.PlatformGitHub, uid+1, tag+"-GH-IDENTITY")
	// A GitHub user id alone does not say the stored login is GitHub's.
	set(seed("-gh-id-only"), `gh_user_id = $2`, uid+2)
	set(seed("-gl-id"), `gl_id = $2`, uid+3)
	set(seed("-gl-username"), `gl_username = cntrb_login`)
	identity(seed("-gl-identity"), model.PlatformGitLab, uid+4, tag+"-gl-identity")
	both := seed("-both")
	identity(both, model.PlatformGitLab, uid+5, tag+"-both")
	identity(both, model.PlatformGitHub, uid+6, tag+"-both")
	// A GitHub identity under ANOTHER login is not evidence for this one.
	identity(seed("-gh-renamed"), model.PlatformGitHub, uid+7, tag+"-someone-else")
	// NULL, where every writer stores '': no evidence, and NOT of the rule
	// must then be true (round 10). And a row with no login matches nothing.
	set(seed("-gh-null"), `gh_login = NULL`)
	// The row with id 0 that releases before 0.29.278 wrote: not evidence.
	identity(seed("-gh-id-zero"), model.PlatformGitHub, 0, tag+"-gh-id-zero")
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.contributor_identities WHERE login = $1`, tag+"-gh-id-zero")
	})

	thin, err := NewContributorResolver(store).GetThinContributorLogins(ctx, 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, l := range thin {
		listed[l.Login] = true
	}
	for suffix, want := range map[string]bool{
		"-gh-login": true, "-gh-identity": true, "-both": true,
		"-name-only": false, "-gh-id-only": false, "-gl-id": false, "-gl-username": false,
		"-gl-identity": false, "-gh-renamed": false, "-gh-id-zero": false, "-gh-null": false,
	} {
		if listed[tag+suffix] != want {
			t.Errorf("contributor %s offered for GitHub enrichment = %v, want %v", tag+suffix, listed[tag+suffix], want)
		}
	}
}

// A thin contributor with a GitLab user id, and no GitHub evidence, is
// offered for a lookup on GitLab by that id (0.29.283; the operator's
// decision of 2026-11-29; worklist item 62). The answer is applied to the
// row only under that id, fills only what is empty, and stamps the cooldown;
// a stamp alone is the same statement with nothing to fill.
func TestGitLabMembersAreOfferedAndTheirProfileIsFillOnly(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := pathsTag("glenrich")
	uid := time.Now().UnixNano()%1_000_000_000 + 9_800_000_000
	seed := func(suffix string) string {
		return seedR6Contributor(t, store, tag+suffix, tag+suffix+"@example.org", nil)
	}
	set := func(id, assignments string, args ...any) {
		t.Helper()
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+assignments+` WHERE cntrb_id = $1::uuid`, append([]any{id}, args...)...)
	}
	member := seed("-member")
	set(member, `gl_id = $2, gl_username = 'member-on-gitlab'`, uid+1)
	noUsername := seed("-no-username")
	set(noUsername, `gl_id = $2`, uid+2)
	nameOnly := seed("-name-only")
	set(nameOnly, `gl_username = cntrb_login`) // a username and no id: nothing exact to ask by
	zeroID := seed("-zero-id")
	set(zeroID, `gl_id = 0`) // not a GitLab user id
	nullGitHub := seed("-null-gh-login")
	set(nullGitHub, `gl_id = $2, gh_login = NULL`, uid+7) // NULL is no GitHub evidence: offered
	alsoGitHub := seed("-also-github")
	set(alsoGitHub, `gl_id = $2, gh_login = cntrb_login`, uid+3) // GitHub's lookup has it
	recent := seed("-recent")
	set(recent, `gl_id = $2, cntrb_last_enriched_at = NOW() - INTERVAL '2 days'`, uid+4)
	deleted := seed("-deleted")
	set(deleted, `gl_id = $2, cntrb_deleted = 1`, uid+5)
	hasCompany := seed("-has-company")
	set(hasCompany, `gl_id = $2, cntrb_company = 'kept'`, uid+6)

	offered, err := store.GetThinGitLabContributors(ctx, 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, c := range offered {
		got[c.CntrbID] = c.GitLabID
	}
	for id, want := range map[string]int64{member: uid + 1, noUsername: uid + 2, nullGitHub: uid + 7} {
		if got[id] != want {
			t.Errorf("contributor %s offered with GitLab id %d, want %d", id, got[id], want)
		}
	}
	for name, id := range map[string]string{"also on GitHub": alsoGitHub, "enriched within the cooldown": recent, "deleted": deleted, "with a company": hasCompany,
		"with a GitLab username and no id": nameOnly, "with the id 0": zeroID} {
		if _, ok := got[id]; ok {
			t.Errorf("a contributor %s is offered for the GitLab lookup", name)
		}
	}
	if one, err := store.GetThinGitLabContributors(ctx, 1); err != nil || len(one) != 1 {
		t.Errorf("a limit of one: %d contributors (%v)", len(one), err)
	}

	read := func(id string) (company, location string, stamped bool) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT COALESCE(cntrb_company, ''), COALESCE(cntrb_location, ''), cntrb_last_enriched_at IS NOT NULL
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id).Scan(&company, &location, &stamped); err != nil {
			t.Fatal(err)
		}
		return
	}
	// Under another id nothing is written: the owning layer checks it.
	if n, err := store.RecordGitLabProfile(ctx, member, uid+999, "Wrong Co", "Nowhere"); err != nil || n != 0 {
		t.Fatalf("a profile under another GitLab id wrote %d rows (%v), want 0", n, err)
	}
	if c, l, stamped := read(member); c != "" || l != "" || stamped {
		t.Fatalf("after a refused write the row holds %q, %q, stamped=%v", c, l, stamped)
	}
	if n, err := store.RecordGitLabProfile(ctx, member, uid+1, "Example Co", "Lisbon"); err != nil || n != 1 {
		t.Fatalf("the profile wrote %d rows (%v), want 1", n, err)
	}
	if c, l, stamped := read(member); c != "Example Co" || l != "Lisbon" || !stamped {
		t.Errorf("the row holds %q, %q, stamped=%v", c, l, stamped)
	}
	// Fill-only: what is there stays, each field for itself.
	if _, err := store.RecordGitLabProfile(ctx, member, uid+1, "Other Co", "Other City"); err != nil {
		t.Fatal(err)
	}
	if c, l, _ := read(member); c != "Example Co" || l != "Lisbon" {
		t.Errorf("a second profile replaced what was stored: %q, %q", c, l)
	}
	// A stamp alone, and a deleted row is not written.
	if n, err := store.RecordGitLabProfile(ctx, noUsername, uid+2, "", ""); err != nil || n != 1 {
		t.Fatalf("a stamp alone wrote %d rows (%v), want 1", n, err)
	}
	if c, l, stamped := read(noUsername); c != "" || l != "" || !stamped {
		t.Errorf("a stamp alone left %q, %q, stamped=%v", c, l, stamped)
	}
	// A stored empty string stays an empty string (round 10: it became NULL).
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_company = '', cntrb_location = '' WHERE cntrb_id = $1::uuid`, nullGitHub)
	if _, err := store.RecordGitLabProfile(ctx, nullGitHub, uid+7, "", ""); err != nil {
		t.Fatal(err)
	}
	// And a stored NULL stays NULL.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_company = NULL, cntrb_location = NULL WHERE cntrb_id = $1::uuid`, noUsername)
	if _, err := store.RecordGitLabProfile(ctx, noUsername, uid+2, "", ""); err != nil {
		t.Fatal(err)
	}
	var keptNull bool
	if err := store.pool.QueryRow(ctx, `SELECT cntrb_company IS NULL AND cntrb_location IS NULL FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, noUsername).Scan(&keptNull); err != nil || !keptNull {
		t.Errorf("a stamp alone changed a stored NULL company or location (kept=%v, %v)", keptNull, err)
	}
	var keptEmpty bool
	if err := store.pool.QueryRow(ctx, `SELECT cntrb_company = '' AND cntrb_location = '' FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, nullGitHub).Scan(&keptEmpty); err != nil || !keptEmpty {
		t.Errorf("a stamp alone changed a stored empty company or location (kept=%v, %v)", keptEmpty, err)
	}
	if n, err := store.RecordGitLabProfile(ctx, deleted, uid+5, "X", "Y"); err != nil || n != 0 {
		t.Errorf("a deleted contributor's row was written: %d rows (%v)", n, err)
	}
}

// The GitLab instance the enrichment asks is recorded once and never
// replaced (0.29.285): a GitLab user id is a number of one instance.
func TestTheGitLabEnrichmentInstanceIsClaimedOnce(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, gitLabEnrichmentInstanceMarker)
	}
	clean()
	t.Cleanup(clean)
	first, err := store.ClaimGitLabEnrichmentInstance(ctx, "https://gitlab.example.org")
	if err != nil || first != "https://gitlab.example.org" {
		t.Fatalf("the first claim recorded %q (%v)", first, err)
	}
	again, err := store.ClaimGitLabEnrichmentInstance(ctx, "https://gitlab.com")
	if err != nil || again != "https://gitlab.example.org" {
		t.Errorf("a claim for another instance answered %q (%v), want the one first recorded", again, err)
	}
	// No instance is refused by the store itself, and records nothing
	// (0.29.287: a blank one recorded here refused every real one for good).
	clean()
	for _, blank := range []string{"", "  "} {
		if got, err := store.ClaimGitLabEnrichmentInstance(ctx, blank); !errors.Is(err, ErrNoGitLabInstance) || got != "" {
			t.Errorf("a claim of %q answered %q, %v; want ErrNoGitLabInstance", blank, got, err)
		}
	}
	var rows int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.program_markers WHERE marker = $1`, gitLabEnrichmentInstanceMarker).Scan(&rows); err != nil || rows != 0 {
		t.Errorf("a refused claim left %d marker rows (%v)", rows, err)
	}
}
