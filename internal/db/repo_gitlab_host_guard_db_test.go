// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// The host guard at the one door every catalog write goes through (SR-18;
// summary/77 §1 item 1, the forge-instances release's classifyRepoPlatform brought forward with
// the configured gitlab.base_url as its registry): UpsertRepo stores a
// GitLab repository whose host is not the configured GitLab instance as
// generic git (3), whatever platform its caller parsed. A store nobody
// configured takes gitlab.base_url's default, gitlab.com.
func TestUpsertRepoStoresAGitLabRepositoryOffTheConfiguredInstanceAsGitOnly(t *testing.T) {
	store, ctx := openSR5Store(t)
	const prefix = "_avhostguard-"
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE repo_owner LIKE $1`, prefix+"%")
	}
	clean()
	t.Cleanup(clean)
	n := 0
	stored := func(p model.Platform, host string) int16 {
		t.Helper()
		n++
		owner := prefix + pathsTag("o")
		url := "https://" + host + "/" + owner + "/p"
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: p, GitURL: url, Owner: owner, Name: "p"})
		if err != nil {
			t.Fatalf("UpsertRepo(%s): %v", url, err)
		}
		var got int16
		if err := store.pool.QueryRow(ctx, `SELECT platform_id FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}
	gl, gh, git := int16(model.PlatformGitLab), int16(model.PlatformGitHub), int16(model.PlatformGenericGit)
	for _, c := range []struct {
		what    string
		apiBase *string
		p       model.Platform
		host    string
		want    int16
	}{
		{"unconfigured store, gitlab.com", nil, model.PlatformGitLab, "gitlab.com", gl},
		{"unconfigured store, a self-hosted GitLab", nil, model.PlatformGitLab, "gitlab.example.invalid", git},
		{"unconfigured store, GitHub", nil, model.PlatformGitHub, "github.com", gh},
		{"self-hosted configured, its own host", ptr("https://gitlab.example.invalid/api/v4"), model.PlatformGitLab, "gitlab.example.invalid", gl},
		{"self-hosted configured, gitlab.com", ptr("https://gitlab.example.invalid/api/v4"), model.PlatformGitLab, "gitlab.com", git},
		{"self-hosted configured, GitHub", ptr("https://gitlab.example.invalid/api/v4"), model.PlatformGitHub, "github.com", gh},
		{"no instance configured, gitlab.com", ptr(""), model.PlatformGitLab, "gitlab.com", git},
		{"default configured explicitly, gitlab.com", ptr(platform.PublicGitLabAPIBase), model.PlatformGitLab, "gitlab.com", gl},
	} {
		if c.apiBase != nil {
			store.SetGitLabBaseURL(*c.apiBase)
		}
		if got := stored(c.p, c.host); got != c.want {
			t.Errorf("%s: platform %d on %s stored as %d, want %d", c.what, c.p, c.host, got, c.want)
		}
	}
	if n != 8 {
		t.Fatalf("examined %d adds, want 8", n)
	}
}

func ptr(s string) *string { return &s }

// A case variant of a platform-2 row an earlier release stored on a host
// that is not the configured instance (review round 1 of 0.29.296, B3; the
// reviewer's TestZZCaseVariantOfLegacyOffInstanceRow). The guard demoted the
// request to generic git BEFORE the case-variant resolution, which runs for
// platforms 1 and 2 only, so the variant was inserted as a second row of the
// same repository. The variant is resolved under the platform its caller
// parsed; only a NEW row is demoted, and the stored row keeps its platform
// (as ON CONFLICT (repo_git) does: it never writes platform_id), its job's
// guard collecting it git-only.
func TestACaseVariantOfAStoredOffInstanceGitLabRowIsThatRow(t *testing.T) {
	store, ctx := openSR5Store(t)
	owner := "_AvHostCase-" + pathsTag("o")
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE lower(repo_owner) = lower($1)`, owner)
	}
	clean()
	t.Cleanup(clean)
	stored := "https://gitlab.gnome.org/" + owner + "/Repo"
	var legacy int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
		VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 2, $1, 'Repo', $2)
		RETURNING repo_id`, stored, owner).Scan(&legacy); err != nil {
		t.Fatal(err)
	}
	lower := "https://gitlab.gnome.org/" + strings.ToLower(owner) + "/repo"
	id, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: lower, Owner: strings.ToLower(owner), Name: "repo"})
	if err != nil {
		t.Fatalf("UpsertRepo(%s): %v", lower, err)
	}
	var rows int
	var platformID int16
	if err := store.pool.QueryRow(ctx, `SELECT count(*), max(platform_id) FROM aveloxis_data.repos WHERE lower(repo_git) = lower($1)`, stored).Scan(&rows, &platformID); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("the case variant %s of the stored platform-2 row %s became a second row: %d rows, want 1", lower, stored, rows)
	}
	if id != legacy {
		t.Errorf("UpsertRepo returned repo_id %d, want the stored row's %d", id, legacy)
	}
	if platformID != int16(model.PlatformGitLab) {
		t.Errorf("the stored row's platform_id is %d after the re-add, want 2: an existing row keeps its platform", platformID)
	}

	// A new off-instance URL (no stored variant) is still demoted.
	fresh := "https://gitlab.gnome.org/" + owner + "/Other"
	fid, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: fresh, Owner: owner, Name: "Other"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, `SELECT platform_id FROM aveloxis_data.repos WHERE repo_id = $1`, fid).Scan(&platformID); err != nil {
		t.Fatal(err)
	}
	if platformID != int16(model.PlatformGenericGit) {
		t.Errorf("a new off-instance GitLab URL was stored as platform %d, want generic git (3)", platformID)
	}
}

// Two case spellings of a NEW off-instance GitLab URL (review round 2 of
// 0.29.296, R2A-1; the reviewer's shape). Before 0.29.296 both spellings
// were platform 2 and the case-variant resolution made them one row; the
// demotion stores the first as generic git, which that resolution (platforms
// 1 and 2) never reads, so the second became a second row of the same
// repository. A caller that parsed a forge platform whose row will be
// demoted resolves the variant among the host's platform-3 rows too, and
// FindRepoByURL (the web's and the API's lookup before UpsertRepo) answers
// the same. A repository added AS generic git stays byte-exact (v0.25.32).
func TestTwoCaseSpellingsOfANewOffInstanceGitLabURLAreOneRow(t *testing.T) {
	store, ctx := openSR5Store(t)
	store.SetGitLabBaseURL(platform.PublicGitLabAPIBase) // the configured instance: gitlab.com
	owner := "_AvHostNew-" + pathsTag("o")
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE lower(repo_owner) = lower($1)`, owner)
	}
	clean()
	t.Cleanup(clean)
	add := func(p model.Platform, url, o, n string) int64 {
		t.Helper()
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: p, GitURL: url, Owner: o, Name: n})
		if err != nil {
			t.Fatalf("UpsertRepo(%s): %v", url, err)
		}
		return id
	}
	rowsLike := func(url string) (n int, platformID int16) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT count(*), coalesce(max(platform_id), 0) FROM aveloxis_data.repos WHERE lower(repo_git) = lower($1)`, url).Scan(&n, &platformID); err != nil {
			t.Fatal(err)
		}
		return n, platformID
	}

	lower := "https://gitlab.example.invalid/" + strings.ToLower(owner) + "/repo"
	mixed := "https://gitlab.example.invalid/" + owner + "/Repo"
	first := add(model.PlatformGitLab, lower, strings.ToLower(owner), "repo")
	second := add(model.PlatformGitLab, mixed, owner, "Repo")
	if n, p := rowsLike(lower); n != 1 {
		t.Errorf("two case spellings of the new off-instance URL %s became %d rows, want 1", lower, n)
	} else if p != int16(model.PlatformGenericGit) {
		t.Errorf("the off-instance row is platform %d, want generic git (3)", p)
	}
	if second != first {
		t.Errorf("the second spelling returned repo_id %d, want the first row's %d", second, first)
	}
	upper := "https://gitlab.example.invalid/" + strings.ToUpper(owner) + "/REPO"
	if got, err := store.FindRepoByURL(ctx, upper); err != nil {
		t.Fatalf("FindRepoByURL(%s): %v", upper, err)
	} else if got != first {
		t.Errorf("FindRepoByURL(%s) = %d, want the stored row %d (UpsertRepo resolves it there)", upper, got, first)
	}

	// Added AS generic git: byte-exact, on any host.
	for _, host := range []string{"git.example.invalid", "gitlab.example.invalid"} {
		gLower := "https://" + host + "/" + strings.ToLower(owner) + "/gen"
		gMixed := "https://" + host + "/" + owner + "/Gen"
		a := add(model.PlatformGenericGit, gLower, strings.ToLower(owner), "gen")
		b := add(model.PlatformGenericGit, gMixed, owner, "Gen")
		if a == b {
			t.Errorf("%s: two case spellings added as generic git resolved to one row %d; generic git stays byte-exact", host, a)
		}
	}
	// A generic host's case variant is not found (byte-exact lookup).
	if got, err := store.FindRepoByURL(ctx, "https://git.example.invalid/"+strings.ToUpper(owner)+"/GEN"); err != nil {
		t.Fatal(err)
	} else if got != 0 {
		t.Errorf("FindRepoByURL resolved a case variant on a generic-git host to %d, want 0 (byte-exact)", got)
	}
}

// Two case spellings of a NEW off-instance GitLab URL added AT ONCE (review
// round 3 of 0.29.296, R3A-1; the reviewer's probe, 40 duplicates in 40
// pairs). The sequential case above resolves the second spelling to the
// first row, but uq_repos_repo_git_ci is partial to platforms 1 and 2, so
// nothing stopped two concurrent adders that both missed the lookup from
// inserting two platform-3 rows. A demoted add takes a transaction-level
// advisory lock on the lower-cased URL around its lookup and its INSERT.
func TestConcurrentCaseSpellingsOfANewOffInstanceGitLabURLAreOneRow(t *testing.T) {
	store, ctx := openSR5Store(t)
	store.SetGitLabBaseURL(platform.PublicGitLabAPIBase) // the configured instance: gitlab.com
	prefix := "_AvHostRace-" + pathsTag("o")
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE lower(repo_owner) LIKE lower($1)`, prefix+"%")
	}
	clean()
	t.Cleanup(clean)
	const pairs = 40
	dups := 0
	for i := range pairs {
		owner := prefix + "-" + strconv.Itoa(i)
		urls := []string{
			"https://gitlab.example.invalid/" + owner + "/repo",
			"https://gitlab.example.invalid/" + owner + "/REPO",
		}
		start := make(chan struct{})
		errs := make([]error, len(urls))
		var wg sync.WaitGroup
		for j, u := range urls {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, errs[j] = store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: u, Owner: owner, Name: u[strings.LastIndex(u, "/")+1:]})
			}()
		}
		close(start)
		wg.Wait()
		for j, err := range errs {
			if err != nil {
				t.Fatalf("pair %d: UpsertRepo(%s): %v", i, urls[j], err)
			}
		}
		var n int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.repos WHERE lower(repo_git) = lower($1)`, urls[0]).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			dups++
		}
	}
	if dups != 0 {
		t.Errorf("%d of %d concurrent pairs of case spellings of a new off-instance GitLab URL became two rows, want 0", dups, pairs)
	}
}

// A failed case-variant lookup for a URL the host guard demotes is not "no
// variant" (review round 3 of 0.29.296, R3A-1; SR-5): UpsertRepo returns it
// and writes nothing. Before, the error fell through to the INSERT, which
// could mint the second row the lookup exists to prevent. Both lookups a
// demoted URL makes are covered: the forge rows' (a platform-2 row an
// earlier release stored off the instance) and the demoted rows'.
// FindRepoByURL returns its lookup's error too.
func TestADemotedURLsFailedCaseVariantLookupIsReturned(t *testing.T) {
	store, ctx := openSR5Store(t)
	store.SetGitLabBaseURL(platform.PublicGitLabAPIBase)
	owner := "_AvHostLookupErr-" + pathsTag("o")
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE lower(repo_owner) = lower($1)`, owner)
	}
	clean()
	t.Cleanup(clean)
	t.Cleanup(func() { store.caseVariantRead = nil })
	injected := errors.New("injected case-variant lookup failure")
	examined := 0
	for _, failing := range []caseVariantRows{forgeRows, demotedRows} {
		examined++
		store.caseVariantRead = func(among caseVariantRows) error {
			if among == failing {
				return injected
			}
			return nil
		}
		url := "https://gitlab.example.invalid/" + owner + "/r" + strconv.Itoa(int(failing))
		_, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: url, Owner: owner, Name: "r" + strconv.Itoa(int(failing))})
		if !errors.Is(err, injected) {
			t.Errorf("rows %d: UpsertRepo(%s) with its case-variant lookup failing = %v, want the lookup's error", failing, url, err)
		}
		var n int
		if qerr := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.repos WHERE lower(repo_git) = lower($1)`, url).Scan(&n); qerr != nil {
			t.Fatal(qerr)
		}
		if n != 0 {
			t.Errorf("rows %d: a failed lookup still wrote %d row(s) for %s, want 0", failing, n, url)
		}
	}
	store.caseVariantRead = func(among caseVariantRows) error {
		if among == demotedRows {
			return injected
		}
		return nil
	}
	if _, err := store.FindRepoByURL(ctx, "https://gitlab.example.invalid/"+owner+"/find"); !errors.Is(err, injected) {
		t.Errorf("FindRepoByURL with its demoted-row lookup failing = %v, want the lookup's error", err)
	}
	if examined != 2 {
		t.Fatalf("examined %d failing lookups, want 2", examined)
	}
}

// GitHub and the configured GitLab instance resolve a case variant among
// platform-1/2 rows only, as since v0.25.32 (review round 3 of 0.29.296,
// R3A-5: the two lookups became one helper with the row set as a parameter,
// and the platform-1/2 behaviour must not move). A generic-git row of the
// same letters (a host may be case-sensitive) is never the forge URL's row,
// and the add is a new row of the caller's platform. Before this, only a
// source pin held the gate.
func TestAForgeURLNeverResolvesToAGenericGitCaseVariant(t *testing.T) {
	store, ctx := openSR5Store(t)
	store.SetGitLabBaseURL(platform.PublicGitLabAPIBase)
	owner := "_AvForgeGate-" + pathsTag("o")
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repos WHERE lower(repo_owner) = lower($1)`, owner)
	}
	clean()
	t.Cleanup(clean)
	examined := 0
	for _, c := range []struct {
		host string
		p    model.Platform
	}{{"github.com", model.PlatformGitHub}, {"gitlab.com", model.PlatformGitLab}} {
		examined++
		stored := "https://" + c.host + "/" + owner + "/Repo"
		var generic int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
			VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 3, $1, 'Repo', $2)
			RETURNING repo_id`, stored, owner).Scan(&generic); err != nil {
			t.Fatal(err)
		}
		lower := "https://" + c.host + "/" + strings.ToLower(owner) + "/repo"
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: c.p, GitURL: lower, Owner: strings.ToLower(owner), Name: "repo"})
		if err != nil {
			t.Fatalf("UpsertRepo(%s): %v", lower, err)
		}
		if id == generic {
			t.Errorf("%s: the %s URL %s resolved to the generic-git row %d of another case; a forge URL resolves among platforms 1 and 2 only", c.host, c.p, lower, generic)
		}
		var p int16
		var git string
		if err := store.pool.QueryRow(ctx, `SELECT platform_id, repo_git FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&p, &git); err != nil {
			t.Fatal(err)
		}
		if p != int16(c.p) || git != lower {
			t.Errorf("%s: the add stored (%d, %s), want (%d, %s)", c.host, p, git, c.p, lower)
		}
		if got, err := store.FindRepoByURL(ctx, lower); err != nil || got != id {
			t.Errorf("%s: FindRepoByURL(%s) = %d, %v; want the new row %d", c.host, lower, got, err, id)
		}
	}
	if examined != 2 {
		t.Fatalf("examined %d forge hosts, want 2", examined)
	}
}
