// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// TestStagedGitAuthorIsStoredByAddressNeverUnderItsName drives the staged
// processor over the real store (operator, 2026-11-29: cntrb_login holds a
// forge username, never a person's name). A staged contributor with no
// forge identity is a git author: it is stored once by its address with an
// empty cntrb_login, whether the payload carries no Login (what the GitLab
// client yields now) or a name as Login (a payload staged by an earlier
// release and processed by this one). A forge user observed afterwards
// whose LOGIN is the author's name gets a row of its own.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).
func TestStagedGitAuthorIsStoredByAddressNeverUnderItsName(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := db.RunMigrations(ctx, store, logger); err != nil {
		t.Fatalf("RunMigrations: %v", err)
	}
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	slug := fmt.Sprintf("zzgitauthor%d", time.Now().UnixNano())
	cleanup := func() {
		for _, sql := range []string{
			`DELETE FROM aveloxis_ops.staging WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git ILIKE '%` + slug + `%')`,
			`DELETE FROM aveloxis_ops.collection_queue WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git ILIKE '%` + slug + `%')`,
			`DELETE FROM aveloxis_data.repos WHERE repo_git ILIKE '%` + slug + `%'`,
			`DELETE FROM aveloxis_data.contributors_aliases WHERE alias_email LIKE '` + slug + `%'`,
			`DELETE FROM aveloxis_data.contributor_login_history WHERE login LIKE '` + slug + `%'`,
			`DELETE FROM aveloxis_data.contributor_identities WHERE login LIKE '` + slug + `%'`,
			`DELETE FROM aveloxis_data.contributors WHERE cntrb_login LIKE '` + slug + `%' OR cntrb_email LIKE '` + slug + `%'`,
		} {
			cleanupExec(ctx, raw, sql)
		}
	}
	cleanup()
	t.Cleanup(cleanup)

	repoID, err := store.UpsertRepo(ctx, &model.Repo{
		Platform: model.PlatformGitLab,
		GitURL:   "https://gitlab.com/" + slug + "/repo",
		Owner:    slug, Name: "repo",
	})
	if err != nil {
		t.Fatalf("UpsertRepo: %v", err)
	}
	process := func(contribs ...model.Contributor) {
		t.Helper()
		sw := db.NewStagingWriter(store, repoID, int16(model.PlatformGitLab), logger)
		for _, c := range contribs {
			if err := sw.Stage(ctx, EntityContributor, c); err != nil {
				t.Fatalf("Stage: %v", err)
			}
		}
		if err := sw.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := NewProcessor(store, logger).ProcessRepo(ctx, repoID, int16(model.PlatformGitLab)); err != nil {
			t.Fatalf("ProcessRepo: %v", err)
		}
	}
	count := func(sql string, args ...any) int {
		t.Helper()
		var n int
		if err := raw.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// The author's name is also a string a forge login could be.
	name := slug + "name"
	address, oldShapeAddress := slug+"-a@example.org", slug+"-b@example.org"
	process(
		model.Contributor{Email: address, FullName: name},
		// As an earlier release staged it: the name in Login.
		model.Contributor{Login: name, Email: oldShapeAddress, FullName: name},
		// No address: a name alone identifies nobody.
		model.Contributor{FullName: slug + "nobody"},
	)

	if n := count(`SELECT count(*) FROM aveloxis_data.contributors WHERE cntrb_login LIKE $1`, slug+"%"); n != 0 {
		t.Errorf("%d contributor rows hold a git author's name in cntrb_login, want 0", n)
	}
	for _, addr := range []string{address, oldShapeAddress} {
		if n := count(`SELECT count(*) FROM aveloxis_data.contributors
			WHERE cntrb_email = $1 AND cntrb_login = '' AND cntrb_full_name = $2 AND COALESCE(cntrb_deleted, 0) = 0`, addr, name); n != 1 {
			t.Errorf("git author %s: %d rows with an empty login and the name in cntrb_full_name, want 1", addr, n)
		}
	}
	if n := count(`SELECT count(*) FROM aveloxis_data.contributors WHERE cntrb_full_name = $1`, slug+"nobody"); n != 0 {
		t.Errorf("an author with no address made %d contributor rows, want 0", n)
	}

	// Observed again: no second row.
	process(model.Contributor{Email: address, FullName: name})
	if n := count(`SELECT count(*) FROM aveloxis_data.contributors WHERE LOWER(cntrb_email) = LOWER($1)`, address); n != 1 {
		t.Errorf("the author observed again: %d rows for the address, want 1", n)
	}

	// A forge user whose LOGIN is the author's name, observed afterwards.
	const forgeUserID = 987_650_001
	process(model.Contributor{Login: name, Identities: []model.ContributorIdentity{{
		Platform: model.PlatformGitLab, UserID: forgeUserID, Login: name,
	}}})
	if n := count(`SELECT count(*) FROM aveloxis_data.contributors c
		JOIN aveloxis_data.contributor_identities i ON i.cntrb_id = c.cntrb_id
		WHERE c.cntrb_email IN ($1, $2)`, address, oldShapeAddress); n != 0 {
		t.Errorf("the forge user landed on a git author's row (%d identity rows on the authors' rows), want 0", n)
	}
	if n := count(`SELECT count(*) FROM aveloxis_data.contributors WHERE cntrb_login = $1 AND COALESCE(cntrb_email, '') = ''`, name); n != 1 {
		t.Errorf("the forge user: %d rows of its own under its login, want 1", n)
	}
}
