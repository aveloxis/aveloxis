// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
)

// displayStr is a column value for the display-login tests: nil is NULL.
func displayStr(v string) *string { return &v }

// The display login is the first NON-EMPTY of cntrb_login, gh_login and
// gl_username, else the empty string, and never NULL. The statement is the
// real expression run by PostgreSQL over every combination of NULL, the
// empty string and a value in the three columns (27), so the test reads the
// database's own NULL and empty-string rules and not a copy of them.
//
// The expression this replaces skipped only NULL in gh_login and
// gl_username, and both columns default to the empty string: the rows
// marked "was empty" showed no login at all.
func TestContributorDisplayLoginIsTheFirstNonEmptyLogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	var null *string
	empty, cntrb, gh, gl := displayStr(""), displayStr("first-seen"), displayStr("gh-now"), displayStr("gl-user")
	cases := []struct {
		cntrb, gh, gl *string
		want          string
	}{
		// cntrb_login NULL (the column is NOT NULL; the expression must
		// still be right if a statement hands it one).
		{null, null, null, ""},
		{null, null, empty, ""},
		{null, null, gl, "gl-user"},
		{null, empty, null, ""},
		{null, empty, empty, ""},
		{null, empty, gl, "gl-user"}, // was empty
		{null, gh, null, "gh-now"},
		{null, gh, empty, "gh-now"},
		{null, gh, gl, "gh-now"},
		// cntrb_login empty: the row a later release writes for a numbered
		// user whose login another row holds.
		{empty, null, null, ""},
		{empty, null, empty, ""},
		{empty, null, gl, "gl-user"},
		{empty, empty, null, ""},
		{empty, empty, empty, ""},
		{empty, empty, gl, "gl-user"}, // was empty
		{empty, gh, null, "gh-now"},
		{empty, gh, empty, "gh-now"},
		{empty, gh, gl, "gh-now"},
		// cntrb_login set: it wins, whatever the others hold.
		{cntrb, null, null, "first-seen"},
		{cntrb, null, empty, "first-seen"},
		{cntrb, null, gl, "first-seen"},
		{cntrb, empty, null, "first-seen"},
		{cntrb, empty, empty, "first-seen"},
		{cntrb, empty, gl, "first-seen"},
		{cntrb, gh, null, "first-seen"},
		{cntrb, gh, empty, "first-seen"},
		{cntrb, gh, gl, "first-seen"},
		// No column is trimmed (no writer and no index trims them): a value
		// of spaces is a value, and is shown as stored.
		{displayStr(" "), gh, gl, " "},
		{empty, displayStr("  "), gl, "  "},
		{empty, empty, displayStr(" "), " "},
	}
	show := func(p *string) string {
		if p == nil {
			return "NULL"
		}
		return fmt.Sprintf("%q", *p)
	}
	for _, tc := range cases {
		name := fmt.Sprintf("cntrb_login=%s gh_login=%s gl_username=%s", show(tc.cntrb), show(tc.gh), show(tc.gl))
		var got *string
		if err := store.pool.QueryRow(ctx, `
			SELECT `+contributorDisplayLoginSQL+`
			  FROM (VALUES ($1::text, $2::text, $3::text)) c(cntrb_login, gh_login, gl_username)`,
			tc.cntrb, tc.gh, tc.gl).Scan(&got); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got == nil {
			t.Errorf("%s: the display login is NULL, want %q: a reader scans it into a string", name, tc.want)
			continue
		}
		if *got != tc.want {
			t.Errorf("%s: display login = %q, want %q (the first non-empty of the three)", name, *got, tc.want)
		}
	}

	// The form the 8Knot views carry (matviewLoginLabelSQL): NULL when no contributor row was joined, the
	// display login (the empty string included) when one was.
	for _, tc := range []struct {
		joined bool
		gl     *string
		want   *string
	}{
		{false, null, nil},
		{true, gl, gl},
		{true, empty, empty},
	} {
		var got *string
		if err := store.pool.QueryRow(ctx, `
			SELECT `+matviewLoginLabelSQL("c")+`
			  FROM (VALUES (CASE WHEN $1::boolean THEN gen_random_uuid() END, CASE WHEN $1::boolean THEN '' END, $2::text, $2::text))
			       c(cntrb_id, cntrb_login, gh_login, gl_username)`,
			tc.joined, tc.gl).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
			t.Errorf("outer-join form, row joined=%v gl_username=%s: got %s, want %s", tc.joined, show(tc.gl), show(got), show(tc.want))
		}
	}
}

// displayRow is a contributor row of the reader tests and the login every
// reader must show for it.
type displayRow struct {
	name            string
	cntrb           string
	gh, gl          *string
	ghUserID, glID  any
	deleted         int
	want            string
	id              string
	hiddenAsMachine bool // "Hide bots" hides it by its display login
}

// displayRows are a repository's contributors, one per shape of the three
// login columns that matters to a reader, on both forges.
func displayRows(tag string) []*displayRow {
	return []*displayRow{
		// A numbered GitLab user whose login another row holds: an empty
		// cntrb_login, the default empty gh_login, the username in gl_username.
		{name: "gitlab numbered, empty cntrb_login", gh: displayStr(""), gl: displayStr(tag + "-gl"), glID: int64(7_301), want: tag + "-gl"},
		{name: "gitlab, gh_login NULL", gh: nil, gl: displayStr(tag + "-gl-null"), glID: int64(7_302), want: tag + "-gl-null"},
		// The same shape on GitHub: the login in gh_login.
		{name: "github numbered, empty cntrb_login", gh: displayStr(tag + "-gh"), gl: displayStr(""), ghUserID: int64(7_303), want: tag + "-gh"},
		{name: "both forges, empty cntrb_login", gh: displayStr(tag + "-gh-both"), gl: displayStr(tag + "-gl-both"), ghUserID: int64(7_304), glID: int64(7_305), want: tag + "-gh-both"},
		// A renamed GitHub user: cntrb_login keeps the first-seen login (R2).
		{name: "renamed", cntrb: tag + "-first", gh: displayStr(tag + "-renamed"), gl: displayStr(""), ghUserID: int64(7_306), want: tag + "-first"},
		{name: "login only", cntrb: tag + "-only", gh: displayStr(""), gl: displayStr(""), want: tag + "-only"},
		// An email-only contributor: no login on any column.
		{name: "no login, empty strings", gh: displayStr(""), gl: displayStr(""), want: ""},
		{name: "no login, NULLs", gh: nil, gl: nil, want: ""},
		// A machine account known only by its GitLab username.
		{name: "gitlab machine account", gh: displayStr(""), gl: displayStr(tag + "-ci[bot]"), glID: int64(7_307), want: tag + "-ci[bot]", hiddenAsMachine: true},
		// A merge loser: no reader of live contributors lists it.
		{name: "soft-deleted", gh: displayStr(""), gl: displayStr(tag + "-gone"), glID: int64(7_308), deleted: 1, want: tag + "-gone"},
	}
}

// seedDisplayRows writes the rows, and for each one issue it reported and
// one commit it wrote in a new repository, inside the last day. It returns
// the repository.
func seedDisplayRows(t *testing.T, store *PostgresStore, rows []*displayRow) int64 {
	t.Helper()
	ctx := context.Background()
	for _, r := range rows {
		if err := store.pool.QueryRow(ctx, `
			INSERT INTO aveloxis_data.contributors
				(cntrb_login, gh_login, gl_username, gh_user_id, gl_id, cntrb_deleted, cntrb_full_name)
			VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING cntrb_id::text`,
			r.cntrb, r.gh, r.gl, r.ghUserID, r.glID, r.deleted, r.name).Scan(&r.id); err != nil {
			t.Fatalf("seed contributor %q: %v", r.name, err)
		}
		id := r.id
		t.Cleanup(func() {
			cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
		})
	}
	repoID, _, _ := pathsRepo(t, store, "displaylogin", "aveloxis_data.issues", "aveloxis_data.commits")
	when := time.Now().Add(-time.Hour)
	for i, r := range rows {
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.issues (repo_id, platform_issue_id, issue_number, reporter_id, created_at)
			VALUES ($1, $2, $3, $4::uuid, $5)`, repoID, repoID*1000+int64(i), i+1, r.id, when)
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.commits
				(repo_id, cmt_commit_hash, cmt_filename, cmt_author_name, cmt_author_email, cmt_author_date, cmt_author_timestamp, cmt_ght_author_id)
			VALUES ($1, $2, 'a.go', 'n', 'n@example.org', $3, $4, $5::uuid)`,
			repoID, fmt.Sprintf("d15b1a%034d", i), when.UTC().Format("2006-01-02"), when, r.id)
	}
	return repoID
}

// Every reader that returns a contributor's login returns the display
// login: the contributor list, the top contributors (with and without the
// machine accounts) and the contributor activity view. A numbered user
// stored with an empty cntrb_login (another row holds its login) is shown
// under its gh_login or gl_username, on both forges.
func TestReadersShowTheDisplayLoginOfEveryContributorRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	rows := displayRows(pathsTag("show"))
	repoID := seedDisplayRows(t, store, rows)
	live, shown := 0, 0
	for _, r := range rows {
		if r.deleted == 0 {
			live++
			if !r.hiddenAsMachine {
				shown++
			}
		}
	}

	listed, err := store.GetRepoContributors(ctx, repoID, time.Time{}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	list := map[string]string{}
	for _, c := range listed {
		list[c.CntrbID] = c.Login
	}
	if len(list) != live {
		t.Errorf("GetRepoContributors listed %d contributors, want the %d live ones", len(list), live)
	}

	top := func(excludeBots bool) map[string]string {
		t.Helper()
		got, err := store.TopContributors(ctx, repoID, time.Time{}, time.Time{}, 100, excludeBots)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, c := range got {
			out[c.CntrbID] = c.Login
		}
		return out
	}
	all, people := top(false), top(true)
	if len(all) != live {
		t.Errorf("TopContributors listed %d contributors, want the %d live ones", len(all), live)
	}
	if len(people) != shown {
		t.Errorf("TopContributors without machine accounts listed %d contributors, want %d", len(people), shown)
	}

	for _, r := range rows {
		act, err := store.ContributorActivity(ctx, r.id, 1)
		if r.deleted != 0 {
			if err == nil {
				t.Errorf("%s: ContributorActivity answered for a soft-deleted row", r.name)
			}
			for what, m := range map[string]map[string]string{"GetRepoContributors": list, "TopContributors": all} {
				if _, ok := m[r.id]; ok {
					t.Errorf("%s: %s lists a soft-deleted row", r.name, what)
				}
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: ContributorActivity: %v", r.name, err)
		} else if act.Login != r.want {
			t.Errorf("%s: ContributorActivity shows login %q, want %q", r.name, act.Login, r.want)
		}
		for what, m := range map[string]map[string]string{"GetRepoContributors": list, "TopContributors": all} {
			if got, ok := m[r.id]; !ok {
				t.Errorf("%s: %s does not list the row", r.name, what)
			} else if got != r.want {
				t.Errorf("%s: %s shows login %q, want %q", r.name, what, got, r.want)
			}
		}
		// "Hide bots" judges the login the list SHOWS: a machine account
		// known only by its gl_username is hidden like any other.
		got, ok := people[r.id]
		switch {
		case r.hiddenAsMachine && ok:
			t.Errorf("%s: shown as %q with machine accounts hidden: the filter must test the display login", r.name, got)
		case !r.hiddenAsMachine && !ok:
			t.Errorf("%s: hidden with the machine accounts, and it is not one", r.name)
		case !r.hiddenAsMachine && got != r.want:
			t.Errorf("%s: TopContributors (machine accounts hidden) shows login %q, want %q", r.name, got, r.want)
		}
	}
}

// matviewLoginRelations are the 8Knot relations that carry a contributor's
// login as a label, with the output columns each has had since 0.25.6. The
// column list (names, types, order) is the contract with 8Knot and with
// operators' own queries (docs/architecture/materialized-views.md, "Column
// stability across releases"): a change to how login is COMPUTED must leave
// it exactly as it is.
//
// REGRESSION-PIN: the lists are the definitions' output as it was before the
// display login replaced cntrb_login in them.
var matviewLoginRelations = []struct {
	name    string
	columns []string
	// recent: the view keeps a contributor's most recent actions on a
	// repository whatever their kind, has no action column, and leaves
	// soft-deleted contributors and actions with no contributor row out.
	recent bool
}{
	{"explorer_contributor_actions", []string{
		"cntrb_id uuid", "created_at timestamp with time zone", "repo_id bigint", "action text",
		"repo_name text", "login text", "rank bigint"}, false},
	{"augur_new_contributors", []string{
		"cntrb_id uuid", "created_at timestamp with time zone", "repo_id bigint", "action text",
		"repo_name text", "login text", "rank bigint"}, false},
	{"explorer_contributor_recent_actions", []string{
		"cntrb_id uuid", "created_at timestamp with time zone", "repo_id bigint", "action text",
		"repo_name text", "login text", "rank bigint"}, false},
	{"explorer_new_contributors", []string{
		"cntrb_id uuid", "created_at timestamp with time zone", "month double precision", "year double precision",
		"repo_id bigint", "repo_name text", "full_name text", "login text", "rank bigint"}, true},
}

// The 8Knot views that label an action with its contributor's login show
// the display login, for the commit arm and for an API arm, keep NULL for
// an action with no contributor row, and keep their output columns.
func TestMatviewsLabelActionsWithTheDisplayLogin(t *testing.T) {
	base := os.Getenv("AVELOXIS_TEST_DB")
	if base == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := NewPostgresStore(ctx, emptyTestDatabase(t, ctx, base), logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := RunMigrations(ctx, store, logger); err != nil {
		t.Fatal(err)
	}
	rows := displayRows(pathsTag("mv"))
	repoID := seedDisplayRows(t, store, rows)
	// A commit whose author was never resolved: no contributor row.
	when := time.Now().Add(-time.Hour)
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.commits
			(repo_id, cmt_commit_hash, cmt_filename, cmt_author_name, cmt_author_email, cmt_author_date, cmt_author_timestamp)
		VALUES ($1, 'd15b1a00000000000000000000000000000000ff', 'a.go', 'n', 'n@example.org', $2, $3)`,
		repoID, when.UTC().Format("2006-01-02"), when)
	if err := CreateMaterializedViews(ctx, store, logger); err != nil {
		t.Fatalf("building the views from matviews.sql: %v", err)
	}

	for _, rel := range matviewLoginRelations {
		qualified := "aveloxis_data." + rel.name
		var columns []string
		cr, err := store.pool.Query(ctx, `
			SELECT attname || ' ' || format_type(atttypid, atttypmod)
			  FROM pg_attribute
			 WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped
			 ORDER BY attnum`, qualified)
		if err != nil {
			t.Fatal(err)
		}
		for cr.Next() {
			var c string
			if err := cr.Scan(&c); err != nil {
				t.Fatal(err)
			}
			columns = append(columns, c)
		}
		cr.Close()
		if err := cr.Err(); err != nil {
			t.Fatal(err)
		}
		if strings.Join(columns, ", ") != strings.Join(rel.columns, ", ") {
			t.Errorf("%s columns changed:\n got  %s\n want %s\nthe output column list (names, types, order) is the contract with 8Knot", rel.name, strings.Join(columns, ", "), strings.Join(rel.columns, ", "))
		}

		for _, r := range rows {
			// One row for the commit and one for the issue, told apart by
			// the action column where the view has one.
			arms := []string{"commit", "issue_opened"}
			filter, perArm := ` AND action = $3`, 1
			if rel.recent {
				arms, filter, perArm = []string{"commit or issue_opened"}, ` AND $3 <> ''`, 2
			}
			for _, action := range arms {
				var n int
				var lo, hi *string
				if err := store.pool.QueryRow(ctx, `
					SELECT count(*), min(login), max(login) FROM `+qualified+`
					 WHERE cntrb_id = $1::uuid AND repo_id = $2`+filter, r.id, repoID, action).Scan(&n, &lo, &hi); err != nil {
					t.Fatal(err)
				}
				if rel.recent && r.deleted != 0 {
					if n != 0 {
						t.Errorf("%s: %d row(s) of the soft-deleted contributor %q, want none", rel.name, n, r.name)
					}
					continue
				}
				if n != perArm {
					t.Errorf("%s: %d %s row(s) for %q, want %d", rel.name, n, action, r.name, perArm)
					continue
				}
				if lo == nil || *lo != r.want || *hi != r.want {
					got := "NULL"
					if lo != nil {
						got = fmt.Sprintf("%q", *lo)
					}
					t.Errorf("%s: the %s of %q is labelled %s, want %q (the display login)", rel.name, action, r.name, got, r.want)
				}
			}
		}

		if rel.recent {
			continue // it lists only actions that have a contributor row
		}
		var unresolved, labelled int
		if err := store.pool.QueryRow(ctx, `
			SELECT count(*), count(login) FROM `+qualified+`
			 WHERE cntrb_id IS NULL AND repo_id = $1 AND action = 'commit'`, repoID).Scan(&unresolved, &labelled); err != nil {
			t.Fatal(err)
		}
		if unresolved != 1 || labelled != 0 {
			t.Errorf("%s: %d commit row(s) with no contributor, %d of them with a non-NULL login; want 1 and 0: an action nobody was joined to keeps its NULL login", rel.name, unresolved, labelled)
		}
	}
}
