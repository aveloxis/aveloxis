// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The three listings that are built from an allowlist of sort keys (the
// monitor's queue page, the repository listing of a group or a collection,
// the package leaderboard), each tested for EVERY key of its own allowlist
// and every variant of its statement (operator decision 2026-11-21, after
// review round 9: a queue sort key pointed at the wrong column passed the
// whole suite, and the list of statement texts never sent answered it with
// "delete its line". The list is gone; these tests stand where it stood).
//
// The rows are seeded so that every key gives a DIFFERENT order: a key
// that reads another key's column returns that key's order and fails.
// Each test iterates the real allowlist, so a key added to it is tested
// without an edit here, and fails until this file says what it orders by.
//
// What is NOT pinned (review round 10, mutant P06): the repository
// listing's last key, the repository id. Rows equal on the key asked for
// come by id with or without it here, because the member set is an IN
// sub-select the planner makes unique by id before the join; storing the
// rows out of id order does not change that. The queue page's id key is
// pinned (its rows are stored out of id order and come by id).

import (
	"context"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/pkgid"
	"github.com/aveloxis/aveloxis/internal/testdb"
)

// listingRows are six repositories with a queue row and two repo_info
// rows each. Rows 0-3 hold, for every attribute, a different arrangement
// of the ranks 1-4; rows 4 and 5 are row 0 again in every attribute (a tie
// on every key), one with a smaller repository id than row 0 and one with
// a larger, and their queue rows are stored out of id order. The three
// that tie have repository NAMES in the reverse of their id order (the
// other rows share one name), so the name, the second column of the order
// by owner, is seen: without it those three come by id.
type listingRows struct {
	tag  string
	ids  []int64          // by row
	rank map[string][]int // attribute -> rank by row
	// outside is a repository of another owner, in the queue, in no group
	// of this fixture.
	outside int64
}

// listingAttrs are the seeded attributes, in the order their arrangements
// are dealt.
var listingAttrs = []string{"owner", "status", "priority", "due", "last_run", "issues", "prs", "commits", "meta_issues", "meta_prs", "meta_commits", "activity"}

// listingRepoNames are the repositories' names by row. Rows 4, 0 and 5
// (ascending id) have one owner; their names descend.
var listingRepoNames = []string{"rb", "r", "r", "r", "rc", "ra"}

// listingNullAt is the rank at which a nullable attribute is NULL.
const listingNullAt = 4

var listingNullable = map[string]bool{"last_run": true, "activity": true}

func permutationsOf4() [][]int {
	var out [][]int
	var walk func(have []int)
	walk = func(have []int) {
		if len(have) == 4 {
			out = append(out, slices.Clone(have))
			return
		}
		for v := 1; v <= 4; v++ {
			if !slices.Contains(have, v) {
				walk(append(have, v))
			}
		}
	}
	walk(nil)
	return out
}

func seedListingRows(t *testing.T, store *PostgresStore) *listingRows {
	t.Helper()
	ctx := context.Background()
	f := &listingRows{tag: strings.ReplaceAll(pathsTag("listing"), "-", "x"), rank: map[string][]int{}}
	// Each attribute takes the first arrangement whose ascending order no
	// attribute before it has ascending, and likewise descending (with that
	// attribute's NULLs and classes): so every key of every listing orders
	// these rows differently from every other key in the same direction,
	// and differently in its two directions. Not the
	// arrangement 1,2,3,4, which is the order of the ids. The ids stand in
	// their final order here; the real ones are stored below.
	f.ids = []int64{2, 3, 4, 5, 1, 6}
	taken := map[string]bool{}
	for _, attr := range listingAttrs {
		for _, p := range permutationsOf4()[1:] {
			f.rank[attr] = []int{p[0], p[1], p[2], p[3], p[0], p[0]}
			up, down := "asc"+fmt.Sprint(f.order(attr, false)), "desc"+fmt.Sprint(f.order(attr, true))
			if !taken[up] && !taken[down] && up[3:] != down[4:] {
				taken[up], taken[down] = true, true
				break
			}
			delete(f.rank, attr)
		}
		if f.rank[attr] == nil {
			t.Fatalf("no arrangement is left for %s", attr)
		}
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var all []int64
	t.Cleanup(func() {
		c := context.Background()
		for _, table := range []string{"aveloxis_data.repo_info", "aveloxis_ops.user_repo_stars", "aveloxis_ops.user_repos", "aveloxis_ops.collection_queue", "aveloxis_data.repos"} {
			cleanupExecRetry(c, store, `DELETE FROM `+table+` WHERE repo_id = ANY($1)`, all)
		}
	})
	repo := func(owner, git, name string) int64 {
		var id int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id) VALUES ($1, $2, $3, 1) RETURNING repo_id`,
			"https://github.com/"+git+"/"+name, owner, name).Scan(&id); err != nil {
			t.Fatalf("seed repository: %v", err)
		}
		all = append(all, id)
		return id
	}
	owner := func(row int) string { return fmt.Sprintf("%sowner%d", f.tag, f.rank["owner"][row]) }
	// Ids ascend in this order: a twin, rows 0-3, the other twin.
	f.ids = make([]int64, 6)
	for _, row := range []int{4, 0, 1, 2, 3, 5} {
		f.ids[row] = repo(owner(row), fmt.Sprintf("%sgit%d", f.tag, row), listingRepoNames[row])
	}
	f.outside = repo("zzoutside"+f.tag[len(f.tag)-6:]+"other", "zzoutside"+f.tag, "r")
	status := []string{"", "collecting", "queued", "failed", "failed"}
	for _, row := range []int{3, 5, 2, 0, 1, 4} {
		r := func(attr string) int { return f.rank[attr][row] }
		var lastRun any
		if r("last_run") != listingNullAt {
			lastRun = base.Add(time.Duration(r("last_run")) * 24 * time.Hour)
		}
		var activity any
		if r("activity") != listingNullAt {
			activity = base.Add(time.Duration(r("activity")) * 7 * 24 * time.Hour)
		}
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, priority, status, due_at, last_collected, last_issues, last_prs, last_commits)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			f.ids[row], r("priority")*10, status[r("status")], base.Add(time.Duration(r("due"))*time.Hour), lastRun, r("issues")*3, r("prs")*5, r("commits")*7)
		// The latest repo_info row is the one read; an older one holds the
		// arrangement reversed.
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_info (repo_id, issues_count, pr_count, commit_count, last_updated, data_collection_date) VALUES
			($1, $2, $3, $4, $5, NOW() - INTERVAL '1 day'), ($1, $6, $7, $8, $9, NOW() - INTERVAL '9 days')`,
			f.ids[row], r("meta_issues")*11, r("meta_prs")*13, r("meta_commits")*17, activity,
			(5-r("meta_issues"))*11, (5-r("meta_prs"))*13, (5-r("meta_commits"))*17, base.Add(time.Duration(5-r("activity"))*7*24*time.Hour))
	}
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, priority, status, due_at) VALUES ($1, 1, 'queued', $2)`, f.outside, base)
	return f
}

// order is the fixture's ids as a statement that orders by attr must return
// them: by the attribute's rank (status by its three classes), descending
// when asked, a NULL last in either direction, and equal rows by id. The
// owner is followed by the repository's name, in the same direction.
func (f *listingRows) order(attr string, desc bool) []int64 {
	ranks, ok := f.rank[attr]
	if !ok {
		panic("no seeded attribute " + attr)
	}
	value := func(row int) (int, bool) {
		v := ranks[row]
		if attr == "status" && v > 3 {
			v = 3
		}
		return v, listingNullable[attr] && ranks[row] == listingNullAt
	}
	rows := []int{0, 1, 2, 3, 4, 5}
	sort.SliceStable(rows, func(i, k int) bool {
		a, aNull := value(rows[i])
		b, bNull := value(rows[k])
		switch {
		case aNull != bNull:
			return bNull
		case !aNull && a != b:
			return (a < b) != desc
		}
		if x, y := listingRepoNames[rows[i]], listingRepoNames[rows[k]]; attr == "owner" && x != y {
			return (x < y) != desc
		}
		return f.ids[rows[i]] < f.ids[rows[k]]
	})
	out := make([]int64, len(rows))
	for i, row := range rows {
		out[i] = f.ids[row]
	}
	return out
}

// mine keeps, in order, the ids that are the fixture's.
func (f *listingRows) mine(ids []int64) []int64 {
	var out []int64
	for _, id := range ids {
		if slices.Contains(f.ids, id) {
			out = append(out, id)
		}
	}
	return out
}

// distinctOrders fails the test unless every key's order differs from every
// other key's in the same direction (the keys are "name asc", "name
// desc"): the premise of "a key that reads another key's column fails".
func distinctOrders(t *testing.T, orders map[string][]int64) {
	t.Helper()
	seen := map[string]string{}
	for _, key := range slices.Sorted(maps.Keys(orders)) {
		text := key[strings.LastIndex(key, " "):] + fmt.Sprint(orders[key])
		if other, dup := seen[text]; dup {
			t.Fatalf("the fixture gives %s and %s the same order %s: a key reading the other's column would pass", other, key, text)
		}
		seen[text] = key
	}
}

// queueSortReads says which seeded attribute each key of queueSorts orders
// by. A key of queueSorts that is not here fails the test.
var queueSortReads = map[string]string{
	"repo": "owner", "status": "status", "priority": "priority", "due": "due", "last_run": "last_run",
	"issues": "issues", "prs": "prs", "commits": "commits",
	"meta_issues": "meta_issues", "meta_prs": "meta_prs", "meta_commits": "meta_commits",
}

func TestTheQueuePageIsOrderedByEveryKeyOfItsAllowlist(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := seedListingRows(t, store)
	if len(queueSortReads) != len(queueSorts) {
		t.Errorf("queueSorts has %d keys and this test knows %d", len(queueSorts), len(queueSortReads))
	}
	orders := map[string][]int64{}
	for key := range queueSorts {
		attr, known := queueSortReads[key]
		if !known {
			t.Fatalf("queueSorts has the key %q and this test does not say what it orders by", key)
		}
		orders[key+" asc"], orders[key+" desc"] = f.order(attr, false), f.order(attr, true)
	}
	distinctOrders(t, orders)

	page := func(limit, offset int, search, key, dir string) ([]int64, int) {
		t.Helper()
		jobs, total, err := store.ListQueuePage(ctx, limit, offset, search, key, dir)
		if err != nil {
			t.Fatalf("ListQueuePage(search %q, sort %q %s): %v", search, key, dir, err)
		}
		ids := make([]int64, len(jobs))
		for i, j := range jobs {
			ids[i] = j.RepoID
		}
		return ids, total
	}
	for _, search := range []string{"", strings.ToUpper(f.tag) + "OWNER"} {
		for key := range queueSorts {
			for _, dir := range []string{"asc", "desc"} {
				ids, total := page(100000, 0, search, key, dir)
				if want := orders[key+" "+dir]; !reflect.DeepEqual(f.mine(ids), want) {
					t.Errorf("search %q, sort %s %s: this test's rows came as %v, want %v", search, key, dir, f.mine(ids), want)
				}
				// The search keeps this fixture's six and leaves out the
				// repository of another owner; without it that one is listed.
				if outside := slices.Contains(ids, f.outside); (search != "") == outside || (search != "" && (len(ids) != 6 || total != 6)) || total < len(ids) {
					t.Errorf("search %q, sort %s %s: %d rows of a total %d, the other owner's repository listed: %v", search, key, dir, len(ids), total, outside)
				}
			}
		}
		// The default order, which a key outside the allowlist also gets,
		// whatever direction is asked: collecting first, then queued, then
		// the rest; by priority, then by the time due, then by id.
		byDefault := []int{0, 1, 2, 3, 4, 5}
		sort.SliceStable(byDefault, func(i, k int) bool {
			a, b := byDefault[i], byDefault[k]
			for _, attr := range []string{"status", "priority", "due"} {
				x, y := f.rank[attr][a], f.rank[attr][b]
				if attr == "status" {
					x, y = min(x, 3), min(y, 3)
				}
				if x != y {
					return x < y
				}
			}
			return f.ids[a] < f.ids[b]
		})
		want := make([]int64, 6)
		for i, row := range byDefault {
			want[i] = f.ids[row]
		}
		for _, key := range []string{"", "no such key", "repo; DROP TABLE x"} {
			for _, dir := range []string{"asc", "desc"} {
				if ids, _ := page(100000, 0, search, key, dir); !reflect.DeepEqual(f.mine(ids), want) {
					t.Errorf("search %q, sort %q %s (the default order): this test's rows came as %v, want %v", search, key, dir, f.mine(ids), want)
				}
			}
		}
	}
	// A page of the sorted list: two rows after the first three.
	search := f.tag + "owner"
	if ids, total := page(2, 3, search, "priority", "desc"); !reflect.DeepEqual(ids, orders["priority desc"][3:5]) || total != 6 {
		t.Errorf("two rows after three, by priority descending: %v of %d; want %v of 6", ids, total, orders["priority desc"][3:5])
	}
	// The default order's third key, the time due: two rows of one status
	// and one priority, the one with the larger id due first.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.collection_queue SET status = 'queued', priority = 55,
		due_at = CASE WHEN repo_id = $1 THEN TIMESTAMPTZ '2026-02-02' ELSE TIMESTAMPTZ '2026-02-01' END WHERE repo_id IN ($1, $2)`, f.ids[1], f.ids[2])
	if ids, _ := page(100000, 0, search, "", ""); slices.Index(ids, f.ids[2]) != slices.Index(ids, f.ids[1])-1 {
		t.Errorf("the default order with two rows of one status and priority: %v; want %d (due first) just before %d", ids, f.ids[2], f.ids[1])
	}
	// The search reads "owner/name": a term that spans the slash finds the
	// one repository of that owner and that name, and not its two
	// neighbours of the same owner.
	spanning := fmt.Sprintf("%sowner%d/%s", f.tag, f.rank["owner"][0], listingRepoNames[0])
	if ids, total := page(100, 0, spanning, "", ""); !reflect.DeepEqual(ids, []int64{f.ids[0]}) || total != 1 {
		t.Errorf("a search for %q: %v of %d; want the one repository %d", spanning, ids, total, f.ids[0])
	}
	// The search is for the text as typed: its wildcard characters stand
	// for themselves.
	if ids, total := page(100, 0, "%", "", ""); len(ids) != 0 || total != 0 {
		t.Errorf("a search for %%: %d rows of %d; want none (no repository has a percent sign in its name)", len(ids), total)
	}
}

// collectionRepoSortReads is queueSortReads for collectionRepoSorts.
var collectionRepoSortReads = map[string]string{
	"name": "owner", "issues": "issues", "prs": "prs", "commits": "commits", "collected": "last_run", "activity": "activity",
}

func TestTheRepositoryListingIsOrderedByEveryKeyOfItsAllowlist(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := seedListingRows(t, store)
	reader := tokenTestUser(t, store, ctx, f.tag+"-reader")
	group, err := store.CreateUserGroup(ctx, reader, f.tag+"-group")
	if err != nil {
		t.Fatal(err)
	}
	// A second group of the same collection that holds two of the same
	// repositories again (a collection lists a repository once), and a
	// group of ANOTHER collection that holds the outside repository.
	second, err := store.CreateUserGroup(ctx, reader, f.tag+"-second")
	if err != nil {
		t.Fatal(err)
	}
	elsewhere, err := store.CreateUserGroup(ctx, reader, f.tag+"-elsewhere")
	if err != nil {
		t.Fatal(err)
	}
	collection, err := store.CreateCollection(ctx, f.tag+"-collection", "", 1, reader)
	if err != nil {
		t.Fatal(err)
	}
	other, err := store.CreateCollection(ctx, f.tag+"-other-collection", "", 2, reader)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.collection_groups WHERE collection_id = ANY($1)`, []int64{collection, other})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.collections WHERE collection_id = ANY($1)`, []int64{collection, other})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_repos WHERE group_id = ANY($1)`, []int64{group, second, elsewhere})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_groups WHERE group_id = ANY($1)`, []int64{group, second, elsewhere})
	})
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repos (group_id, repo_id) SELECT $1, unnest($2::bigint[])`, group, f.ids)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repos (group_id, repo_id) SELECT $1, unnest($2::bigint[])`, second, f.ids[1:3])
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repos (group_id, repo_id) VALUES ($1, $2)`, elsewhere, f.outside)
	// (Stored directly: AddGroupToCollection takes an administrator's groups,
	// which is not what is tested here.)
	for g, c := range map[int64]int64{group: collection, second: collection, elsewhere: other} {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_groups (collection_id, group_id) VALUES ($1, $2)`, c, g)
	}
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repo_stars (user_id, repo_id) VALUES ($1, $2)`, reader, f.ids[2])
	// Another user's star, on another repository, is not the reader's.
	someoneElse := tokenTestUser(t, store, ctx, f.tag+"-someone-else")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repo_stars (user_id, repo_id) VALUES ($1, $2)`, someoneElse, f.ids[3])

	if len(collectionRepoSortReads) != len(collectionRepoSorts) {
		t.Errorf("collectionRepoSorts has %d keys and this test knows %d", len(collectionRepoSorts), len(collectionRepoSortReads))
	}
	orders := map[string][]int64{}
	for key := range collectionRepoSorts {
		attr, known := collectionRepoSortReads[key]
		if !known {
			t.Fatalf("collectionRepoSorts has the key %q and this test does not say what it orders by", key)
		}
		orders[key+" asc"], orders[key+" desc"] = f.order(attr, false), f.order(attr, true)
	}
	distinctOrders(t, orders)

	listings := map[string]func(page, size int, key, dir string) ([]PortalGroupRepo, int, error){
		"the group": func(page, size int, key, dir string) ([]PortalGroupRepo, int, error) {
			return store.GetPortalGroupRepos(ctx, reader, group, page, size, key, dir)
		},
		"the collection": func(page, size int, key, dir string) ([]PortalGroupRepo, int, error) {
			return store.GetCollectionRepos(ctx, collection, reader, page, size, key, dir)
		},
	}
	for name, list := range listings {
		ids := func(page, size int, key, dir string) []int64 {
			t.Helper()
			rows, total, err := list(page, size, key, dir)
			if err != nil {
				t.Fatalf("%s, sort %q %s: %v", name, key, dir, err)
			}
			if total != 6 {
				t.Errorf("%s, sort %q %s: a total of %d, want the 6 repositories (each once, the outside one not among them)", name, key, dir, total)
			}
			out := make([]int64, len(rows))
			for i, r := range rows {
				out[i] = r.RepoID
				if r.Starred != (r.RepoID == f.ids[2]) {
					t.Errorf("%s: repository %d starred %v; the reader starred %d alone", name, r.RepoID, r.Starred, f.ids[2])
				}
			}
			return out
		}
		for key := range collectionRepoSorts {
			for _, dir := range []string{"asc", "desc"} {
				if got, want := ids(1, 50, key, dir), orders[key+" "+dir]; !reflect.DeepEqual(got, want) {
					t.Errorf("%s, sort %s %s: %v, want %v", name, key, dir, got, want)
				}
			}
		}
		// A key outside the allowlist is the name's order, and any direction
		// but "desc" is ascending.
		if got := ids(1, 50, "no such key", "sideways"); !reflect.DeepEqual(got, orders["name asc"]) {
			t.Errorf("%s, a sort outside the allowlist: %v, want the name's ascending order %v", name, got, orders["name asc"])
		}
		if got := ids(2, 2, "commits", "desc"); !reflect.DeepEqual(got, orders["commits desc"][2:4]) {
			t.Errorf("%s, the second page of two by commits descending: %v, want %v", name, got, orders["commits desc"][2:4])
		}
	}
	// What a row carries: the queue's last counts, and the LATEST repo_info
	// row's activity.
	rows, _, err := store.GetPortalGroupRepos(ctx, reader, group, 1, 50, "name", "asc")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		row := slices.Index(f.ids, r.RepoID)
		wantActivity := f.rank["activity"][row] != listingNullAt
		if r.Issues != int64(f.rank["issues"][row]*3) || r.PRs != int64(f.rank["prs"][row]*5) || r.Commits != int64(f.rank["commits"][row]*7) || (r.LastActivity != nil) != wantActivity {
			t.Errorf("row %d is listed as %+v; want issues %d, prs %d, commits %d, an activity time %v", row, r, f.rank["issues"][row]*3, f.rank["prs"][row]*5, f.rank["commits"][row]*7, wantActivity)
		}
	}
	// A member that has no queue row (and no repo_info row) is listed all
	// the same, with counts of 0 and no times.
	var bare int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id) VALUES ($1, $2, 'bare', 1) RETURNING repo_id`,
		"https://github.com/"+f.tag+"bare/bare", f.tag+"bare").Scan(&bare); err != nil {
		t.Fatalf("seed a repository with no queue row: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_repos WHERE repo_id = $1`, bare)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, bare)
	})
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repos (group_id, repo_id) VALUES ($1, $2)`, group, bare)
	for name, list := range listings {
		rows, total, err := list(1, 50, "issues", "asc")
		if err != nil {
			t.Fatal(err)
		}
		i := slices.IndexFunc(rows, func(r PortalGroupRepo) bool { return r.RepoID == bare })
		if total != 7 || i < 0 {
			t.Errorf("%s with a member that has no queue row: %d rows of a total %d, that member listed: %v; want it listed, 7 in all", name, len(rows), total, i >= 0)
			continue
		}
		if r := rows[i]; r.Issues != 0 || r.PRs != 0 || r.Commits != 0 || r.LastActivity != nil {
			t.Errorf("%s: the member with no queue row is listed as %+v; want counts of 0 and no activity time", name, r)
		}
	}
}

// exposureLess is the documented order of each key of PackageExposureSorts,
// over the rows the listing returned. A key that is not here fails the test.
var exposureLess = map[string]func(a, b *PackageExposure) int{
	"repos": func(a, b *PackageExposure) int { return exposureThen(b.CohortRepos-a.CohortRepos, 0, a, b) },
	"unresolved": func(a, b *PackageExposure) int {
		// A package with no finding in the population sorts after one
		// whose findings are all closed.
		none := func(e *PackageExposure) int {
			if e.Findings == 0 {
				return 1
			}
			return 0
		}
		return exposureThen(b.ReposUnresolved-a.ReposUnresolved, none(a)-none(b), a, b)
	},
	"cvss": func(a, b *PackageExposure) int {
		return exposureThen(exposureNullsLast(pf(a.MaxCVSS), pf(b.MaxCVSS), a.MaxCVSS == nil || *a.MaxCVSS == 0, b.MaxCVSS == nil || *b.MaxCVSS == 0), b.CohortRepos-a.CohortRepos, a, b)
	},
	"transitive": func(a, b *PackageExposure) int {
		return exposureThen(exposureNullsLast(pf(a.PctTransitive), pf(b.PctTransitive), a.PctTransitive == nil, b.PctTransitive == nil), b.CohortRepos-a.CohortRepos, a, b)
	},
	"versions": func(a, b *PackageExposure) int {
		return exposureThen(b.DistinctVersionsInUse-a.DistinctVersionsInUse, b.CohortRepos-a.CohortRepos, a, b)
	},
	"days": func(a, b *PackageExposure) int {
		var x, y float64
		if a.MedianDaysOpen != nil {
			x = *a.MedianDaysOpen
		}
		if b.MedianDaysOpen != nil {
			y = *b.MedianDaysOpen
		}
		return exposureThen(exposureNullsLast(x, y, a.MedianDaysOpen == nil, b.MedianDaysOpen == nil), b.CohortRepos-a.CohortRepos, a, b)
	},
	// 0.29.249: the top group first, each of its four parts by its own
	// repository count; every other package by repositories.
	"exploited": func(a, b *PackageExposure) int {
		group := func(e *PackageExposure) (int, int) {
			switch {
			case e.MaliciousRepos > 0:
				return 1, e.MaliciousRepos
			case e.MaliciousReposUndetermined > 0:
				return 2, e.MaliciousReposUndetermined
			case e.ExploitedRepos > 0:
				return 3, e.ExploitedRepos
			case e.ExploitedReposUndetermined > 0:
				return 4, e.ExploitedReposUndetermined
			}
			return 5, e.CohortRepos
		}
		ga, na := group(a)
		gb, nb := group(b)
		return exposureThen(ga-gb, nb-na, a, b)
	},
	"declaring": func(a, b *PackageExposure) int {
		var x, y float64
		if a.Declaring != nil {
			x = float64(*a.Declaring)
		}
		if b.Declaring != nil {
			y = float64(*b.Declaring)
		}
		return exposureThen(exposureNullsLast(x, y, a.Declaring == nil, b.Declaring == nil), b.CohortRepos-a.CohortRepos, a, b)
	},
	"probability": func(a, b *PackageExposure) int {
		var x, y float64
		if a.TopProbability != nil {
			x = *a.TopProbability
		}
		if b.TopProbability != nil {
			y = *b.TopProbability
		}
		return exposureThen(exposureNullsLast(x, y, a.TopProbability == nil, b.TopProbability == nil), b.CohortRepos-a.CohortRepos, a, b)
	},
	"name": func(a, b *PackageExposure) int {
		if c := strings.Compare(a.PackageName, b.PackageName); c != 0 {
			return c
		}
		return strings.Compare(a.Ecosystem, b.Ecosystem)
	},
}

// pf and ps read a figure that is nil for a package with no finding in the
// population (0.29.252). The characterisation tests compare through them,
// so they still hold the value a package with findings always had; a nil
// reads as NaN or "(nil)" and fails any comparison with a value.
func pf(p *float64) float64 {
	if p == nil {
		return math.NaN()
	}
	return *p
}

func ps(p *string) string {
	if p == nil {
		return "(nil)"
	}
	return *p
}

// exposureNullsLast: the larger first, a NULL last.
func exposureNullsLast(a, b float64, aNull, bNull bool) int {
	switch {
	case aNull && bNull:
		return 0
	case aNull:
		return 1
	case bNull:
		return -1
	case a > b:
		return -1
	case a < b:
		return 1
	}
	return 0
}

func exposureThen(first, second int, a, b *PackageExposure) int {
	if first != 0 {
		return first
	}
	if second != 0 {
		return second
	}
	// The last two keys of every order: the name, then the ecosystem.
	if c := strings.Compare(a.PackageName, b.PackageName); c != 0 {
		return c
	}
	return strings.Compare(a.Ecosystem, b.Ecosystem)
}

func TestThePackageLeaderboardIsOrderedByEveryKeyOfItsAllowlist(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := strings.ReplaceAll(pathsTag("board"), "-", "x")
	var repos []int64
	for i := 0; i < 5; i++ {
		id, _, _ := pathsRepo(t, store, fmt.Sprintf("board-%d", i), "aveloxis_data.repo_deps_vulnerabilities")
		repos = append(repos, id)
	}
	cohort, outside := repos[:4], repos[4]
	// One finding. cvss 0 stores NULL; days is how long ago it was first
	// detected, counted back from ONE moment, so that two findings of the
	// same number of days are exactly as old as each other (a tie on the
	// median days open); version "" is a purl with no version.
	n := 0
	seededAt := time.Now()
	finding := func(repo int64, eco, pkg, kind, version string, cvss float64, days int, resolved bool) {
		n++
		purl := "pkg:" + eco + "/" + pkg
		if version != "" {
			purl += "@" + version
		}
		var score, at any
		if cvss != 0 {
			score = cvss
		}
		if resolved {
			at = time.Now()
		}
		mustExecRetry(ctx, t, store, testdb.WithSeededAdvisories(`INSERT INTO aveloxis_data.repo_deps_vulnerabilities
			(repo_id, vuln_id, package_name, package_purl, ecosystem, severity, cvss_score, dependency_kind, first_detected_at, last_seen_at, resolved_at, tool_source, data_source)
			VALUES ($1, $2, $3, $4, $5, 'HIGH', $6, $7, $10::timestamptz - make_interval(days => $8), NOW(), $9, 'aveloxis', 'test')`),
			repo, fmt.Sprintf("GHSA-%s-%d", tag, n), pkg, purl, eco, score, kind, days, at, seededAt)
	}
	a, b, c, d, e := tag+"-a", tag+"-b", tag+"-c", tag+"-d", tag+"-e"
	// a: in four repositories, two unresolved; never transitive; one
	// version. (Two, not one: a in the other ecosystem has one, and the two
	// have one package name, so with one each nothing in "unresolved"'s
	// order would say which comes first. Review round 11.)
	for _, r := range cohort[:2] {
		finding(r, "npm", a, "direct", "1.0.0", 3.0, 1, false)
	}
	for _, r := range cohort[2:] {
		finding(r, "npm", a, "direct", "1.0.0", 3.0, 1, true)
	}
	// b: in three, all unresolved, all transitive, three versions.
	for i, r := range cohort[:3] {
		finding(r, "npm", b, "transitive", fmt.Sprintf("2.%d.0", i), 5.0, 10, false)
	}
	// c: in two, both unresolved, half transitive, one version, the worst score.
	finding(cohort[0], "npm", c, "transitive", "3.0.0", 9.0, 30, false)
	finding(cohort[1], "npm", c, "direct", "3.0.0", 9.0, 30, false)
	// Three more unresolved findings of c in ONE of its repositories: c has
	// five unresolved findings in two repositories, b three in three. The
	// "unresolved" key counts repositories (b first), not findings.
	for i := 0; i < 3; i++ {
		finding(cohort[0], "npm", c, "transitive", "3.0.0", 9.0, 30, false)
	}
	// d: in one, unresolved, transitive, no version, no score, the oldest.
	finding(cohort[3], "npm", d, "transitive", "", 0, 50, false)
	// cz and dX: d again in every respect, each in another repository:
	// the three tie on every key and on the repositories of the cohort, so
	// only the last key of each order, the package's name, says they come
	// cz, d, dX (three, and named on both sides of d, so that the order
	// they happen to come in without that key is unlikely to be this one).
	// dX's name has a capital (the search folds case on both sides) and is
	// found by a term from its middle (the search is for a substring).
	cz, dX := tag+"-cz", tag+"-dX"
	finding(cohort[2], "npm", dX, "transitive", "", 0, 50, false)
	finding(cohort[1], "npm", cz, "transitive", "", 0, 50, false)
	// e: in three, all resolved (no days open), c's score in more
	// repositories than c: the score's second key, the repositories of the
	// cohort, puts e before c, where the name alone would put c first.
	finding(cohort[1], "npm", e, "direct", "", 9.0, 7, true)
	finding(cohort[2], "npm", e, "direct", "", 9.0, 7, true)
	finding(cohort[3], "npm", e, "direct", "", 9.0, 7, true)
	// a again in another ecosystem: the name's order ends on the ecosystem.
	// It is open exactly as long as b, in fewer repositories: the days'
	// second key puts b first, where the name alone would put a first.
	finding(cohort[0], "pypi", a, "direct", "0.1.0", 1.0, 10, false)
	// A repository outside the cohort has a too: the fleet counts it, the
	// cohort does not.
	finding(outside, "npm", a, "direct", "1.0.0", 3.0, 1, true)

	// 0.29.249: d's advisories mark a malicious package, c's are listed as
	// exploited, and dX's carry an exploit-probability score, so that the
	// two keys of that release each have an order of their own.
	flag := func(pkg, set string) {
		t.Helper()
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET `+set+`
			WHERE vuln_id IN (SELECT vuln_id FROM aveloxis_data.repo_deps_vulnerabilities WHERE package_name = $1 AND ecosystem = 'npm' AND repo_id = ANY($2))`, pkg, repos)
	}
	flag(d, "malicious = TRUE")
	flag(c, "exploited = TRUE, exploited_sources = '{kev}'")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisory_scores (source_id, score, percentile)
		SELECT DISTINCT vuln_id, 0.5, 0.9 FROM aveloxis_data.repo_deps_vulnerabilities WHERE package_name = $1 AND repo_id = ANY($2)
		ON CONFLICT (source_id) DO NOTHING`, tag+"-dX", repos)
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.advisory_scores WHERE source_id LIKE $1`, "GHSA-"+tag+"-%")
	})

	// 0.29.253: cz is declared by two repositories of the cohort and its
	// findings carry its key, so the declaring key has an order of its
	// own. The other findings have no key (they were inserted raw), so
	// their count is not known and they follow in the default order.
	holdUsageFills(t, store)(true)
	czKey := pkgid.Key("npm", cz)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET package_key = $1 WHERE package_name = $2 AND repo_id = ANY($3)`, czKey, cz, repos)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, package_key, manifest_path)
		SELECT r, $2, 'npm', $3, 'package.json' FROM unnest($1::bigint[]) AS r`, cohort[:2], cz, czKey)
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_deps_libyear WHERE package_key = $1`, czKey)
	})

	if len(exposureLess) != len(PackageExposureSorts) {
		t.Errorf("PackageExposureSorts has %d keys and this test knows %d", len(PackageExposureSorts), len(exposureLess))
	}
	names := func(rows []*PackageExposure) []string {
		var out []string
		for _, r := range rows {
			if strings.HasPrefix(r.PackageName, tag) {
				out = append(out, strings.TrimPrefix(r.PackageName, tag+"-")+"/"+r.Ecosystem)
			}
		}
		return out
	}
	// The orders the seeded packages must come in, by hand, for the cohort
	// with no filter: what the comparison functions above must agree with,
	// and each different from every other.
	byHand := map[string][]string{
		"repos":      {"a/npm", "b/npm", "e/npm", "c/npm", "a/pypi", "cz/npm", "d/npm", "dX/npm"},
		"unresolved": {"b/npm", "a/npm", "c/npm", "a/pypi", "cz/npm", "d/npm", "dX/npm", "e/npm"},
		"cvss":       {"e/npm", "c/npm", "b/npm", "a/npm", "a/pypi", "cz/npm", "d/npm", "dX/npm"},
		"transitive": {"b/npm", "cz/npm", "d/npm", "dX/npm", "c/npm", "a/npm", "e/npm", "a/pypi"},
		"versions":   {"b/npm", "a/npm", "c/npm", "a/pypi", "e/npm", "cz/npm", "d/npm", "dX/npm"},
		"days":       {"cz/npm", "d/npm", "dX/npm", "c/npm", "b/npm", "a/pypi", "a/npm", "e/npm"},
		"name":       {"a/npm", "a/pypi", "b/npm", "c/npm", "cz/npm", "d/npm", "dX/npm", "e/npm"},
		// The malicious package, the exploited one, then the order by
		// repositories; and the scored package, then that order.
		"exploited":   {"d/npm", "c/npm", "a/npm", "b/npm", "e/npm", "a/pypi", "cz/npm", "dX/npm"},
		"probability": {"dX/npm", "a/npm", "b/npm", "e/npm", "c/npm", "a/pypi", "cz/npm", "d/npm"},
		// The one package with a known count, then the default order.
		"declaring": {"cz/npm", "a/npm", "b/npm", "e/npm", "c/npm", "a/pypi", "d/npm", "dX/npm"},
	}
	seen := map[string]string{}
	for key, order := range byHand {
		if other, dup := seen[fmt.Sprint(order)]; dup {
			t.Fatalf("the fixture gives %s and %s the same order", other, key)
		}
		seen[fmt.Sprint(order)] = key
	}

	check := func(what string, q PackageExposureQuery, wantLive bool, want map[string]bool, aRepos int) {
		t.Helper()
		for key := range PackageExposureSorts {
			less, known := exposureLess[key]
			if !known {
				t.Fatalf("PackageExposureSorts has the key %q and this test does not say what it orders by", key)
			}
			q.Sort, q.Limit, q.Offset = key, packageExposureMaxLimit, 0
			page, err := store.ListPackageExposure(ctx, q)
			if err != nil {
				t.Fatalf("%s, sort %s: %v", what, key, err)
			}
			if page.Live != wantLive {
				t.Errorf("%s, sort %s: computed live %v, want %v", what, key, page.Live, wantLive)
			}
			var mine []*PackageExposure
			for _, r := range page.Rows {
				if strings.HasPrefix(r.PackageName, tag) {
					mine = append(mine, r)
				}
			}
			got := names(mine)
			if listed := map[string]bool{}; true {
				for _, g := range got {
					listed[g] = true
				}
				if !reflect.DeepEqual(listed, want) {
					t.Errorf("%s, sort %s: lists %v, want exactly %v", what, key, got, want)
					continue
				}
			}
			if !slices.IsSortedFunc(mine, less) {
				t.Errorf("%s, sort %s: %v is not in that key's order", what, key, got)
			}
			if q.RepoIDs != nil && q.Ecosystem == "" && q.Search == "" && !reflect.DeepEqual(got, byHand[key]) {
				t.Errorf("%s, sort %s: %v, want %v", what, key, got, byHand[key])
			}
			for _, r := range mine {
				if r.PackageName == a && r.Ecosystem == "npm" && r.CohortRepos != aRepos {
					t.Errorf("%s, sort %s: package a is in %d repositories, want %d", what, key, r.CohortRepos, aRepos)
				}
			}
			if (q.RepoIDs != nil || q.Search != "") && (len(page.Rows) != len(want) || page.Total != len(want)) {
				t.Errorf("%s, sort %s: %d rows of a total %d, want %d of %d", what, key, len(page.Rows), page.Total, len(want), len(want))
			}
		}
	}
	all := map[string]bool{"a/npm": true, "a/pypi": true, "b/npm": true, "c/npm": true, "cz/npm": true, "d/npm": true, "dX/npm": true, "e/npm": true}
	npm := map[string]bool{"a/npm": true, "b/npm": true, "c/npm": true, "cz/npm": true, "d/npm": true, "dX/npm": true, "e/npm": true}
	variants := func(source string, repoIDs []int64, live bool, aRepos int) {
		t.Helper()
		check(source, PackageExposureQuery{RepoIDs: repoIDs}, live, all, aRepos)
		check(source+", one ecosystem", PackageExposureQuery{RepoIDs: repoIDs, Ecosystem: "npm"}, live, npm, aRepos)
		check(source+", a search", PackageExposureQuery{RepoIDs: repoIDs, Search: strings.ToUpper(tag)}, live, all, aRepos)
		check(source+", a search for one package", PackageExposureQuery{RepoIDs: repoIDs, Search: tag + "-B"}, live, map[string]bool{"b/npm": true}, aRepos)
		check(source+", one ecosystem and a search", PackageExposureQuery{RepoIDs: repoIDs, Ecosystem: "pypi", Search: tag + "-A"}, live, map[string]bool{"a/pypi": true}, aRepos)
		// A term from the MIDDLE of one name, in the other case: the search
		// is for a substring, with the case folded on both sides.
		check(source+", a search inside a name", PackageExposureQuery{RepoIDs: repoIDs, Search: strings.ToUpper(tag[3:]) + "-Dx"}, live, map[string]bool{"dX/npm": true}, aRepos)
	}
	variants("the cohort", cohort, true, 4)
	// A key outside the allowlist is the order by repositories.
	if page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: cohort, Sort: "no such key", Limit: packageExposureMaxLimit}); err != nil || !reflect.DeepEqual(names(page.Rows), byHand["repos"]) {
		t.Errorf("a sort outside the allowlist: %v (%v); want the order by repositories %v", names(page.Rows), err, byHand["repos"])
	}

	// A page of the cohort's list, and a page past its end (which counts
	// the set once more).
	page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: cohort, Sort: "name", Limit: 2, Offset: 1})
	if err != nil || !reflect.DeepEqual(names(page.Rows), byHand["name"][1:3]) || page.Total != 8 {
		t.Errorf("two after the first by name: %v of %d (%v); want %v of 8", names(page.Rows), page.Total, err, byHand["name"][1:3])
	}
	// A page past the end counts the set once more, with the same filters:
	// exactly this fixture's packages for the cohort or a search for its
	// tag, and at least those for the fleet with neither.
	pastEnd := func(what string, repoIDs []int64) {
		t.Helper()
		for _, q := range []PackageExposureQuery{{}, {Ecosystem: "npm"}, {Search: tag}, {Ecosystem: "npm", Search: tag}} {
			q.RepoIDs, q.Sort, q.Limit, q.Offset = repoIDs, "repos", 2, 1_000_000
			want := 8
			if q.Ecosystem != "" {
				want = 7
			}
			exact := repoIDs != nil || q.Search != ""
			page, err := store.ListPackageExposure(ctx, q)
			if err != nil || len(page.Rows) != 0 || page.Total < want || (exact && page.Total != want) {
				t.Errorf("%s, a page past the end (ecosystem %q, search %q): %d rows of %d (%v); want none of %d (exactly: %v)", what, q.Ecosystem, q.Search, len(page.Rows), page.Total, err, want, exact)
			}
		}
	}
	pastEnd("the cohort", cohort)

	// The fleet, first with no view (computed live over every repository),
	// then from the view as a migrate builds it.
	const drop = `DROP MATERIALIZED VIEW IF EXISTS aveloxis_data.explorer_package_exposure`
	mustExecRetry(ctx, t, store, drop)
	t.Cleanup(func() { cleanupExecRetry(context.Background(), store, drop) })
	variants("the fleet with no view", nil, true, 5)
	pastEnd("the fleet with no view", nil)
	mustExecRetry(ctx, t, store, `CREATE MATERIALIZED VIEW aveloxis_data.explorer_package_exposure AS `+PackageExposureMatviewSQL())
	variants("the fleet's view", nil, false, 5)
	pastEnd("the fleet's view", nil)
}

// The listings' edges (summary/70 5.11, round 11's fixture list): a
// direction in upper or mixed case is the direction; a repository's latest
// repo_info row is chosen by its id when two share a collection date, and a
// row with no date is never the latest; and the repository listing's page
// and page-size clamps.
func TestTheListingsReadADirectionInAnyCaseATieAndTheirClamps(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := seedListingRows(t, store)
	reader := tokenTestUser(t, store, ctx, f.tag+"-edges")
	group, err := store.CreateUserGroup(ctx, reader, f.tag+"-edges")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_repos WHERE group_id = $1`, group)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_groups WHERE group_id = $1`, group)
	})
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repos (group_id, repo_id) SELECT $1, unnest($2::bigint[])`, group, f.ids)
	search := f.tag + "owner"
	queue := func(key, dir string) []int64 {
		t.Helper()
		jobs, _, err := store.ListQueuePage(ctx, 100, 0, search, key, dir)
		if err != nil {
			t.Fatalf("ListQueuePage(sort %q %s): %v", key, dir, err)
		}
		ids := make([]int64, len(jobs))
		for i, j := range jobs {
			ids[i] = j.RepoID
		}
		return ids
	}
	listing := func(page, size int, key, dir string) []PortalGroupRepo {
		t.Helper()
		rows, _, err := store.GetPortalGroupRepos(ctx, reader, group, page, size, key, dir)
		if err != nil {
			t.Fatalf("GetPortalGroupRepos(page %d, size %d, sort %q %s): %v", page, size, key, dir, err)
		}
		return rows
	}
	ids := func(rows []PortalGroupRepo) []int64 {
		out := make([]int64, len(rows))
		for i, r := range rows {
			out[i] = r.RepoID
		}
		return out
	}

	// The direction, in any case.
	for _, dir := range []string{"DESC", "Desc"} {
		if got, want := queue("priority", dir), f.order("priority", true); !reflect.DeepEqual(got, want) {
			t.Errorf("the queue page by priority %q: %v, want the descending order %v", dir, got, want)
		}
		if got, want := ids(listing(1, 50, "commits", dir)), f.order("commits", true); !reflect.DeepEqual(got, want) {
			t.Errorf("the repository listing by commits %q: %v, want the descending order %v", dir, got, want)
		}
	}

	// The tie: two repo_info rows of a repository collected at one instant,
	// after every fixture row; the one stored second (the larger id) is the
	// latest. A third, with no collection date and the largest id, is not.
	// Rows 0 and 1 each get such a pair; row 1's smaller-id row is then
	// rewritten, which moves it behind its twin in the table, so that a
	// statement that takes ties in the table's order is wrong for one of
	// the two whichever order that is.
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	tie := func(row int, latestIssues int) {
		t.Helper()
		var older int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repo_info (repo_id, issues_count, pr_count, commit_count, last_updated, data_collection_date)
			VALUES ($1, 0, 0, 0, $2, $3) RETURNING repo_info_id`, f.ids[row], at.Add(-24*time.Hour), at).Scan(&older); err != nil {
			t.Fatal(err)
		}
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_info (repo_id, issues_count, pr_count, commit_count, last_updated, data_collection_date)
			VALUES ($1, $2, 0, 0, $3, $4)`, f.ids[row], latestIssues, at, at)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_info (repo_id, issues_count, pr_count, commit_count, last_updated, data_collection_date)
			VALUES ($1, 1, 0, 0, $2, NULL)`, f.ids[row], at.Add(-48*time.Hour))
		if row == 1 {
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_info SET pr_count = pr_count WHERE repo_info_id = $1`, older)
		}
	}
	tie(0, 1000000)
	tie(1, 900000)
	if got := queue("meta_issues", "desc"); len(got) < 2 || got[0] != f.ids[0] || got[1] != f.ids[1] {
		t.Errorf("the queue page by the forge's issue count, descending: %v; want %d then %d first (each one's latest row, by id among two of one date, says 1,000,000 and 900,000)", got, f.ids[0], f.ids[1])
	}
	for _, r := range listing(1, 50, "name", "asc") {
		if (r.RepoID == f.ids[0] || r.RepoID == f.ids[1]) && (r.LastActivity == nil || !r.LastActivity.Equal(at)) {
			t.Errorf("the repository listing reads %d's activity as %v; want %v, from its latest repo_info row by id among two of one date", r.RepoID, r.LastActivity, at)
		}
	}

	// The clamps: a page below 1 is the first; a size below 1 is 50.
	if got, want := ids(listing(0, 0, "commits", "asc")), f.order("commits", false); !reflect.DeepEqual(got, want) {
		t.Errorf("page 0 of size 0: %v, want the first page of 50, %v", got, want)
	}
	if got, want := ids(listing(-3, 2, "commits", "asc")), f.order("commits", false)[:2]; !reflect.DeepEqual(got, want) {
		t.Errorf("page -3 of size 2: %v, want the first two, %v", got, want)
	}
	// A size above 100 is 100: a group of 101 repositories.
	var big []int64
	rows, err := store.pool.Query(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		SELECT 'https://github.com/' || $1 || '/b' || g, $1, 'b' || g, 1 FROM generate_series(1, 101) g RETURNING repo_id`, f.tag+"big")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		big = append(big, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	bigGroup, err := store.CreateUserGroup(ctx, reader, f.tag+"-big")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_repos WHERE group_id = $1`, bigGroup)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.user_groups WHERE group_id = $1`, bigGroup)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_id = ANY($1)`, big)
	})
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.user_repos (group_id, repo_id) SELECT $1, unnest($2::bigint[])`, bigGroup, big)
	for _, size := range []int{101, 1000} {
		got, total, err := store.GetPortalGroupRepos(ctx, reader, bigGroup, 1, size, "name", "asc")
		if err != nil || len(got) != 100 || total != 101 {
			t.Errorf("a page of size %d over 101 repositories: %d rows of %d (%v); want 100, the clamp", size, len(got), total, err)
		}
	}
	if got, _, err := store.GetPortalGroupRepos(ctx, reader, bigGroup, 2, 1000, "name", "asc"); err != nil || len(got) != 1 {
		t.Errorf("page 2 of size 1000 over 101 repositories: %d rows (%v); want the one after the first 100", len(got), err)
	}
}
