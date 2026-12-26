// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The range from 0.29.235 to 0.29.328 holds 0.29.291's plain migrate, and
// the releases after 0.29.291 build on its skip-views base. It printed three
// blocks: the header named the plain migrate, the last block (labelled
// 0.29.328) said --skip-views, and 0.29.291's check sat in the middle block
// only. It prints one block now, with one migrate instruction: the plain
// migrate with 0.29.291's note, and its check directly after it.
func TestARangeAcrossAPlainMigratePrintsOneMigrate(t *testing.T) {
	list := deployStepsFrom("0.29.235", false, "0.29.328")
	srctest.MinCount(t, "releases with steps after 0.29.235 up to 0.29.328", len(list), 93)
	blocks := collapseIdenticalChecklists(list)
	if len(blocks) != 1 {
		t.Fatalf("%d blocks, want 1: %q", len(blocks), versions(blocks))
	}
	if !strings.HasPrefix(blocks[0].version, "0.29.328 (also 0.29.236–0.29.327, ") || !strings.Contains(blocks[0].version, "0.29.291's, carried") {
		t.Errorf("label = %q; want the latest version, the range, and the carried plain migrate named", blocks[0].version)
	}
	steps := blocks[0].steps
	var migrates []int
	for i, st := range steps {
		if _, ok := migrateStepOf([]deployStep{st}); ok {
			migrates = append(migrates, i)
		}
	}
	if len(migrates) != 1 {
		t.Fatalf("%d migrate steps in the block, want 1", len(migrates))
	}
	m := migrates[0]
	if steps[m].cmd != plainMigrateCmd || !strings.HasPrefix(steps[m].desc, v029291PlainMigrate.note) {
		t.Errorf("the migrate step is %q (%.80q); want the plain migrate with 0.29.291's note first", steps[m].cmd, steps[m].desc)
	}
	if m+1 >= len(steps) || steps[m+1] != v029291PlainMigrate.check {
		t.Error("0.29.291's check must follow the plain migrate")
	}
	// Nothing of any release in the range is lost. 0.29.291's own ladder
	// is covered once its plain migrate is lowered on both sides (its note
	// leads the carried step, ahead of the later releases' notes).
	lowered, ok := lowerPlainMigrate(steps, v029291PlainMigrate)
	if !ok {
		t.Fatal("the block cannot be lowered: the carried plain migrate is not 0.29.291's shape")
	}
	for _, vs := range list {
		if vs.version == "0.29.291" {
			own, ok := lowerPlainMigrate(vs.steps, v029291PlainMigrate)
			if !ok || !containsSteps(lowered, own) {
				t.Error("0.29.291's ladder is not covered by the block")
			}
			continue
		}
		if !containsSteps(steps, vs.steps) {
			t.Errorf("%s's ladder is not covered by the block", vs.version)
		}
	}
	var out bytes.Buffer
	printStepBlocks(&out, list, "since 0.29.235")
	s := out.String()
	header := oneLine(s[:strings.Index(s, "=== Deployment steps")])
	if !strings.Contains(header, "`aveloxis migrate` (the migrate this range needs)") {
		t.Errorf("the header must name the plain migrate:\n%s", header)
	}
	if n := strings.Count(s, "=== Deployment steps"); n != 1 {
		t.Errorf("%d blocks printed, want 1", n)
	}
	if regexp.MustCompile(`(?m)^  \d+\. aveloxis migrate --skip-views`).MatchString(s) {
		t.Error("a printed step tells the operator to run --skip-views in a range that needs the plain migrate")
	}
}

// A range that holds TWO releases with a plain migrate of their own
// (0.29.291 and 0.29.337) printed two blocks, the second repeating the
// first, with 0.29.291's check in the earlier block only. It is one block:
// one plain migrate step that opens with both notes, both checks after it;
// and a later release built on 0.29.337's skip-views base lands on the same
// block.
func TestARangeAcrossTwoPlainMigratesPrintsOneBlock(t *testing.T) {
	list := deployStepsFrom("0.29.290", false, "0.29.337")
	srctest.MinCount(t, "releases with steps after 0.29.290 up to 0.29.337", len(list), 40)
	later := versionSteps{version: "9.9.9", steps: withStartNote(v029337SkipViewsBase, "9.9.9: a later release, for the test.")}
	for name, in := range map[string][]versionSteps{"up to 0.29.337": list, "with a later release": append(append([]versionSteps{}, list...), later)} {
		blocks := collapseIdenticalChecklists(in)
		if len(blocks) != 1 {
			t.Fatalf("%s: %d blocks, want 1: %q", name, len(blocks), versions(blocks))
		}
		if !strings.Contains(blocks[0].version, "0.29.291") || !strings.Contains(blocks[0].version, "0.29.337") || !strings.Contains(blocks[0].version, "on one step") {
			t.Errorf("%s: label = %q; want both plain migrates named, on one step", name, blocks[0].version)
		}
		steps := blocks[0].steps
		m := -1
		for i, st := range steps {
			if _, ok := migrateStepOf([]deployStep{st}); ok {
				if m >= 0 {
					t.Fatalf("%s: more than one migrate step in the block", name)
				}
				m = i
			}
		}
		if m < 0 || steps[m].cmd != plainMigrateCmd {
			t.Fatalf("%s: the block's migrate step is not the plain migrate", name)
		}
		if !strings.HasPrefix(steps[m].desc, v029337PlainMigrate.note+v029291PlainMigrate.note) {
			t.Errorf("%s: the migrate step opens %.90q; want 0.29.337's note, then 0.29.291's", name, steps[m].desc)
		}
		if m+2 >= len(steps) || steps[m+1] != v029337PlainMigrate.check || steps[m+2] != v029291PlainMigrate.check {
			t.Errorf("%s: both checks must follow the plain migrate, the newer release's first", name)
		}
		if name != "up to 0.29.337" {
			found := false
			for _, st := range steps {
				found = found || strings.Contains(st.desc, "9.9.9: a later release")
			}
			if !found {
				t.Errorf("%s: the later release's note is not in the block", name)
			}
		}
		for _, st := range steps {
			if st.cmd == skipViewsMigrate {
				t.Errorf("%s: a step tells the operator to run --skip-views in a range that needs the plain migrate", name)
			}
		}
	}
}

// The pre-deploy checks of 0.29.284, 0.29.289, 0.29.296 and 0.29.310 were
// prose in the upgrade notes (or the ladder said "run the queries in the
// upgrade note"). They are numbered steps before the stop, oldest first,
// and the header says they run first.
func TestPreDeployChecksComeBeforeTheStop(t *testing.T) {
	steps := deployChecklists["0.29.328"]
	stop := -1
	for i, st := range steps {
		if st.cmd == "aveloxis stop all" {
			stop = i
			break
		}
	}
	want := []deployStep{v029284AliasGainCheck, v029284AliasLeftCheck, v029289MigrateCntrbIDsCheck, v029296OffHostGitLabCheck, v029310IdentityPlatformCheck}
	if stop != len(want) {
		t.Fatalf("the stop step is step %d, want %d (after the five pre-deploy checks)", stop+1, len(want)+1)
	}
	for i := range want {
		if steps[i] != want[i] {
			t.Errorf("step %d is %.80q, want %.80q", i+1, steps[i].cmd, want[i].cmd)
		}
	}
	// Read-only: nothing before the stop writes.
	write := regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|ALTER|DROP|CREATE|TRUNCATE|VACUUM)\b`)
	for _, st := range want {
		if m := write.FindString(st.cmd); m != "" {
			t.Errorf("a step before the stop runs %s: %.80q", m, st.cmd)
		}
	}
	var out bytes.Buffer
	printStepBlocks(&out, deployStepsFrom("0.29.283", false, "0.29.328"), "since 0.29.283")
	if !strings.Contains(oneLine(out.String()), "first the checks a block lists before its own stop step") {
		t.Error("the header must say the checks before a block's stop step run first")
	}
	// A range with no such step keeps the header that starts at the stop.
	out.Reset()
	printStepBlocks(&out, deployStepsFrom("0.29.146", false, "0.29.206"), "since 0.29.146")
	if strings.Contains(oneLine(out.String()), "before its own stop step") {
		t.Error("a range with no step before the stop must not mention one")
	}
}

// The ladder's pre-deploy SQL is internal/db's (AliasMeasurementQueries,
// built on the layout's one SQL twin of the derived id), and the upgrade
// notes carry the same statements letter for letter after whitespace: the
// internal/db tests run those queries against a database and hold the note
// to them, and the ladder's copy is held to both here.
func TestPreDeployChecksQuoteTheUpgradeNotes(t *testing.T) {
	notes := srctest.Read(t, "docs/getting-started/upgrading.md")
	var statements []string
	for _, block := range regexp.MustCompile("(?s)```sql\n(.*?)```").FindAllStringSubmatch(notes, -1) {
		for _, statement := range strings.Split(block[1], ";") {
			if st := strings.TrimSpace(statement); st != "" {
				statements = append(statements, srctest.NormalizeWS(st))
			}
		}
	}
	srctest.MinCount(t, "SQL statements in the upgrade notes", len(statements), 3)
	queries := db.AliasMeasurementQueries()
	for i, st := range []deployStep{v029284AliasGainCheck, v029284AliasLeftCheck} {
		q := queries[i]
		if q == "" || q != srctest.NormalizeWS(q) {
			t.Fatalf("internal/db's measurement query %d is not one folded line: %.80q", i+1, q)
		}
		// psql -xc "..." hands the query to a shell inside double quotes:
		// none of these may reach it.
		if j := strings.IndexAny(q, "\"$`\\!"); j >= 0 {
			t.Errorf("measurement query %d holds %q, which a shell reads inside double quotes", i+1, q[j])
		}
		if n := strings.Count(st.cmd, q); n != 1 || !strings.Contains(st.cmd, `-xc "`+q+`"`) {
			t.Errorf("0.29.284 check %d does not run internal/db's measurement query %d once inside -xc \"...\" (%d copies)", i+1, i+1, n)
		}
		if !strings.HasPrefix(st.cmd, "PGOPTIONS='-c statement_timeout=15min' psql ") {
			t.Errorf("0.29.284 check %d must carry the note's 15-minute statement timeout", i+1)
		}
		if n := slices.Index(statements, q); n < 0 {
			t.Errorf("the 0.29.284 upgrade note does not carry internal/db's measurement query %d", i+1)
		} else if n+1 < len(statements) && slices.Contains(statements[n+1:], q) {
			t.Errorf("the 0.29.284 upgrade note carries internal/db's measurement query %d more than once", i+1)
		}
	}
	if queries[0] == queries[1] {
		t.Error("the two measurement queries are the same statement")
	}
	inline := regexp.MustCompile(`-Atc "([^"]+)"$`)
	for _, st := range []deployStep{v029296OffHostGitLabCheck, v029310IdentityPlatformCheck} {
		m := inline.FindStringSubmatch(st.cmd)
		if m == nil || !strings.Contains(notes, "`"+m[1]+"`") {
			t.Errorf("the check %.80q does not run a query the upgrade notes give", st.cmd)
		}
	}
	// D12-1: not only 0.29.284's checks. Every psql step of every ladder
	// from 0.29.236 (the first after the release fleets run) that runs a
	// query against the database carries the same timeout, before the stop
	// or after the migrate, its own or carried from a released ladder; a
	// step that runs a write (the VACUUM) never gets one.
	write := regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|ALTER|DROP|CREATE|TRUNCATE|VACUUM|REINDEX|CLUSTER|ANALYZE)\b`)
	examined := 0
	for v, steps := range deployChecklists {
		if db.CompareVersionish(v, timeoutLaddersFrom) < 0 {
			continue
		}
		for i, st := range steps {
			if !strings.Contains(st.cmd, "psql ") {
				continue
			}
			timed := strings.HasPrefix(st.cmd, readOnlyTimeout+"psql ")
			if write.MatchString(st.cmd) {
				if timed {
					t.Errorf("ladder %s step %d runs a write under the query timeout: %.80q", v, i+1, st.cmd)
				}
				continue
			}
			examined++
			if !timed {
				t.Errorf("ladder %s step %d runs a query without the 15-minute statement timeout (a production query carries one): %.80q", v, i+1, st.cmd)
			}
		}
	}
	// Guard the denominator: 983 queries in the 94 ladders from 0.29.236 to
	// 0.29.329 (16 in the 0.29.329 ladder).
	srctest.MinCount(t, "psql queries examined for the statement timeout", examined, 983)
}

// timeoutLaddersFrom is the first ladder whose every read-only psql step
// carries readOnlyTimeout: 0.29.236, which restates the steps it carries
// from 0.29.235 (withCarriedStepsRestated).
const timeoutLaddersFrom = "0.29.236"

// restated adds the timeout to a query and names the migrate where a note
// counted it; it leaves a write, an already restated step and any other
// step alone, and the collapse takes a restated step to cover the old one.
func TestRestatedStepsCoverWhatTheyRestate(t *testing.T) {
	query := deployStep{`psql -h "${PGHOST:?}" -Atc "SELECT 1"`, "must print 1"}
	r := restated(query)
	if r.cmd != readOnlyTimeout+query.cmd || r.desc != query.desc {
		t.Errorf("restated query = %q", r.cmd)
	}
	if restated(r) != r {
		t.Error("restated is not idempotent")
	}
	for _, st := range []deployStep{
		{`nohup psql -w -h "${PGHOST:?}" -c 'VACUUM (ANALYZE, VERBOSE) aveloxis_data.messages' &`, "vacuum"},
		{`psql -h "${PGHOST:?}" -c 'VACUUM aveloxis_data.issues'`, "a write"},
		{"aveloxis stop all", "stop"},
	} {
		if restated(st) != st {
			t.Errorf("restated changed %q", st.cmd)
		}
	}
	note := deployStep{"tail log", "the fast path: step 2 stamped the version, so"}
	if got := restated(note).desc; got != "the fast path: the migrate step stamped the version, so" {
		t.Errorf("restated note = %q", got)
	}
	for _, pair := range [][2]deployStep{{r, query}, {restated(note), note}} {
		if !stepCovers(pair[0], pair[1]) {
			t.Errorf("%q does not cover the step it restates", pair[0].cmd)
		}
		if stepCovers(pair[1], pair[0]) {
			t.Errorf("the old step %q covers its restatement", pair[1].cmd)
		}
	}
	if !containsSteps(deployChecklists["0.29.236"], deployChecklists["0.29.235"]) {
		t.Error("the 0.29.236 ladder does not contain 0.29.235's: a range across them would print two blocks")
	}
	// C12-1: a note that counts the migrate names its real number, in every
	// ladder from 0.29.236 (0.29.284 put checks before the stop).
	stamped := regexp.MustCompile(`\bstep (\d+) stamped\b`)
	examined := 0
	for v, steps := range deployChecklists {
		if db.CompareVersionish(v, timeoutLaddersFrom) < 0 {
			continue
		}
		examined++
		for _, st := range steps {
			for _, m := range stamped.FindAllStringSubmatch(st.desc, -1) {
				n, _ := strconv.Atoi(m[1])
				if n < 1 || n > len(steps) || !strings.HasPrefix(steps[n-1].cmd, plainMigrateCmd) {
					t.Errorf("ladder %s: a note says %q, and that step is not the migrate", v, m[0])
				}
			}
		}
		if !strings.Contains(strings.Join(descsOf(steps), "\n"), "the migrate step stamped the version") {
			t.Errorf("ladder %s lost the 0.29.77 notes that name the migrate step", v)
		}
	}
	srctest.MinCount(t, "ladders examined for the migrate's number", examined, 94)
}

func descsOf(steps []deployStep) []string {
	out := make([]string, len(steps))
	for i, st := range steps {
		out[i] = st.desc
	}
	return out
}

// The checks of this range name objects the code builds: the supply-chain
// views (internal/db's one list), the two concurrently built indexes and the
// findings' foreign key. A rename there fails here.
func TestRangeChecksNameWhatTheMigrateBuilds(t *testing.T) {
	values := map[string]string{} // internal/db's package-level consts and vars
	for _, src := range srctest.PackageFiles(t, "internal/db", 10) {
		for name, value := range srctest.PackageValues(t, srctest.StripGoComments(src)) {
			values[name] = value
		}
	}
	views, ok := values["supplyChainViewNames"]
	if !ok {
		t.Fatal("internal/db's supplyChainViewNames list was not found")
	}
	names := regexp.MustCompile(`"([a-z_]+)"`).FindAllStringSubmatch(views, -1)
	srctest.MinCount(t, "supply-chain views", len(names), 3)
	quoted := make([]string, 0, len(names))
	for _, n := range names {
		quoted = append(quoted, "'"+n[1]+"'")
	}
	if !strings.Contains(supplyChainViewsCheck.cmd, "IN ("+strings.Join(quoted, ", ")+")") {
		t.Errorf("the supply-chain view count does not list internal/db's views %v", quoted)
	}
	if want := "must print " + []string{"0", "1", "2", "3", "4", "5"}[len(names)] + " "; !strings.Contains(supplyChainViewsCheck.desc, want) {
		t.Errorf("the supply-chain view count must say %q", want)
	}
	if by := stepSupersededBy[restated(v02967DeployChecklist[2]).cmd]; by != supplyChainViewsCheck.cmd {
		t.Error("the three-view count must replace the two-view count every ladder from 0.29.67 inherited")
	}
	for name, fn := range map[string]string{
		"idx_repo_deps_vulns_vuln_id":     "func ensureAdvisoryFindingsIndex(",
		"idx_repo_deps_vulns_package_key": "func migrateAdvisoryStore(",
	} {
		if !strings.Contains(srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", fn)), `execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "`+name+`"`) {
			t.Errorf("%s) no longer builds %s concurrently", fn, name)
		}
	}
	for _, st := range []deployStep{v029237FindingsIndexCheck, v029244PackageKeyIndexCheck} {
		if !strings.Contains(st.cmd, "i.indisvalid") || !strings.Contains(st.desc, "must print t") {
			t.Errorf("%.60q must read indisvalid and say it must print t", st.cmd)
		}
	}
	if values["advisoryFindingsFK"] != `"fk_repo_deps_vulnerabilities_advisory"` ||
		!strings.Contains(v029237AdvisoryKeyCheck.cmd, "conname = 'fk_repo_deps_vulnerabilities_advisory'") {
		t.Error("the convalidated check must name the findings' foreign key")
	}
	if !strings.Contains(srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func seedAdvisoriesFromFindings(")), `logger.Info("advisory store seeded from the finding copies"`) ||
		!strings.Contains(v029237MigrateNote, "'advisory store seeded from the finding copies'") {
		t.Error("the 0.29.237 migrate note must quote the seed's real log line")
	}
}

// Every ladder withPlainMigrate builds is registered for the carry, and has
// the shape the carry undoes.
func TestEveryPlainMigrateIsCarried(t *testing.T) {
	src := srctest.StripGoComments(srctest.PackageSource(t, "cmd/aveloxis", 10))
	if n := strings.Count(src, "= withPlainMigrate("); n != len(carriedPlainMigrates) {
		t.Errorf("%d ladders built by withPlainMigrate, %d in carriedPlainMigrates", n, len(carriedPlainMigrates))
	}
	for v, pm := range carriedPlainMigrates {
		if _, ok := lowerPlainMigrate(deployChecklists[v], pm); !ok {
			t.Errorf("%s: its ladder is not withPlainMigrate's shape for the registered note and check", v)
		}
	}
}

// The carry, on synthetic ladders: it lands on the later release's one
// skip-views migrate step, it is not made for a plain migrate a later
// release in the range lifts, and a later ladder it cannot land on is a
// block of its own.
func TestTheCarryFollowsTheLiftRule(t *testing.T) {
	base := []deployStep{{"aveloxis stop all", "stop"}, {skipViewsMigrate, "schema"}, {"aveloxis start all", "old"}}
	pm := plainMigrate{note: "9.0.1: NOT --skip-views. ", check: deployStep{"psql -c 'SELECT 3'", "must print 3"}}
	v1 := withStartNote(base, "9.0.1: views. ")
	plain := withPlainMigrate(v1, pm)
	v2 := withNoteOn(withStartNote(v1, "9.0.2: more. "), skipViewsMigrate, "9.0.2: a column. ")
	carriedPlainMigrates["9.0.1"] = pm
	t.Cleanup(func() { delete(carriedPlainMigrates, "9.0.1"); delete(migrateSupersededBy, "9.0.1") })
	list := []versionSteps{{"9.0.0", base}, {"9.0.1", plain}, {"9.0.2", v2}}

	got := collapseIdenticalChecklists(list)
	want := withPlainMigrate(v2, pm)
	if len(got) != 1 || !sameSteps(got[0].steps, want) || !strings.Contains(got[0].version, "9.0.1's, carried") {
		t.Fatalf("carried: %+v", got)
	}
	var out bytes.Buffer
	printStepBlocks(&out, list, "since 9.0.0")
	if strings.Contains(out.String(), "IN THIS RANGE") {
		t.Error("a carried block needs no conditional --skip-views wording")
	}

	// A later ladder with a rewritten note is not covered: its own block,
	// and its --skip-views is made conditional on the range's plain migrate.
	rewritten := []deployStep{{"aveloxis stop all", "stop"}, {skipViewsMigrate, "schema, rewritten"}, {"aveloxis start all", "9.0.2: more. 9.0.1: views. old"}}
	list2 := []versionSteps{{"9.0.0", base}, {"9.0.1", plain}, {"9.0.2", rewritten}}
	if got := collapseIdenticalChecklists(list2); len(got) != 2 {
		t.Errorf("a rewritten ladder collapsed into %d block(s)", len(got))
	}
	out.Reset()
	printStepBlocks(&out, list2, "since 9.0.0")
	if !strings.Contains(oneLine(out.String()), "IN THIS RANGE run `aveloxis migrate` instead") {
		t.Errorf("the uncarried --skip-views block must defer to the range's plain migrate:\n%s", out.String())
	}

	// Lifted: 9.0.2 supersedes 9.0.1's plain migrate, so it is not carried
	// and the header names --skip-views with the lift.
	migrateSupersededBy["9.0.1"] = "9.0.2"
	got = collapseIdenticalChecklists(list)
	if len(got) != 2 || !sameSteps(got[1].steps, v2) {
		t.Errorf("a lifted plain migrate must not be carried: %+v", got)
	}
	out.Reset()
	printStepBlocks(&out, list, "since 9.0.0")
	if s := oneLine(out.String()); !strings.Contains(s, "`aveloxis migrate --skip-views` (the migrate this range needs)") || strings.Contains(s, "IN THIS RANGE") {
		t.Errorf("a lifted range runs --skip-views without the conditional wording:\n%s", out.String())
	}
}

// Lines of this range's notes that were stale where the operator reads them
// first. Each is checked in the note its own release adds.
func TestStaleRangeNotesAreCorrected(t *testing.T) {
	own := func(v, prev string) string {
		t.Helper()
		desc := func(v string) string {
			for _, st := range deployChecklists[v] {
				if st.cmd == "aveloxis start all" {
					return st.desc
				}
			}
			t.Fatalf("ladder %s has no start step", v)
			return ""
		}
		mine, earlier := desc(v), desc(prev)
		if !strings.HasSuffix(mine, earlier) {
			t.Fatalf("ladder %s does not carry %s's notes", v, prev)
		}
		return strings.TrimSuffix(mine, earlier)
	}
	for _, tc := range []struct {
		v, prev, has, hasNot string
	}{
		{"0.29.242", "0.29.241", "githubusercontent.com", ""},
		{"0.29.246", "0.29.245", "about 2 MB every 15 minutes", "(a few hundred kilobytes in all)"},
		{"0.29.256", "0.29.255", "the eight cases listed", "the four cases listed"},
		{"0.29.282", "0.29.281", "`rm -rf -- \"${TMPDIR:-/tmp}\"/aveloxis-analysis/repo_*_*`", "nothing to run by hand"},
		{"0.29.295", "0.29.294", "THE DEPLOYMENT HOLD IS LIFTED", ""},
	} {
		note := own(tc.v, tc.prev)
		if !strings.Contains(note, tc.has) {
			t.Errorf("%s's note must say %q", tc.v, tc.has)
		}
		if tc.hasNot != "" && strings.Contains(note, tc.hasNot) {
			t.Errorf("%s's note still says %q", tc.v, tc.hasNot)
		}
	}
}

// TestOnlyItsOwnReleaseHasAPlainMigrate (0.30.4 review round 1, D1): a
// release whose ladder withPlainMigrate built is in carriedPlainMigrates, and
// the release AFTER it builds on its skip-views base, so a fleet already on
// it is not told to rebuild the 8Knot views again (the range collapse carries
// the plain migrate where a range needs it). 0.30.4 was first built on
// 0.30.3's plain-migrate ladder by the bump helper, and `deploy-checklist
// --since 0.30.3` told production to run a plain migrate for nothing; no
// test saw it. So: a ladder holds a plain migrate only when its release is
// registered, or is one of the two releases from before the registry, whose
// ladders spell their plain migrate themselves.
func TestOnlyItsOwnReleaseHasAPlainMigrate(t *testing.T) {
	legacy := map[string]bool{"0.29.57": true, "0.29.60": true}
	plain := 0
	for v, steps := range deployChecklists {
		if countCmd(steps, plainMigrateCmd) == 0 {
			continue
		}
		plain++
		if _, carried := carriedPlainMigrates[v]; !carried && !legacy[v] {
			t.Errorf("%s: its ladder has a plain `%s` but the release is not in carriedPlainMigrates: it inherited an earlier release's plain migrate (build it on that release's skip-views base)", v, plainMigrateCmd)
		}
	}
	srctest.MinCount(t, "ladders with a plain migrate", plain, len(carriedPlainMigrates)+len(legacy))
}
