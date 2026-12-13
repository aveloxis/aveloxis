// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// v0.28.18 L10 re-run pins — the fresh-context pass over this release's
// own fixes found eight defects; these keep them closed.

func TestSchemaVersionAtLeast(t *testing.T) {
	cases := []struct {
		have, want string
		ok         bool
	}{
		{"0.27.37", "0.27.37", true},
		{"0.28.17", "0.27.37", true},
		{"1.0.0", "0.27.37", true},
		{"0.27.36", "0.27.37", false},
		{"0.9.9", "0.27.37", false},
		{"0.27", "0.27.37", false},
		{"0.27.37.1", "0.27.37", true},
		{"", "0.27.37", false},
		{"garbage", "0.27.37", false},
		{"0.27.37", "x", false},
	}
	for _, c := range cases {
		if got := SchemaVersionAtLeast(c.have, c.want); got != c.ok {
			t.Errorf("SchemaVersionAtLeast(%q, %q) = %v, want %v", c.have, c.want, got, c.ok)
		}
	}
}

// The v0.27.37 GitLab force-full step is ledgered AND seeded: a fleet
// whose stamp proves a >= 0.27.37 migrate completed has already run it
// on every migrate, so upgrading must not force one more fleet-wide
// GitLab full pass.
func TestGitLabForceFullStepIsSeededFromThePriorStamp(t *testing.T) {
	src := readSourceFile(t, "migrate.go")
	const label = `"v0.27.37 force full recollect for GitLab repos (main-path comment drop heal)"`
	// Copilot round 8: the seed now GATES the step. A failed stamp
	// probe is not proof the step is unapplied (SR-5), and running it
	// re-flags the whole GitLab fleet for a full recollect — so on a
	// failed probe neither the seed nor the step may run.
	seed := strings.Index(src, "if runOnceSeedIfApplied(ctx, pg, logger,\n\t\t"+label+", \"0.27.37\") {")
	step := strings.Index(src, "runOnceStep(ctx, pg, logger, errs,\n\t\t\t"+label)
	if seed < 0 || step < 0 {
		t.Fatalf("expected the seed call (%d) and the ledgered step (%d) for the v0.27.37 label", seed, step)
	}
	if seed > step {
		t.Error("the ledger seed must precede the ledgered step, or the step runs before the seed can skip it")
	}
	if step < seed || step > seed+400 {
		t.Error("the ledgered step must sit INSIDE the seed's gate — a probe that could not read the stamp must skip it, not fall through to a fleet-wide GitLab recollect")
	}
	if strings.Contains(src, "execMigrationStep(ctx, pg, logger, errs,\n\t\t"+label) {
		t.Error("the v0.27.37 step must not be a plain execMigrationStep (it re-flags every GitLab repo on every migrate)")
	}
	body := srctest.StripGoComments(srctest.FuncBody(t, readSourceFile(t, "migration_ledger.go"), "func runOnceSeedIfApplied("))
	for _, needle := range []string{"schemaVersionProbe(ctx)", "SchemaVersionAtLeast(prior, appliedSince)", "ON CONFLICT (step_label) DO NOTHING", "return false"} {
		if !strings.Contains(body, needle) {
			t.Errorf("runOnceSeedIfApplied must contain %s", needle)
		}
	}
	if !strings.Contains(body, `prior == ""`) {
		t.Error("an absent stamp (fresh or pre-v0.14.5 database) must leave the step to run")
	}
}

// repo_info_history never inherited idx_repo_info_repo_id (created after
// the LIKE clone), and the unknown-count carry-forward reads it on the
// collection hot path: migration-owned CONCURRENTLY (SR-2), never a
// schema.sql declaration, never a drop target.
func TestRepoInfoHistoryRepoIDIndexIsMigrationOnly(t *testing.T) {
	migrate := readSourceFile(t, "migrate.go")
	schema := readSourceFile(t, "schema.sql")
	const name = "idx_repo_info_history_repo_id"
	if strings.Contains(schema, name) {
		t.Errorf("schema.sql declares %s — SR-2: keep it migration-only", name)
	}
	cic := regexp.MustCompile(`execCreateIndexConcurrently\(ctx, pg, logger, errs, "aveloxis_data", "` + name + `",\s*` + "`CREATE INDEX CONCURRENTLY IF NOT EXISTS " + name + `\s+ON aveloxis_data\.repo_info_history \(repo_id\)`)
	if !cic.MatchString(migrate) {
		t.Errorf("migrate.go must build %s via execCreateIndexConcurrently on repo_info_history (repo_id)", name)
	}
	drop := regexp.MustCompile(`(?i)DROP INDEX[^;` + "`" + `"]*` + name)
	if drop.MatchString(migrate) {
		t.Errorf("%s appears in a DROP INDEX statement — a dropped name rebuilds every migrate (SR-4)", name)
	}
}

// Both dm_ aggregate callers (the weekly scheduler rebuild and
// `refresh-views --aggregates`) go through RefreshAllRepoAggregates, and
// the layer serializes them with an advisory lock (SR-18) — the dm_*
// tables have no PK/UNIQUE, so two interleaved DELETE+INSERT passes
// duplicate aggregate rows.
func TestRefreshAllRepoAggregatesHoldsAnAdvisoryLock(t *testing.T) {
	body := srctest.StripGoComments(srctest.FuncBody(t, readSourceFile(t, "aggregates.go"), "func (s *PostgresStore) RefreshAllRepoAggregates("))
	for _, needle := range []string{"s.tryHoldAdvisoryLock(ctx, DMAggregatesAdvisoryLockID)", "return ErrAggregateRebuildRunning", "defer lock.release()"} {
		if !strings.Contains(body, needle) {
			t.Errorf("RefreshAllRepoAggregates must contain %s", needle)
		}
	}
	// The ban covers the pass itself too (L10 round: moved with the lock into
	// the helper, it no longer saw a blocking lock taken in the pass).
	if strings.Contains(body, "pg_advisory_lock(") {
		t.Error("the aggregate pass must TRY the lock, never block on it (a blocked waiter holds a snapshot — the v0.27.20 class)")
	}
	// The lock itself is the shared try-once helper's (whole-branch review
	// of 0.29.119–0.29.123, A1, moved it out of this pass).
	// Since Copilot's review of PR #264 the take is tryTakeAdvisoryLock's
	// (an enrichment source claims between the take and the session's
	// idle-timeout SET); tryHoldAdvisoryLock is the take and the SET.
	hold := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) tryHoldAdvisoryLock("))
	try := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) tryTakeAdvisoryLock("))
	if !strings.Contains(hold, "s.tryTakeAdvisoryLock(ctx, id)") {
		t.Error("tryHoldAdvisoryLock must take the lock through tryTakeAdvisoryLock")
	}
	if !strings.Contains(try, "pg_try_advisory_lock($1)") {
		t.Error("tryTakeAdvisoryLock must take the lock with pg_try_advisory_lock")
	}
	if strings.Contains(try, "pg_advisory_lock($1)") || strings.Contains(hold, "pg_advisory_lock($1)") {
		t.Error("the aggregate pass must TRY the lock, never block on it (a blocked waiter holds a snapshot — the v0.27.20 class)")
	}
	// The unlock is releaseChecked's since review round 1 of 0.29.301
	// (B5R-1: the link lock says why an unlock was not confirmed); release
	// is releaseChecked with the reason dropped.
	if !strings.Contains(srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (l *heldAdvisoryLock) release(")), "l.releaseChecked()") ||
		!strings.Contains(srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (l *heldAdvisoryLock) releaseChecked(")), "pg_advisory_unlock($1)") {
		t.Error("a held lock's release must unlock it")
	}
	if DMAggregatesAdvisoryLockID == MigrateAdvisoryLockID {
		t.Error("the aggregate lock must not share the migrate advisory lock id")
	}
	sched := srctest.Read(t, "internal/scheduler/scheduler.go")
	cmd := srctest.Read(t, "cmd/aveloxis/main.go")
	for _, needle := range []string{"RefreshRepoAggregates(", "RefreshRepoGroupAggregates("} {
		if strings.Contains(srctest.StripGoComments(sched), needle) || strings.Contains(srctest.StripGoComments(cmd), needle) {
			t.Errorf("a caller invokes the per-repo %s directly, bypassing the locked bulk pass", needle)
		}
	}
}

// The list dedup runs as ONE transaction on rows locked FOR UPDATE,
// keeps ONE staging row per (winner, header) across the WHOLE partition
// before repointing (mailing_list_staging is UNIQUE (rgls_id,
// message_id_header): two losers sharing a header collide with each
// other, not just with the winner), partitions by the CANONICAL group
// (the v0.27.17 consolidation repoints same-named groups' list rows) on
// rgls_email IS NOT NULL — empty-string addresses collide on the UNIQUE
// like real ones — and merges the losers' checkpoints into the winner.
func TestListDedupIsTransactionalAndCollisionAware(t *testing.T) {
	src := readSourceFile(t, "email_message_fk_indexes.go")
	outer := srctest.StripGoComments(srctest.FuncBody(t, src, "func dedupRepoGroupsListServe("))
	for _, needle := range []string{"pg.pool.Begin(ctx)", "tx.Commit(ctx)", "tx.Rollback(ctx)", "dedupRepoGroupsListServeTx(ctx, tx, logger, pg.ownBackendPIDs)"} {
		if !strings.Contains(outer, needle) {
			t.Errorf("dedupRepoGroupsListServe must contain %s", needle)
		}
	}
	fn := srctest.StripGoComments(srctest.FuncBody(t, src, "func dedupRepoGroupsListServeTx("))
	// 0.29.212: the consolidation's statements are the list
	// dedupListServeSteps, which the function runs in order through
	// dedupListServeStepSQL (so that the write-policy check runs each).
	// What is pinned is unchanged, and read where the text now stands: the
	// function's body together with that list and the constant it names.
	values := srctest.PackageValues(t, srctest.StripGoComments(src))
	steps, members := values["dedupListServeSteps"], values["dedupListServeMembers"]
	if steps == "" || members == "" {
		t.Fatal("dedupListServeSteps or dedupListServeMembers was not found in email_message_fk_indexes.go: re-anchor this pin")
	}
	run := "for i, st := range dedupListServeSteps {\n\t\ttag, err := tx.Exec(ctx, dedupListServeStepSQL(i), ids, winners)"
	if !strings.Contains(fn, run) || strings.Count(srctest.StripGoComments(src), "dedupListServeSteps") != 3 {
		t.Error("dedupRepoGroupsListServeTx must run every step of dedupListServeSteps, in the list's order, on its tx; and nothing else may name the list (its declaration, the builder's index, this loop)")
	}
	body := fn + "\n" + strings.ReplaceAll(steps, "` + dedupListServeMembers + `", strings.Trim(members, "`")) + "\n" + members
	for _, needle := range []string{"FOR UPDATE", "dupListPartitionsSQL", "WHERE copies > 1", "unnest($1::bigint[], $2::bigint[]) AS w(rgls_id, winner)", "repo_group_id = (SELECT repo_group_id FROM aveloxis_data.repo_groups_list_serve WHERE rgls_id = w.winner)", "PARTITION BY w.winner, st.message_id_header", "ORDER BY (st.rgls_id = w.winner) DESC, st.mls_id", "GREATEST(COALESCE(r.mlls_last_month, ''), agg.last_month)"} {
		if !strings.Contains(body, needle) {
			t.Errorf("dedupRepoGroupsListServeTx must contain %s", needle)
		}
	}
	if strings.Contains(fn, "execMigrationStep(") || strings.Contains(fn, "pg.pool.") {
		t.Error("every statement must run on the caller's tx (a partial failure must roll the whole pass back)")
	}
	if strings.Contains(body, "COALESCE(rgls_email, '') <> ''") {
		t.Error("empty-string addresses must be deduplicated too — only NULLs are distinct under the UNIQUE")
	}
	// The lock is taken in the function before the loop that runs the
	// steps; the steps' order is the list's.
	if l, r := strings.Index(fn, "FOR UPDATE"), strings.Index(fn, run); l < 0 || r < 0 || l > r {
		t.Error("the frozen members must be locked FOR UPDATE before the first step runs")
	}
	lock := strings.Index(body, "FOR UPDATE")
	del := strings.Index(body, `"staging_duplicates_deleted"`)
	rep := strings.Index(body, `"staging_repointed"`)
	emailRep := strings.Index(body, `"email_messages_repointed"`)
	listDel := strings.Index(body, `"list_rows_deleted"`)
	if lock < 0 || del < 0 || rep < 0 || emailRep < 0 || listDel < 0 || lock > del || del > rep || rep > emailRep || emailRep > listDel {
		t.Error("order must be: lock the frozen members FOR UPDATE, delete duplicate staging across the partition, repoint staging, repoint email_message, then delete the loser list rows (a reading convention — the deferred FK re-reads current state at COMMIT, so the e2e proves the repoint, not the order)")
	}
	// Every consolidation that deletes a repos row passes THE shared
	// gate (SR-18) before any write — dedup-repos per batch,
	// reconcile-repos' pair consolidation per pair, prelim's rename heal
	// — and the gate derives its columns and index names from
	// emailMessageFKIndexes (SR-17), never a hand list.
	// Scope (declined, twenty-second pass): these are TEXTUAL pins on the
	// comment-stripped body — the gate's text hidden inside a raw-string
	// literal or a never-invoked closure would pass. Declined for scope,
	// not for cost: go/parser could confirm the needle is a CallExpr in
	// the FuncDecl's own body, outside any FuncLit (FuncBody is already
	// AST-sliced), but those shapes are deliberate concealment, not
	// refactors. (testing.md's graduation criteria gate
	// a go/analysis ANALYZER — type/call-graph need AND ≥2 review-missed
	// incidents AND two wrong text-scan results — not AST use in tests.)
	// ret pins the statement that FOLLOWS the gate — matched as a PREFIX
	// of the source from the (exactly one) gate call, anchored on the
	// closing brace (`return …, err }`) — so neither a substituted
	// expression (`errPairCollecting`, `errors.New(…)`, `errors.Join(err,
	// …)`), a statement slipped in between, nor a decorative first gate
	// with a well-formed copy after the write can pass. Two shapes: the
	// three entry points return the gate's error UNWRAPPED — the pin
	// rejects even a `%w` wrap, which would keep errors.Is working,
	// because none of them has anything to add to the gate's own message
	// and both CLIs classify on the sentinel (dedup-repos stops with
	// "precondition unmet"; reconcile-repos counts each refused repo for
	// its nonzero exit; prelim never inspects it); the list dedup
	// instead classifies on the sentinel FIRST and then wraps `%w` with
	// its step label for the migrate collector.
	for _, site := range []struct{ file, fn, needle, ret, why string }{
		{"repo_dedup.go", "func DedupCaseVariantReposBatch(", `emailMessageFKIndexesReadyFor(ctx, store.pool, "repos")`, "return 0, 0, err }",
			`dedup-repos classifies on the sentinel — a substituted or %v-rewrapped error would log "batch dedup errored mid-way" for a refusal (a %w wrap is rejected because it adds nothing, not because it breaks that)`},
		{"stranded_repos.go", "func DedupRenamedRepoPair(", `emailMessageFKIndexesReadyFor(ctx, store.pool, "repos")`, "return err }",
			"reconcile-repos classifies on the sentinel to exit nonzero after a refused run"},
		{"rename_duplicate_heal.go", "func (s *PostgresStore) HealRenamedDuplicate(", `emailMessageFKIndexesReadyFor(ctx, s.pool, "repos")`, "return false, err }",
			"reconcile-repos classifies on the sentinel to exit nonzero after a refused run (prelim treats any error as heal-unavailable)"},
		{"email_message_fk_indexes.go", "func dedupRepoGroupsListServe(", `emailMessageFKIndexesReadyFor(ctx, pg.pool, "repo_groups_list_serve")`, "if errors.Is(err, ErrEmailMessageIndexesNotReady) {",
			`a %v rewrap before the classification would lose the sentinel — the fail-closed skip (it fails the migrate either way) would log at ERROR as "migration step failed" instead of the WARN "list dedup skipped — email_message(rgls_id) index not valid" plus the collected "… rerun the migrate once it builds" error (the gate's own text, index name included, survives either way)`},
	} {
		// Comment-stripped: FuncBody keeps body comments, and a gate
		// disabled inside /* */ would otherwise still count as the one
		// gate AND prefix-match (NormalizeWS collapses its newlines).
		fnBody := srctest.StripGoComments(srctest.FuncBody(t, readSourceFile(t, site.file), site.fn))
		if n := strings.Count(fnBody, site.needle); n != 1 {
			t.Errorf("%s must pass the gate exactly once, found %d", site.fn, n)
			continue
		}
		gate := strings.Index(fnBody, site.needle)
		// The write anchor is the EARLIEST of the two (a gate placed just
		// before a later Begin, after the dedupOnePair calls, must fail).
		write := -1
		for _, anchor := range []string{"Begin(ctx)", "dedupOnePair("} {
			if i := strings.Index(fnBody, anchor); i >= 0 && (write < 0 || i < write) {
				write = i
			}
		}
		if write < 0 || gate > write {
			t.Errorf("%s must pass %s BEFORE it opens a transaction or hands off to dedupOnePair", site.fn, site.needle)
			continue
		}
		if !strings.HasPrefix(srctest.NormalizeWS(fnBody[gate:]), srctest.NormalizeWS(site.needle+"; err != nil { "+site.ret)) {
			t.Errorf("%s must follow the gate with exactly `%s` — %s", site.fn, site.ret, site.why)
		}
	}
	gateBody := srctest.StripGoComments(srctest.FuncBody(t, src, "func emailMessageFKIndexesReadyFor("))
	if !strings.Contains(gateBody, "range emailMessageFKIndexes") || !strings.Contains(gateBody, "idx.indexName") || strings.Contains(gateBody, `"idx_email_message_`) {
		t.Error("the gate must derive its columns and index names from emailMessageFKIndexes — no hand-spelled index names (SR-17)")
	}
	if !strings.Contains(gateBody, "probed == 0") {
		t.Error("an unknown parent must never read as ready")
	}
	// Copilot round 6: both readiness probes accept only a FULL index or a
	// partial on exactly (col IS NOT NULL), through the ONE shared
	// predicate rule (SR-17).
	for _, site := range []struct{ file, fn string }{
		{"email_message_fk_indexes.go", "func leadingColumnIndexValid("},
		{"repo_group_fk_indexes.go", "func repoGroupFKIndexesReady("},
	} {
		fb := srctest.StripGoComments(srctest.FuncBody(t, readSourceFile(t, site.file), site.fn))
		if !strings.Contains(fb, "usableFKIndexPredicateSQL") {
			t.Errorf("%s must join usableFKIndexPredicateSQL (a partial index on an unrelated predicate is not a usable FK index)", site.fn)
		}
	}
	if !strings.Contains(src, `pg_get_expr(x.indpred, x.indrelid) = format('(%I IS NOT NULL)', a.attname)`) || !strings.Contains(src, "x.indpred IS NULL") {
		t.Error("usableFKIndexPredicateSQL must accept a full index or a partial on exactly (col IS NOT NULL)")
	}
	if !strings.Contains(gateBody, "%w") || !strings.Contains(gateBody, "ErrEmailMessageIndexesNotReady") {
		t.Error("the not-ready refusal must wrap ErrEmailMessageIndexesNotReady so callers can tell it from a probe error")
	}
	// The batch window EXCLUDES mid-collection pairs (a batchSize-long
	// collecting head stalled the rerun-until-0 contract); the dry-run
	// sample keeps them in view, flagged.
	dedupSrc := readSourceFile(t, "repo_dedup.go")
	if !strings.Contains(srctest.StripGoComments(srctest.FuncBody(t, dedupSrc, "func DedupCaseVariantReposBatch(")), "sampleCaseVariantRepoDups(ctx, store, batchSize, true)") {
		t.Error("DedupCaseVariantReposBatch must read its window with excludeCollecting = true")
	}
	if !strings.Contains(srctest.StripGoComments(srctest.FuncBody(t, dedupSrc, "func SampleCaseVariantRepoDups(")), "sampleCaseVariantRepoDups(ctx, store, limit, false)") {
		t.Error("SampleCaseVariantRepoDups (the dry-run read) must keep collecting pairs in view")
	}
	if !strings.Contains(dedupSrc, "WHERE NOT ($2::boolean AND collecting)") {
		t.Error("repoDupCandidatesSQL must filter collecting pairs on $2")
	}
	// The list dedup is gated on a VALID idx_email_message_rgls_id (a
	// failed CONCURRENTLY build is only recorded — the decorative-gate
	// class) through THE shared gate — no inline probe, no hand-spelled
	// index name — and a not-ready refusal is a WARN skip, a probe error
	// a failed step.
	outerBody := srctest.StripGoComments(srctest.FuncBody(t, src, "func dedupRepoGroupsListServe("))
	if strings.Contains(outerBody, "leadingColumnIndexValid(") || strings.Contains(outerBody, "idx_email_message_rgls_id") {
		t.Error("dedupRepoGroupsListServe must use emailMessageFKIndexesReadyFor, not an inline probe or a hand-spelled index name")
	}
	if !strings.Contains(outerBody, "errors.Is(err, ErrEmailMessageIndexesNotReady)") {
		t.Error("dedupRepoGroupsListServe must distinguish the not-ready skip from a probe error")
	}
	// THE rule: another aveloxis-serve connected → consolidate NOTHING
	// (the drain holds no lock, so no lock-age rule can call a row idle);
	// probed before and again after the FOR UPDATE. No PID/boot-id rule:
	// PIDs are namespaced and boot ids host-global in containers; no
	// lock-age rule: mlls_locked_at is stamped by the scan only.
	if strings.Contains(src, "pidfile.IsRunning") || strings.Contains(src, "hostid.BootID") {
		t.Error("no same-host PID/boot-id liveness rule — it is wrong in both directions under the container deployment (tenth pass)")
	}
	if code := srctest.StripGoComments(src); strings.Contains(code, "mlls_locked_at") || strings.Contains(code, "MailingListStaleLock") {
		t.Error("no lock-age rule — the drain never stamps a lock, so 'no young lock' never meant 'idle' (eleventh pass)")
	}
	if strings.Count(body, "serveBackendsBeyondOwnPool(ctx, tx, ownPIDs)") != 2 {
		t.Error("the serve probe must run before the FOR UPDATE and again on the locked set")
	}
	// Round 12: the tag is the shared constant PLUS this host's marker,
	// composed by the one function that owns the separator both halves
	// agree on. A literal here still counts 0 forever if it drifts; a
	// tag that skipped AppNameForHost would collapse the host verdict
	// back to client-address equality without saying so.
	if strings.Contains(readSourceFile(t, "../../cmd/aveloxis/main.go"), `ConnectionStringWithAppName("aveloxis-serve")`) || !strings.Contains(readSourceFile(t, "../../cmd/aveloxis/main.go"), "ConnectionStringWithAppName(db.AppNameForHost(db.ServeApplicationName))") {
		t.Error("runServe must tag its pool with db.AppNameForHost(db.ServeApplicationName) (one shared spelling — the probe counts 0 forever if the literals drift, and the host marker is what survives a pooler)")
	}
	// The probe's two statements (snapshot clear, then read) must run on
	// ONE session, so the parameter is a session, never the pool.
	// Round-11 finding 8 widened it from pgx.Tx to the pgSession
	// interface: the dedup gate below runs inside the migrate
	// transaction, while otherServeConnected holds an acquired
	// connection in autocommit across its ~1.75 s confirmation loop.
	if !strings.Contains(src, "func serveBackendsBeyondOwnPool(ctx context.Context, sess pgSession, ownPIDs func() []int32)") {
		t.Error("the probe must take a pgSession — its two statements (snapshot clear, then read) must run on ONE session, and both a pgx.Tx and an acquired connection must be able to supply it")
	}
	if !strings.Contains(src, "type pgSession interface {") {
		t.Error("pgSession must be declared with the two methods pgx.Tx and *pgxpool.Conn both satisfy")
	}
	// The two suppliers are asserted by the COMPILER, not by matching
	// prose: a bare `*pgxpool.Conn` needle matched the interface's own
	// doc comment, so rewording the comment would have failed the build
	// while a genuinely narrowed interface would not.
	for _, assertion := range []string{"_ pgSession = (*pgxpool.Conn)(nil)", "_ pgSession = pgx.Tx(nil)"} {
		if !strings.Contains(srctest.StripGoComments(src), assertion) {
			t.Errorf("email_message_fk_indexes.go must carry the compile-time assertion %q — both the acquired connection (serve startup) and the migrate transaction (list-dedup gate) must satisfy pgSession", assertion)
		}
	}
	if strings.Contains(srctest.StripGoComments(src), "func serveBackendsBeyondOwnPool(ctx context.Context, pool") {
		t.Error("the probe must never take the pool — the clear and the read would land on different connections")
	}
	probe := srctest.StripGoComments(srctest.FuncBody(t, src, "func serveBackendsBeyondOwnPool("))
	if !strings.Contains(probe, "a.datname = current_database() AND ") || !strings.Contains(probe, `appNamePrefixSQL("a.application_name")`) {
		t.Error("serveBackendsBeyondOwnPool must filter pg_stat_activity by THIS database and the serve application_name PREFIX (pg_stat_activity is cluster-wide; the tag carries a host marker, so equality would count only this host's own serve and read every other host's as absent — the direction that lets the dedup run beside a live serve)")
	}
	if strings.Contains(probe, "a.application_name = $1") {
		t.Error("serveBackendsBeyondOwnPool must not match the tag by equality (round 12: the tag carries a host marker)")
	}
	clear := strings.Index(probe, "SELECT pg_stat_clear_snapshot()")
	read := strings.Index(probe, "FROM pg_stat_activity")
	if clear < 0 || read < 0 || clear > read {
		t.Error("the activity snapshot must be cleared in its OWN statement before the pg_stat_activity read — a same-statement clear runs after the read (proven on PG 18)")
	}
	if strings.Contains(probe, "pg_stat_activity, pg_stat_clear_snapshot()") {
		t.Error("the same-statement clear form is decorative")
	}
	// serve's own backends are excluded exactly, by server PID from the
	// pool's AfterConnect/BeforeClose hooks — never by pool counters
	// (TotalConns includes constructing connections; an own over-count
	// failed toward "ghost") and never by client_addr (a pooler or NAT
	// collapses it, excluding OTHER serves — the unsafe direction).
	if !strings.Contains(probe, "a.pid <> ALL($2::int4[])") {
		t.Error("serveBackendsBeyondOwnPool must exclude this process's own backend PIDs")
	}
	if strings.Contains(probe, "client_addr") || strings.Contains(probe, "TotalConns()") {
		t.Error("own-backend exclusion must be by server PID only")
	}
	pool := readSourceFile(t, "postgres.go")
	for _, needle := range []string{"cfg.AfterConnect = func(", "cfg.BeforeClose = func(", "store.trackBackend(conn.PgConn().PID(), true)", "store.trackBackend(conn.PgConn().PID(), false)"} {
		if !strings.Contains(pool, needle) {
			t.Errorf("NewPostgresStore must maintain the own-backend PID set via the pool hooks: missing %s", needle)
		}
	}
	// Membership must be frozen: the partition window is spelled once, in
	// dupListPartitionsSQL, and no statement re-derives the set.
	if strings.Count(src, "WINDOW w AS") != 1 {
		t.Errorf("the partition window must be spelled exactly once (dupListPartitionsSQL), found %d", strings.Count(src, "WINDOW w AS"))
	}
	if strings.Contains(srctest.StripGoComments(srctest.FuncBody(t, src, "func listDedupPending(")), "WINDOW") {
		t.Error("listDedupPending must reuse dupListPartitionsSQL, not spell the partition itself")
	}
	// pg_stat_activity readers filter by database: the cluster hosts two
	// aveloxis databases (the sixth-pass L11 sweep). v0.29.4 round 6:
	// the reader set is DERIVED from every non-test function body that
	// reads the view — a hand list missed the round-5 address listing.
	readers := 0
	for name, fsrc := range srctest.PackageFiles(t, "internal/db", 30) {
		for _, sig := range pgStatActivityReaderSigs(fsrc) {
			body := srctest.NormalizeWS(srctest.StripGoComments(srctest.FuncBody(t, fsrc, sig)))
			reads := strings.Count(body, "FROM pg_stat_activity")
			if reads == 0 {
				continue // a mention in a message is not a read
			}
			readers++
			// Round 7: a read of the session's OWN row is scoped by pid
			// (cluster-unique) and needs no datname filter — the ONE
			// probing-session subquery (probingSessionSQL). Every other
			// read in the body must carry the filter.
			selfScoped := strings.Count(body, "FROM pg_stat_activity WHERE pid = pg_backend_pid()")
			if selfScoped < reads && !strings.Contains(body, "datname = current_database()") {
				t.Errorf("%s %s reads pg_stat_activity without a datname filter — pg_stat_activity is cluster-wide", name, sig)
			}
		}
	}
	srctest.MinCount(t, "pg_stat_activity readers in internal/db", readers, 5)
	// The consolidation repoints the staging table's repo_group_id too
	// (list identity for DrainList); the dedup's step 2 does the same.
	if !strings.Contains(readSourceFile(t, "migrate.go"), `"aveloxis_ops.mailing_list_staging",`) {
		t.Error("consolidateRepoGroups must repoint aveloxis_ops.mailing_list_staging.repo_group_id to the canonical group")
	}
	// The analyzer must still see the CONCURRENTLY build this dedup guards.
	// Comments out first (review round 15, T-1): the call moved after the
	// build, with a comment naming it left at the old line, passed this.
	migrate := srctest.StripGoComments(readSourceFile(t, "migrate.go"))
	dedup := strings.Index(migrate, "dedupRepoGroupsListServe(ctx, pg, logger, errs)")
	unique := strings.Index(migrate, `"idx_rgls_group_email"`)
	if dedup < 0 || unique < 0 || dedup > unique {
		t.Errorf("dedupRepoGroupsListServe (%d) must run before the idx_rgls_group_email build (%d) — SR-1", dedup, unique)
	}
}

// The gate never reads "ready" for a parent it has no index registered
// for — a wrong caller must not pass by accident (the loop would be a
// no-op otherwise). No database: the loop never queries.
func TestEmailMessageIndexGateRejectsUnknownParent(t *testing.T) {
	err := emailMessageFKIndexesReadyFor(context.Background(), nil, "not_a_parent")
	if err == nil || !strings.Contains(err.Error(), `"not_a_parent"`) {
		t.Fatalf("unknown parent must error naming it, got %v", err)
	}
	for _, parent := range []string{"repos", "repo_groups_list_serve"} {
		n := 0
		for _, idx := range emailMessageFKIndexes {
			if idx.parent == parent {
				n++
			}
		}
		if n == 0 {
			t.Errorf("emailMessageFKIndexes must register at least one index for parent %q", parent)
		}
	}
}

// pgStatActivityReaderSigs lists every top-level function signature
// prefix (`func name(` / `func (recv) name(`) in a source file, for the
// derived datname pin above.
func pgStatActivityReaderSigs(src string) []string {
	var sigs []string
	for _, line := range strings.Split(src, "\n") {
		m := funcSigRE.FindString(line)
		if m != "" {
			sigs = append(sigs, m)
		}
	}
	return sigs
}

var funcSigRE = regexp.MustCompile(`^func (\([^)]*\) )?[A-Za-z0-9_]+\(`)
