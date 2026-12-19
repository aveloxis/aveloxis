// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"github.com/aveloxis/aveloxis/internal/config"
)

// The scheduler's connection DEMAND: how many goroutines can be holding
// a pooled connection at once. v0.29.58 (2026-09-22 log review, finding
// 1): serve sized its pool as workers+15 — a literal that ignored the
// 10 distribution workers, 16 mailing-list workers and every background
// loop, and the health probe (which pings THROUGH the pool) then reported
// a saturated pool as "database unavailable" thirteen times in one run
// while Postgres was up the whole time. Every class is enumerated here,
// derived from configuration, and pinned by pool_demand_test.go against
// the goroutine labels in this package, so a new loop must be classified.

// perSlotConnections is how many connections ONE collection slot can
// hold at once: the staged collector fans out into collect-issues,
// collect-prs and collect-messages (stagedFanOut, each a StagingWriter),
// the job's heartbeat goroutine (job-heartbeat) updates the queue row
// alongside them, and the per-job long-jobs watchdog polls the staging row
// count through the pool.
const (
	stagedFanOut       = 3
	slotHeartbeat      = 1 // job-heartbeat
	slotWatchdog       = 1 // long-jobs-watchdog (review round 4)
	perSlotConnections = stagedFanOut + slotHeartbeat + slotWatchdog
)

// backgroundDBLoops are the SINGLETON goroutines that acquire from
// serve's pool: one connection each at their busiest. The names are the
// safego.Go / goTracked / singleFlight / safego.Recover labels in every
// package that receives the store (scheduler, collector, collector/
// distribution, db); the registry test fails when a label appears in
// those sources that is classified in none of the lists (this one,
// scancodeDBLoops, mailingListDBLoops, jiraDBLoops, perWorkerLoops,
// nonDBGoroutines).
var backgroundDBLoops = []string{
	"run-loop",               // Run's own poll/claim loop (fillWorkerSlots, lock recovery, the key-pool summary, the matview check)
	"leftover-staging-drain", // processLeftoverStagingBackground
	"drain-heartbeat",        // db.StartDrainHeartbeat: the drain's lease heartbeat, alive for its whole run (review round 5)
	"org-refresh",            // refreshOrgs (startup + ticker; single-flight since review round 5)
	"repo-metadata-backfill", // runRepoMetadataBackfill
	"repository-host-check",  // repositoryHostCheck.run (0.29.189): one connection, briefly, per host of a pass (a host a second), once an interval
	"package-key-fill",       // runPackageKeyFill (0.29.173): one connection for a step a second, until the fill is complete
	"advisory-settler",       // runAdvisorySettler (0.29.239): one connection for a pass's statements, each a batch of at most 500 repositories; idle between passes
	"advisory-feed",          // runAdvisoryFeed (0.29.246): one connection, briefly, for a state read and each batch's write; none held across a request
	"advisory-relinker",      // runAdvisoryRelinker (0.29.245): one repository at a time, each a scan's statements for a few packages; TWO connections at once, counted in backgroundExtraConnections: the link's statements and the repository's link lock session, held for the whole link (B5; review round 1 of 0.29.301, B5R-2)
	"advisory-sources",       // runAdvisorySources (0.29.242): one source at a time; TWO connections at once, counted in backgroundExtraConnections: a load's statements and the source's lock session, held for the whole load, its fetch included (minutes for the CVE list's archive)
	"advisory-drain",         // runAdvisoryDrain (0.29.238): one connection, briefly, around each request to OSV and for each batch's write; none held across a request
	"db-health-monitor",      // runDBHealthMonitor (Ping goes through the pool)
	"stall-detector",         // runStallDetector
	"staging-cleanup",        // runStagingCleanup (single-flight since review round 5)
	"xid-status",             // logXIDStatus: the hourly transaction-ID line (v0.29.70, worklist item 78)
	"add-request-retry",      // retryApprovedAddRequests: the hourly approved-add retry (v0.29.71, O17)
	"migrate-blocker-watch",  // db.watchBlockers: polls pg_stat_activity while serve's startup migrate runs (safego since v0.29.71, O6)
	"vuln-digest",            // runVulnDigest (single-flight since review round 5)
	"supply-chain-refresh",   // runSupplyChainRefresh (v0.29.61; single-flight off its own ticker)
	"matview-rebuild",        // rebuildMatviews
	"monitor-dashboard",      // the :5555 monitor's handlers read through the same store (one request at a time is the allowance)
	// The singleFlight periodic tasks (review round 4): each runs on its
	// OWN goroutine off a run-loop tick, so any number of them can hold a
	// connection at once, alongside the loop itself.
	"user-org-refresh",
	"user-org-demand-scan",
	"contributor-breadth",
	"activity-classification",
	"activity-history", // the sweep itself; its fan-out is activity-history-worker below
	"contributor-enrichment",
	"search-resolve",
	"gone-recheck",
	"affiliations-population",
}

// backgroundExtraConnections are the singletons of backgroundDBLoops that
// hold MORE than one connection at their busiest, with how many more.
// advisory-relinker: a link holds its repository's link lock on a session
// of its own for the whole link (db.HoldRepositoryLinkLock), its OSV reads
// included, while its statements run on another, so it holds two
// (B5R-2, review round 1 of 0.29.301: it was counted as one).
// advisory-sources: a load holds its source's lock on a session of its own
// for the whole load (db.HoldAdvisorySourceLock), idle across the fetch,
// which is minutes for the CVE list's archive, while its statements run on
// another, so it holds two as well (R3P-6, review round 3 over 0.29.303: it
// was counted as one, its second called brief). A scan's lock session is
// inside its collection slot's charge (perSlotConnections: the staged
// fan-out does not run during the scan).
var backgroundExtraConnections = map[string]int{
	"advisory-relinker": 1,
	"advisory-sources":  1,
}

// scancodeDBLoops are the scancode subsystem's singletons, counted only
// when this process runs scancode workers (review round 5): the
// dispatcher claims through the store alongside the runners; the lock
// check is a ticker that clears stale locks; the orphan monitor is
// charged once as the typical case (recovery spawns one per live orphan
// subprocess — a crash-recovery transient); the startup sweep is a
// one-shot charged because it overlaps the runners' own startup.
var scancodeDBLoops = []string{
	"scancode-dispatcher",
	"scancode-orphan-monitor",
	"scancode-lock-check",
	"scancode-startup-sweep",
}

// mailingListDBLoops and jiraDBLoops are those subsystems' singletons,
// counted only when the subsystem is enabled (review round 6: a disabled
// subsystem contributes nothing, the same rule as scancodeDBLoops).
var mailingListDBLoops = []string{
	"mailing-list-sender-resolve",  // goTracked: sender → contributor resolution
	"mailing-list-sender-backfill", // goTracked: the hourly keyset backfill
}

var jiraDBLoops = []string{
	"jira-drain", // goTracked: jira staging drain
}

// perWorkerLoops are the goroutine classes whose count comes from
// configuration; PoolDemand multiplies each by its configured width.
var perWorkerLoops = []string{
	"collection-job",          // one per worker slot, perSlotConnections each
	"job-heartbeat",           // counted inside perSlotConnections
	"long-jobs-watchdog",      // counted inside perSlotConnections
	"collect-issues",          // counted inside perSlotConnections (stagedFanOut)
	"collect-prs",             // counted inside perSlotConnections (stagedFanOut)
	"collect-messages",        // counted inside perSlotConnections (stagedFanOut)
	"pr-shard",                // fetches concurrently, writes under the PR phase's mutex: inside collect-prs
	"distribution-worker",     // DistributionTrackingWorkersOrDefault
	"distribution-runner",     // the same workers, as the distribution package labels them
	"distribution-dispatcher", // +1 alongside the runners (review round 5)
	"mailing-list-worker",     // MailingListWorkersOrDefault × systems
	"mailing-list-drain",      // processor workers × systems
	"jira-worker",             // JiraWorkersOrDefault
	"scancode-worker",         // the scheduler's label for the scancode runner set
	"scancode-runner",         // ScancodeWorkersOrDefault when scancode runs here
	"activity-history-worker", // ActivityHistoryConcurrencyValue at once, under its semaphore
	"breadth-fetcher",         // BreadthFetchConcurrencyOrDefault; each renames through the store (review round 5)
	// osv-detail-fetch: the advisory detail reads of a scan and of the
	// withdrawal check (collector.forEachOSVDetail, osvDetailWorkers at a
	// time). The check's workers write through the store (the not-found
	// record), ONE AT A TIME under its mutex, in place of the link's own
	// statements: one connection inside its caller's, a collection slot's
	// scan or the advisory-relinker's link. Listed as holding none until
	// review round 1 of 0.29.301 (B5R-4).
	"osv-detail-fetch",
}

// nonDBGoroutines carry a label but hold no pooled connection: they wait
// on a channel or a WaitGroup, feed an in-memory channel, or talk only to
// an external HTTP service. Classified so the registry test sees every
// label; never counted (review round 5).
var nonDBGoroutines = []string{
	"scancode-bookkeeping-wait",
	"background-pools-wait",
	"breadth-fetchers-wait",
	"breadth-feeder",
	"swept-command-wait", // waits for a subprocess and kills its group; no store (seen by the sweep since it reads safego.RecoverWith, 0.29.334)
}

// PoolDemand returns the peak number of pooled connections the scheduler
// can ask for at once, and the breakdown as log attributes (SR-10: the
// EFFECTIVE value with its derivation). workers is the slot count serve
// runs with; mailingListSystems is the size of the mailing-list catalog
// (mailinglist.LoadSystems). The wiring spawns a worker set per catalog
// system whose backend it supports, so the catalog size is a proxy for
// the spawned count; it holds because every catalog backend is supported,
// which TestEveryCatalogSystemHasABackend pins (review round 8).
func PoolDemand(cfg *config.Config, workers, mailingListSystems int) (int, []any) {
	c := cfg.Collection
	slots := workers * perSlotConnections
	dist := 0
	if c.DistributionTrackingEnabled {
		dist = c.DistributionTrackingWorkersOrDefault() + 1 // runners + the dispatcher
	}
	ml, mlDrain := 0, 0
	if c.MailingListEnabled {
		ml = c.MailingListWorkersOrDefault() * mailingListSystems
		if mailingListSystems > 0 {
			// The sender loops start only after at least one system's
			// worker set was spawned (mailinglist_wiring.go's `spawned == 0`
			// early return) — review round 7.
			ml += len(mailingListDBLoops)
		}
		// The drain loops are spawned PER SYSTEM too (mailinglist_wiring.go
		// clamps the count to at least one) — review round 4.
		mlDrain = max(1, c.MailingListProcessorWorkersOrDefault()) * mailingListSystems
	}
	jira := 0
	if c.JiraEnabled {
		jira = c.JiraWorkersOrDefault() + len(jiraDBLoops)
	}
	// The spawn site's own transform (scheduler.go): 0 disables scancode
	// on this process; anything else goes through ScancodeWorkersOrDefault
	// (review round 5 — a negative used to count 0 here and run 2 there).
	scancode := 0
	if c.ScancodeWorkers != 0 {
		scancode = c.ScancodeWorkersOrDefault() + len(scancodeDBLoops)
	}
	history := c.ActivityHistoryConcurrencyValue()
	breadth := c.BreadthFetchConcurrencyOrDefault()
	bg := len(backgroundDBLoops)
	for _, extra := range backgroundExtraConnections {
		bg += extra
	}
	demand := slots + dist + ml + mlDrain + jira + scancode + history + breadth + bg
	return demand, []any{
		"pool_demand", demand,
		"demand_collection_slots", slots,
		"demand_per_slot", perSlotConnections,
		"demand_distribution", dist,
		"demand_mailing_list", ml,
		"demand_mailing_list_drain", mlDrain,
		"demand_jira", jira,
		"demand_scancode", scancode,
		"demand_activity_history_workers", history,
		"demand_breadth_fetchers", breadth,
		"demand_background_loops", bg,
	}
}
