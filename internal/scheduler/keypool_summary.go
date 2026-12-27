// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// keyPoolSummaryInterval paces the per-key pool summary. Five minutes:
// GitHub's secondary-limit Retry-After is 60 s (300 s escalated), so a
// throttled key's rest is visible in at least one line, and the
// history sweep's cycle (~1–2 min) is sampled several times per hour
// without the summary becoming the log's dominant line.
const keyPoolSummaryInterval = 5 * time.Minute

// keyPoolSummaryHotKeys bounds the per-key detail on the INFO line to
// the busiest keys; the full per-key snapshot goes to Debug.
const keyPoolSummaryHotKeys = 5

// logKeyPoolSummary emits ONE INFO line describing the GitHub pool's
// admission state — the 2026-09-12 observability item. /rate_limit
// cannot report secondary limits (they are observable only by tripping
// them), and an aggregate remaining/alive pair cannot show skew; this
// line carries the pool-wide in-flight count, how many keys are
// resting on a secondary cooldown, the lifetime secondary-hit total,
// the remaining-budget spread across keys, and the busiest keys by
// in-flight count — enough to see concentration the moment it starts.
// Per-key rows at Debug for the operator who wants all 54.
func (s *Scheduler) logKeyPoolSummary() {
	// The summary below is the GitHub pool's. A sidelined GitLab key gets
	// its own recurring line (review round 2: it had the one ERROR at the
	// moment it happened and nothing after).
	s.logSidelinedGitLabKeys()
	if s.ghKeys == nil {
		return
	}
	keys, inflight := s.ghKeys.Snapshot()
	if len(keys) == 0 {
		return // logIdleGitHubTasks said so once at startup
	}
	now := time.Now()
	var (
		alive, resting, quarantined, lent    int
		secondaryHits                        int
		refusedCore, refusedGQL, refusedSrch int
		refusals                             int
		minCore, maxCore, totalCore          = -1, -1, 0
		minGQL, maxGQL, totalGQL             = -1, -1, 0
	)
	for _, k := range keys {
		// Lifetime counters include invalidated keys: skipping them first
		// made a "lifetime" total go down when a key was invalidated
		// (Copilot review on PR #209). The current-state gauges below stay
		// limited to live keys.
		secondaryHits += k.SecondaryHits
		refusals += k.Refusals
		if k.Invalid {
			continue
		}
		alive++
		lent += k.Lent
		if now.Before(k.SecondaryUntil) {
			resting++
		}
		if now.Before(k.QuarantineUntil) {
			quarantined++
		}
		if now.Before(k.CoreRefusedUntil) {
			refusedCore++
		}
		if now.Before(k.GraphQLRefusedUntil) {
			refusedGQL++
		}
		if now.Before(k.SearchRefusedUntil) {
			refusedSrch++
		}
		totalCore += k.Core
		totalGQL += k.GraphQL
		if minCore < 0 || k.Core < minCore {
			minCore = k.Core
		}
		if k.Core > maxCore {
			maxCore = k.Core
		}
		if minGQL < 0 || k.GraphQL < minGQL {
			minGQL = k.GraphQL
		}
		if k.GraphQL > maxGQL {
			maxGQL = k.GraphQL
		}
	}
	// Busiest keys by in-flight count (ties by fewest points remaining —
	// the key that would trip a limit first).
	sort.SliceStable(keys, func(i, j int) bool {
		if keys[i].Inflight != keys[j].Inflight {
			return keys[i].Inflight > keys[j].Inflight
		}
		return keys[i].GraphQL < keys[j].GraphQL
	})
	hot := make([]string, 0, keyPoolSummaryHotKeys)
	for _, k := range keys {
		if len(hot) == keyPoolSummaryHotKeys || k.Inflight == 0 {
			break
		}
		hot = append(hot, fmt.Sprintf("%s:%d", k.Hash, k.Inflight))
	}
	// 0.29.146: a sidelined key is reported in every summary, by where the
	// operator finds it, not only in the one ERROR at the moment it
	// happened. The key stays out until a restart, so the line repeats
	// until someone removes it.
	sidelined := make([]string, 0, len(keys)-alive)
	for _, k := range keys {
		if k.Invalid {
			sidelined = append(sidelined, k.Ref)
		}
	}
	s.logger.Info("key pool summary",
		"keys_alive", alive,
		"keys_sidelined", len(sidelined),
		"sidelined_keys", strings.Join(sidelined, "; "),
		"inflight", inflight,
		"resting_secondary", resting,
		"quarantined", quarantined,
		"lent_to_subprocesses", lent,
		"secondary_hits_lifetime", secondaryHits,
		// 2026-09-17: keys GitHub has refused (403/429 + Remaining: 0)
		// whose refusal still stands. The remaining_* numbers below are
		// the pool's TRACKED balances; on a production fleet they read >= 4,305 on
		// every key while one key was being refused thousands of times.
		"refused_core_now", refusedCore,
		"refused_graphql_now", refusedGQL,
		"refused_search_now", refusedSrch,
		"refusals_lifetime", refusals,
		"graphql_remaining_total", totalGQL,
		"graphql_remaining_min", minGQL,
		"graphql_remaining_max", maxGQL,
		"core_remaining_total", totalCore,
		"core_remaining_min", minCore,
		"core_remaining_max", maxCore,
		"hot_keys", strings.Join(hot, ","))
	if s.logger.Enabled(context.Background(), slog.LevelDebug) {
		for _, k := range keys {
			s.logger.Debug("key pool key",
				"token_hash", k.Hash, "key", k.Ref, "invalid", k.Invalid,
				"inflight", k.Inflight, "lent", k.Lent,
				"core", k.Core, "graphql", k.GraphQL,
				"secondary_hits", k.SecondaryHits,
				"secondary_until", k.SecondaryUntil,
				"core_refused_until", k.CoreRefusedUntil,
				"graphql_refused_until", k.GraphQLRefusedUntil,
				"search_refused_until", k.SearchRefusedUntil,
				"refusals", k.Refusals,
				"quarantine_until", k.QuarantineUntil,
				"core_reset_at", k.CoreResetAt, // Phase 0: the tracked windows
				"graphql_reset_at", k.GraphQLResetAt)
		}
	}
	logResetAgreement(s.logger, s.ghKeys.DrainResetAgreement())
}

// logResetAgreement writes the Phase 0 aggregate (worklist items 27/81,
// observation only): how responses' rate-limit resets compared with the
// window the pool tracked, per bucket, and — by name — the endpoints whose
// resets disagreed (earlier or later), the input item 28's tracking-model
// decision needs. Nothing when no response carried a reset.
//
// "earlier" and "later" are each split by distance from the tracked reset:
// near is within platform.ResetNearSpread of it (two readings of one window
// can differ that much), far is further (another window). The line carries
// that spread as near_within, so the counts can be read without the source.
// The two totals keep their names, and each disagreeing endpoint gains its
// far counts after the totals it always had: a reader of the old names still
// finds them.
func logResetAgreement(logger *slog.Logger, counts map[platform.ResetAgreementKey]platform.ResetAgreementCounts) {
	if len(counts) == 0 {
		return
	}
	totals := map[string]*platform.ResetAgreementCounts{}
	var disagree []string
	for k, c := range counts {
		t := totals[k.Bucket]
		if t == nil {
			t = &platform.ResetAgreementCounts{}
			totals[k.Bucket] = t
		}
		t.Earlier += c.Earlier
		t.EarlierFar += c.EarlierFar
		t.Equal += c.Equal
		t.Later += c.Later
		t.LaterFar += c.LaterFar
		t.Untracked += c.Untracked
		if c.Earlier > 0 || c.Later > 0 {
			disagree = append(disagree, fmt.Sprintf("%s %s earlier=%d later=%d earlier_far=%d later_far=%d",
				k.Bucket, k.Endpoint, c.Earlier, c.Later, c.EarlierFar, c.LaterFar))
		}
	}
	sort.Strings(disagree)
	args := []any{"interval", keyPoolSummaryInterval, "near_within", platform.ResetNearSpread}
	for _, b := range []string{"core", "graphql"} {
		if t := totals[b]; t != nil {
			args = append(args, slog.Group(b,
				"earlier", t.Earlier, "earlier_near", t.Earlier-t.EarlierFar, "earlier_far", t.EarlierFar,
				"equal", t.Equal,
				"later", t.Later, "later_near", t.Later-t.LaterFar, "later_far", t.LaterFar,
				"untracked", t.Untracked))
		}
	}
	args = append(args, "disagreeing_endpoints", strings.Join(disagree, "; "))
	logger.Info("key pool reset agreement", args...)
}

// logIdleGitHubTasks logs ONCE, at startup, what an empty GitHub key pool
// leaves idle (worklist items 40/21), instead of a WARN per tick from each
// ticker. Called from Run before the tickers start.
func (s *Scheduler) logIdleGitHubTasks() {
	if s.githubKeysAvailable() {
		return
	}
	s.logger.Warn("GitHub key pool has no usable key — GitHub-only background tasks stay idle: contributor breadth and enrichment, the activity sweeps, search-resolve and the sender resolver's API tail, org scans, the repository-metadata backfill's GitHub candidates, legally blocked repositories' block notices; distribution scans of GitHub repositories fail and sideline (snapshots kept)")
}

// logSidelinedGitLabKeys names the GitLab pool's sidelined keys, when there
// are any, at every summary tick: a sidelined key stays out until a
// restart, so the line repeats until someone removes the key.
func (s *Scheduler) logSidelinedGitLabKeys() {
	if s.glKeys == nil {
		return
	}
	keys, _ := s.glKeys.Snapshot()
	var sidelined []string
	for _, k := range keys {
		if k.Invalid {
			sidelined = append(sidelined, k.Ref)
		}
	}
	if len(sidelined) == 0 {
		return
	}
	s.logger.Warn("GitLab key pool: sidelined keys (out until a restart; remove or replace them)",
		"keys_sidelined", len(sidelined), "keys_total", len(keys),
		"sidelined_keys", strings.Join(sidelined, "; "))
}
