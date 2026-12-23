// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// APIKey is a platform API token with rate-limit tracking.
type APIKey struct {
	Token     string
	ResetAt   time.Time
	Remaining int
	Invalid   bool // sidelined for the life of the process (0.29.146: recordAuthFailureLocked); never handed out again

	// GraphQL has its OWN per-user budget (5,000 points/hr) entirely
	// separate from the core bucket. Tracked per key since 2026-09-01:
	// before that UpdateFromResponse DISCARDED graphql-resource headers,
	// so a key with a full core budget and zero graphql points looked
	// usable to every GraphQL checkout — the production pytorch incident
	// (36K "already exceeded for user ID" errors in 4 days; four monster
	// repos' multi-day PR-batch jobs each dying on one unretried hit).
	GraphQLRemaining int
	GraphQLResetAt   time.Time

	// authStrikes counts CONSECUTIVE 401 responses on this key. Any successful
	// response resets it to 0. A single 401 — common when GitHub's auth
	// backend has a transient hiccup and returns "Bad credentials" for a
	// perfectly valid token — must NOT disable the key. See recordAuthFailureLocked.
	authStrikes int
	// quarantineUntil is the wall-clock time before which this key is skipped
	// by GetKey. Set when authStrikes crosses maxAuthStrikes. The key recovers
	// automatically once the cooldown elapses — no operator action or process
	// restart required.
	quarantineUntil time.Time
	// quarantineCount is the lifetime number of times this key has been
	// quarantined. It drives the exponential cooldown and the escalation to
	// ERROR-level logging for a token that keeps failing (likely genuinely
	// revoked). It is NOT reset on success — a flaky token earns progressively
	// longer cooldowns.
	quarantineCount int

	// ── 0.29.146: which key this is, and whether it is dead ──────────
	// ref says where the operator finds this key: the worker_oauth row
	// (table, oauth_id, name) or the config file entry. Set once by
	// SetKeyRefs; every log line about the key carries it (Ref), because a
	// token hash alone does not say which row to delete.
	ref string
	// lastSuccess and lastAuthFailure are the times of this key's latest
	// 2xx and latest 401. Together they say whether the key worked cleanly
	// through a stretch of time, which is what makes it a witness to
	// another key's failures (cleanWitnessesLocked).
	lastSuccess     time.Time
	lastAuthFailure time.Time
	// quarantineStreak counts this key's quarantines since its last
	// success, and restStarted is when the latest of them began: the
	// stretch from there to the next quarantine is one rest and the retry
	// after it.
	quarantineStreak int
	restStarted      time.Time
	// failedRests counts the rests of the current streak after which the
	// key failed again while most of the pool's other keys worked cleanly.
	// At authSidelineFailedRests the key is sidelined (Invalid) for the
	// life of the process. See recordAuthFailureLocked.
	failedRests int

	// ── 2026-09-12 admission control ─────────────────────────────────
	// inflight is the number of requests currently holding a lease on
	// this key (Acquire..release). Bounded by KeyPool.maxInflightPerKey;
	// selection prefers the least-loaded key. Before this field existed
	// the same *APIKey could be handed to any number of concurrent callers
	// — the production analysis measured up to ~96% of 192 concurrent
	// history-sweep requests landing on ONE key, tripping GitHub's
	// per-key secondary limit 46,612 times in five days.
	inflight int
	// secondaryUntil is the wall-clock time before which this key is
	// resting after a 403 + Retry-After (GitHub's SECONDARY rate limit:
	// concurrency / points-per-minute / CPU). Distinct from quarantineUntil
	// (401s) and from Remaining/GraphQLRemaining = 0 (PRIMARY exhaustion)
	// so the three causes stay distinguishable in logs and in selection.
	// Pre-fix a secondary limit changed NO pool state: only the calling
	// goroutine slept, and every other goroutine kept being handed the
	// throttled key — the 179-rejections-in-one-second herd.
	secondaryUntil time.Time
	secondaryHits  int
	// refusedUntil / graphQLRefusedUntil (2026-09-17): GitHub REFUSED this
	// key for the bucket — 403 or 429 with X-RateLimit-Remaining: 0 and no
	// Retry-After — until the refusal's own reset second has passed
	// (refusalEnd). Header updates cannot lift it; only time can. Distinct
	// from Remaining/ResetAt because the
	// tracked window can disagree with the refusing one: on a production fleet the
	// window guard filed a refusal whose reset was EARLIER than the
	// tracked window as a stale response, the key kept a 4,310 balance,
	// and it was leased 4,388 times in seven minutes while 53 other keys
	// sat unused. spendable consults these, so every collector sharing the
	// pool routes around a refused key at once.
	refusedUntil        time.Time
	graphQLRefusedUntil time.Time
	// searchRefusedUntil: GitHub's search budget (30/min per user) is
	// refusal-only — the pool keeps no search balance, but a refused key
	// is benched for search so a search request rotates like any other
	// (review round 1: before this bucket a search refusal re-sent on the
	// same key ten times in ~1 ms).
	searchRefusedUntil time.Time
	refusals           int // lifetime refusals, one per refused response, for the pool summary
	// unifiedBudget: this key has been answered with GitLab's rate-limit
	// headers (unifiedBudgetHeaders), one small window for every request.
	// windowUnread (0.29.338): the tracked reset of such a key has passed
	// and no answer has said what it holds since. For GitHub a passed
	// reset IS a full key. For gitlab.com it is not: most answers name the
	// clock minute, and the counter ends up to a minute after it. While
	// this is set, selection leases the key to ONE request at a time, so
	// its answer reads the balance before anything else is sent. Any
	// answer clears it (UpdateFromResponse), one WITHOUT rate-limit headers
	// included: that answer read nothing, and the key is then leased as
	// full, as it was before this field. Keeping the key one-at-a-time
	// until headers come would serialise, for good, an instance that sends
	// them only on refusals. A reader that fails without an answer just
	// frees the slot for the next. A key the process has never had an
	// answer for is not known to be unified, so it gets no reader: the
	// first requests after a start go out together, up to the ceiling.
	unifiedBudget bool
	windowUnread  bool
	// hourLeases are the times this key was leased for a core request in
	// the last hour, oldest first, kept only by a pool with an hourly cap
	// (SetHourlyRequestCap; hourlyBlockedUntil drops the ones an hour old).
	hourLeases []time.Time
	// lent counts subprocesses currently borrowing this token via
	// LendTokens (scorecard). A subprocess cannot hold a Go lease, so its
	// use is ACCOUNTED rather than admitted: lending prefers the least-lent
	// keys and the count is visible in Snapshot, replacing the old
	// AllTokens bypass that handed every token to every subprocess
	// invisibly.
	lent int
}

// Resource is the rate-limit bucket a request spends from. GitHub keeps
// separate per-user budgets for REST ("core") and GraphQL; the pool
// tracks both per key and Acquire gates on the one the caller names.
type Resource int

const (
	// ResourceCore is the REST bucket (also GitLab's single unified budget).
	ResourceCore Resource = iota
	// ResourceGraphQL is GitHub's separate GraphQL point budget.
	ResourceGraphQL
	// ResourceSearch is GitHub's search budget (30 requests/min per user).
	// Refusal-only: see tracksBudget.
	ResourceSearch
)

func (r Resource) String() string {
	switch r {
	case ResourceGraphQL:
		return "graphql"
	case ResourceSearch:
		return "search"
	}
	return "core"
}

// tracksBudget reports whether the pool keeps a balance for r. Core and
// graphql do; search does not (its per-minute window turns over faster
// than a balance would help), so a key is spendable for search unless
// GitHub has refused it, and selection among search keys falls through to
// in-flight count and cursor order.
func (r Resource) tracksBudget() bool {
	return r != ResourceSearch
}

// KeyPool manages a set of API keys with round-robin rotation.
// Every key's rate limit is fully utilized (with a configurable buffer)
// before collection waits. This maximizes throughput when you have dozens
// of tokens at 400K+ repos.
type KeyPool struct {
	mu sync.Mutex
	// resetAgreement counts responses' resets against the tracked
	// windows, drained by the 5-minute summary (Phase 0). Recorded only
	// once RecordResetAgreement opted in (review round 1 F2: the GitLab
	// pool, which nothing drains, grew its map for the process lifetime).
	resetAgreement       map[ResetAgreementKey]ResetAgreementCounts
	recordResetAgreement bool
	keys                 []*APIKey
	rrIndex              int       // round-robin counter (core checkout)
	rrIndexGQL           int       // round-robin counter (graphql checkout — separate so the two dimensions don't skew each other)
	buffer               int       // stop using a key when remaining drops to this
	hourlyCap            int       // core leases a key may be given in 60 minutes; 0 = no cap (SetHourlyRequestCap)
	lastHourlyLoggedWake time.Time // the wake of the last hourlyCapWaitMsg logged (hourlyWakeIsNews)
	logger               *slog.Logger

	// ── v0.27.34 fleet-level API-outage circuit breaker ────────────
	// Every HTTPClient (REST + GraphQL) for a platform shares this
	// pool, so it is the one place that observes the platform's 5xx
	// behavior fleet-wide. consecutive5xx counts 5xx ATTEMPTS with no
	// intervening success; at APIOutageThreshold the breaker opens
	// (apiPauseUntil) and the scheduler stops CLAIMING new work —
	// in-flight jobs keep their own retry/backoff, and the moment any
	// of them gets a non-5xx response the breaker closes instantly.
	// Motivated by the 2026-07-21 GitHub incident: a 2-hour 502 storm
	// let dozens of workers each burn a ~5-minute retry budget against
	// a dead gateway (160 exhausted requests); per-request backoff can
	// never outlast an incident longer than its own budget.
	consecutive5xx int
	apiPauseUntil  time.Time
	apiTripped     bool // for transition-only logging

	// ── 2026-09-12 admission control ─────────────────────────────────
	// cond parks Acquire callers that cannot be admitted right now (a
	// ceiling is full, or every key is out of budget / resting); release
	// and every state change that could admit a waiter Broadcast it.
	cond *sync.Cond
	// inflight is the pool-wide count of leases currently held. Bounded by
	// maxInflight. Little's Law on the measured fleet: 54 keys x 5,000
	// points/hr = 75 points/sec, at ~341 ms per GraphQL query ≈ 26 in
	// flight saturates the ENTIRE budget — more concurrency cannot buy
	// throughput, only rejections. Production ran ~264.
	inflight int
	// authClock is a TEST seam for the 401 bookkeeping's notion of now
	// (the strikes, the rests, the witnesses); nil means time.Now.
	authClock func() time.Time

	maxInflight       int // 0 = unbounded
	maxInflightPerKey int // 0 = unbounded
	// foregroundReservePct is the share of each resource's pool-wide
	// budget that BACKGROUND callers (WithGraphQLBackgroundBudget) may
	// not spend into — the pool-level replacement for the old per-key
	// 500-point cliff (GraphQLBackgroundReserve). A per-key cliff SHRANK
	// the background-eligible set as keys depleted, concentrating the
	// whole sweep onto the few survivors (Bug A of the 2026-09-12
	// analysis); a pool-level line has no such edge. Foreground callers
	// are admitted while any budget remains.
	foregroundReservePct int
}

// Admission defaults — derived from the 2026-09-12 production
// measurements, not picked:
//
//   - DefaultMaxInflight 40: saturation is ~26 in flight (75 points/sec x
//     341 ms); 40 is 1.5x headroom for latency spikes and 2.5x under
//     GitHub's ~100-concurrent secondary ceiling. Since the binding limit
//     is per KEY (below), this global line is a backstop.
//   - DefaultMaxInflightPerKey 4: non-binding at 54 keys under a global
//     40 (~0.7 per key); it exists so concentration can never reach a
//     per-token limit however the pool is otherwise depleted. It also
//     bounds per-key points/minute by construction: 4 in flight at
//     >=120 ms latency is <= 2,000/min, GitHub's GraphQL secondary line.
//   - DefaultForegroundReservePct 25: collection measured at ~9% of
//     budget; x~3 safety. Background gets the rest and is self-limiting
//     (a 90-day cooldown leaves ~1,453 contributors/hr eligible once the
//     backlog clears).
const (
	DefaultMaxInflight          = 40
	DefaultMaxInflightPerKey    = 4
	DefaultForegroundReservePct = 25
)

// API-outage breaker tuning. Consecutive-without-success is the
// deliberate signal: during the measured 2026-07-21 storm 58% of
// retries still succeeded, and a brownout like that should keep
// grinding through per-request backoff — only a HARD outage (nothing
// succeeding across the whole fleet) should pause claims. At 25
// consecutive failed attempts (2–3 requests' full retry cycles, well
// past the breadth worker's per-contributor threshold of 20) a
// healthy-but-degraded API is statistically excluded. The pause is a
// probe window, not a sentence: claims resume after it elapses (and
// re-trip within a couple of probe jobs if the outage persists), and
// ANY success ends it immediately.
const (
	APIOutageThreshold = 25
	APIOutagePause     = 10 * time.Minute
)

// DefaultBuffer is the number of requests to reserve on each key as a safety
// margin. With concurrent workers, a small buffer prevents 403s from workers
// that checked out a key before the remaining count was updated.
const DefaultBuffer = 15

// graphQLPointsPerHour is GitHub's per-user GraphQL point budget — the
// refill value when a key's graphql window resets.
const graphQLPointsPerHour = 5000

// GraphQLBackgroundReserve (the per-key 500-point cliff, 2026-09-01 to
// 2026-09-12) was REMOVED in favour of the pool-level
// foregroundReservePct. It is not coming back: a per-key threshold is
// exactly what shrank the background-eligible set as keys depleted and
// funnelled 192 concurrent requests onto a handful of survivors (Bug A).
// Remove-don't-deprecate.

// graphQLDepletedProbe is the fallback window used when no usable reset
// is known: MarkBudgetExhausted's zeroed balance, a refusal without a
// future reset (markRefusedLocked), and the selection/reserve probe stamps. Short enough to re-probe within minutes, long enough not to
// thrash a genuinely-dead budget (the real window is at most an hour and
// the headers on the next successful checkout correct it).
const graphQLDepletedProbe = 5 * time.Minute

const (
	// maxAuthStrikes is the number of CONSECUTIVE 401 responses a key must
	// accumulate before it is quarantined. GitHub's auth backend intermittently
	// returns "Bad credentials" for valid tokens during incidents; requiring
	// several in a row (any success resets the count) prevents a transient
	// 401 wave from permanently killing the whole pool — the failure mode that
	// took a production deployment down repeatedly starting 2026-06-17.
	maxAuthStrikes = 3

	// authQuarantineBase and authQuarantineMax bound the exponential cooldown a
	// quarantined key sits out before GetKey hands it out again: base, 2×base,
	// 4×base, … capped at max. Short enough that a transient GitHub auth
	// incident self-heals within minutes; long enough that a genuinely revoked
	// token doesn't thrash.
	authQuarantineBase = 1 * time.Minute
	authQuarantineMax  = 30 * time.Minute

	// authQuarantineEscalate is the quarantine count at which logging escalates
	// from WARN (transient incident, will recover) to ERROR (this token has
	// failed auth this many times — probably actually revoked; operator should
	// verify it).
	authQuarantineEscalate = 5

	// authSidelineFailedRests is the number of rests a key must come back
	// from and fail again, with no success of its own between them, each
	// while most of the pool's other keys worked cleanly, before it is
	// sidelined until the process restarts (operator decision, 2026-11-13:
	// a revoked token on the fleet was rested and retried 37 times in 16
	// hours). The rests need not be consecutive: one during which the
	// other keys were not clean neither counts nor clears the count; only
	// the key's own success clears it. It is the escalation count on purpose: the point at which the
	// log has always said "probably actually revoked" is the point at which
	// the pool now acts on it. Five failed rests are the rests of the
	// first five quarantines, 1+2+4+8+16 = 31 minutes at the cooldowns
	// above for a key never quarantined before, longer for one that was.
	authSidelineFailedRests = authQuarantineEscalate
)

// keyRefUnknown is Ref's answer for a key nobody described (a pool built
// by a test, or by a caller that has only tokens).
const keyRefUnknown = "unidentified (no reference was given for this key; match the token_hash)"

// Ref says where the operator finds this key: the worker_oauth row or the
// config file entry (SetKeyRefs). Never the token.
func (k *APIKey) Ref() string {
	if k.ref == "" {
		return keyRefUnknown
	}
	return k.ref
}

// SetKeyRefs records, per token, where each key of the pool comes from.
// Called once, right after the pool is built (loadKeys); a token the pool
// does not hold is ignored.
func (kp *KeyPool) SetKeyRefs(refs map[string]string) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	for _, k := range kp.keys {
		if ref, ok := refs[k.Token]; ok {
			k.ref = ref
		}
	}
}

// NewKeyPool creates a pool from a list of API tokens.
func NewKeyPool(tokens []string, logger *slog.Logger) *KeyPool {
	return NewKeyPoolWithBuffer(tokens, DefaultBuffer, logger)
}

// NewKeyPoolWithBuffer creates a pool with a custom rate-limit buffer.
func NewKeyPoolWithBuffer(tokens []string, buffer int, logger *slog.Logger) *KeyPool {
	// One key per token, the first listing kept (review of PR #261,
	// 2026-11-17). loadKeys appends worker_oauth's tokens to the config
	// file's, and a token in both was two keys: two budgets tracked for the
	// forge's one, twice the per-key in-flight ceiling, and the token its
	// own witness in recordAuthFailureLocked (a dead token listed twice
	// beside one working key was never sidelined; a working one listed
	// twice counted as two clean witnesses).
	keys := make([]*APIKey, 0, len(tokens))
	seen := make(map[string]bool, len(tokens))
	var dupHashes []string
	for _, t := range tokens {
		if seen[t] {
			if h := TokenHash(t); !slices.Contains(dupHashes, h) {
				dupHashes = append(dupHashes, h)
			}
			continue
		}
		seen[t] = true
		keys = append(keys, &APIKey{Token: t, Remaining: 5000, GraphQLRemaining: graphQLPointsPerHour})
	}
	if dup := len(tokens) - len(keys); dup > 0 && logger != nil {
		logger.Warn("duplicate API keys ignored: a token listed more than once (in the config file, in worker_oauth, or in both) is one key",
			"duplicates", dup, "keys", len(keys), "token_hashes", strings.Join(dupHashes, ","))
	}
	if buffer < 1 {
		buffer = DefaultBuffer
	}
	kp := &KeyPool{
		keys:                 keys,
		buffer:               buffer,
		logger:               logger,
		maxInflight:          DefaultMaxInflight,
		maxInflightPerKey:    DefaultMaxInflightPerKey,
		foregroundReservePct: DefaultForegroundReservePct,
	}
	kp.cond = sync.NewCond(&kp.mu)
	return kp
}

// SetAdmission overrides the admission ceilings. 0 for either in-flight
// ceiling means unbounded; 0 for the reserve means no foreground
// reservation. The constructor installs the derived defaults; this exists
// for the config wiring (cmd/aveloxis) and for tests that isolate one
// dimension. Wakes waiters so a raised ceiling admits immediately.
func (kp *KeyPool) SetAdmission(maxInflight, maxInflightPerKey, foregroundReservePct int) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	kp.maxInflight = maxInflight
	kp.maxInflightPerKey = maxInflightPerKey
	kp.foregroundReservePct = foregroundReservePct
	kp.cond.Broadcast()
}

// admissionVerdict is what selectLocked concluded about the pool right
// now, which decides how Acquire waits.
type admissionVerdict int

const (
	verdictAdmit          admissionVerdict = iota // a key was chosen
	verdictSlotsFull                              // budget exists but every admissible key (or the pool) is at its in-flight ceiling — wait for a release, never fast-fail
	verdictBudgetBlocked                          // nothing has budget / everything is resting or quarantined — wait for the earliest reset, or fast-fail
	verdictReserveBlocked                         // some usable key is spendable but the usable total is at or below the foreground reserve — background waits for a window reset or a rest expiry, or fast-fails
)

// Acquire is the ONLY way to obtain a key. It admits the caller against
// every constraint the pool knows — per-key primary budget for the named
// resource, per-key secondary cooldown, 401 quarantine, the per-key and
// pool-wide in-flight ceilings, and (for background callers) the
// foreground budget reservation — then leases the least-loaded eligible
// key. The returned release MUST be deferred by the caller; it is
// idempotent.
//
// Class comes from the context: WithGraphQLBackgroundBudget marks a
// background sweep (only meaningful for ResourceGraphQL); WithGraphQLFastFail
// makes a BUDGET block return ErrGraphQLBudgetExhausted instead of waiting.
// A fast-fail caller still waits on a full in-flight ceiling: fast-fail
// means "my budget is spent — my subdivision is the retry", and a
// momentarily full gate is not that (turning it into an error would make
// subdividing callers halve healthy batches under ordinary contention).
//
// Selection: among eligible keys, minimum in-flight, then maximum
// remaining budget, then the round-robin cursor (graphql has its own; core
// and search share one — search keeps no balance, so its ties fall to it). That is
// what spreads load across all keys instead of funnelling it onto the
// first eligible key after a shared cursor (Bug B of the 2026-09-12
// analysis).
func (kp *KeyPool) Acquire(ctx context.Context, res Resource) (*APIKey, func(), error) {
	background := res == ResourceGraphQL && graphqlBackgroundBudgetEnabled(ctx)
	fastFail := res == ResourceGraphQL && graphqlFastFailEnabled(ctx)

	kp.mu.Lock()
	defer kp.mu.Unlock()

	var lastLoggedWake time.Time
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if len(kp.keys) == 0 {
			return nil, nil, fmt.Errorf("%w — add keys via 'aveloxis add-key' or the database", ErrNoKeys)
		}
		now := time.Now()
		kp.refillLocked(now, res)

		key, verdict, wake, allInvalid := kp.selectLocked(now, res, background)
		switch verdict {
		case verdictAdmit:
			key.inflight++
			kp.inflight++
			if res == ResourceGraphQL {
				// Copilot round 8 on PR #193: RESERVE the query's cost at
				// checkout so concurrent callers cannot all observe the same
				// pre-request balance and collectively spend through the
				// reserve. One point is the measured cost of a history
				// window query (v0.27.58); the response's absolute header
				// overwrites it within one round-trip (UpdateFromResponse).
				key.GraphQLRemaining--
			}
			if res == ResourceCore && kp.hourlyCap > 0 {
				key.hourLeases = append(key.hourLeases, now)
			}
			return key, kp.releaseFunc(key), nil

		case verdictSlotsFull:
			// Budget exists somewhere; only the in-flight ceilings are
			// full. A release will Broadcast — no timer, no fast-fail.
			kp.waitLocked(ctx, time.Time{})

		case verdictBudgetBlocked, verdictReserveBlocked:
			if allInvalid {
				// Not reachable through the 401 path: it sidelines a key
				// only while most other keys work, so the last working
				// key always stays (TestThePoolNeverEmpties). Kept for
				// InvalidateKey, which only tests call.
				return nil, nil, fmt.Errorf("%w: all API keys have been invalidated (bad credentials) — check your tokens", ErrAllKeysInvalidated)
			}
			if fastFail {
				return nil, nil, ErrGraphQLBudgetExhausted
			}
			if wake.IsZero() {
				wake = now.Add(graphQLDepletedProbe)
			}
			// Log once per distinct wake, not once per spurious wakeup: a
			// Broadcast wakes every parked waiter and each re-evaluates.
			if !wake.Equal(lastLoggedWake) {
				lastLoggedWake = wake
				// The exhaustion lines are ops-grepped as "every key is dry";
				// a reserve block is the opposite state (keys hold budget,
				// background is being paced), so it says so in its own words.
				// Three states, three ops-grepped texts: every usable key is
				// DRY ("exhausted"), every key is RESTING on a limit or a
				// quarantine while holding budget ("unavailable"), or usable
				// keys hold budget below the reserve line ("paced"). The
				// exhausted line is chosen only when some key is usable and
				// still nothing was admissible — i.e. the usable keys are
				// dry — never for an all-resting pool with full windows (L10
				// pass 2, finding 2).
				usable, spendable, total, line := kp.reserveStateLocked(time.Now(), res)
				msg := "all API keys unavailable (rate-limited or quarantined), waiting"
				// The hourly line is for a wait that IS the hourly cap's: the
				// wake being waited for is some key's hour hold ending. A key
				// at the edge of its count is hour-held at the end of every
				// burst while the wait is for the minute's reset; that is the
				// line above.
				atHourlyCap, hourly := 0, false
				if res == ResourceCore {
					for _, k := range kp.keys {
						if until := kp.hourlyBlockedUntil(k, now); !k.Invalid && !until.IsZero() {
							atHourlyCap++
							hourly = hourly || until.Equal(wake)
						}
					}
				}
				switch {
				case hourly:
					msg = hourlyCapWaitMsg
				case verdict == verdictReserveBlocked:
					msg = "GraphQL background sweep paced by the foreground reserve, waiting for the reserve to clear"
				case res == ResourceGraphQL && usable > 0:
					msg = "all API keys exhausted for GraphQL, waiting for window reset"
				}
				attrs := []any{
					"keys", len(kp.keys), "buffer", kp.buffer, "background", background,
					"reserve_pct", kp.foregroundReservePct,
					"until", wake.Format(time.RFC3339), "wait", time.Until(wake).Truncate(time.Second)}
				if kp.hourlyCap > 0 {
					attrs = append(attrs, "hourly_cap", kp.hourlyCap, "keys_at_hourly_cap", atHourlyCap)
				}
				if verdict == verdictReserveBlocked {
					attrs = append(attrs, "usable_keys", usable, "spendable_keys", spendable, "usable_total", total, "reserve_line", line)
				}
				// Under the sliding count every aged-out lease is a new wake,
				// for every waiter, so "once per distinct wake" does not bound
				// the hourly line. It is logged when the wake is
				// hourlyCapWaitLogEvery or more from the last one logged for
				// the pool: a wait that has grown is always said (the line is
				// all an operator gets while callers are parked), and the
				// small steps of leases ageing out one by one are not.
				if !hourly || kp.hourlyWakeIsNews(wake) {
					kp.logger.Info(msg, attrs...)
				}
			}
			// Jitter the wake so a fleet of waiters does not stampede the
			// reset instant (the pre-existing 1-3 s spread).
			kp.waitLocked(ctx, wake.Add(time.Duration(rand.IntN(3)+1)*time.Second))
		}
	}
}

// refillLocked restores keys whose window for res has reset. Caller holds kp.mu.
//
// A passed reset is authoritative for EVERY key, whatever its remaining
// balance: GitHub has already refilled it. The first draft refilled only
// keys at or below the buffer (the shape the retired GetGraphQLKey had,
// where the refill guard and the per-key cliff agreed), and that left a
// hole under the POOL-level reserve: with every key holding, say, 1,250
// points the sweep is reserve-blocked, no key is at the buffer, nothing
// refills when the windows roll, and the total stays stale until a
// foreground response happens to refresh a header — on a quiet fleet,
// never (review round on the 2026-09-12 change). After a real header
// refresh the reset is in the future, so the balance guard was never
// load-bearing for a live key; the probe stamp (below buffer, no header
// reset known) refills exactly as before.
func (kp *KeyPool) refillLocked(now time.Time, res Resource) {
	for _, k := range kp.keys {
		if k.Invalid {
			continue
		}
		switch res {
		case ResourceGraphQL:
			if !k.GraphQLResetAt.IsZero() && now.After(k.GraphQLResetAt) {
				k.GraphQLRemaining = graphQLPointsPerHour
				k.GraphQLResetAt = time.Time{}
			}
		case ResourceSearch:
			// No balance is tracked for search: nothing to refill.
		default:
			if !k.ResetAt.IsZero() && now.After(k.ResetAt) {
				k.Remaining = 5000
				k.ResetAt = time.Time{}
				// "Refilled" is GitHub's meaning. A GitLab key is only
				// due to be read (windowUnread, see the field).
				k.windowUnread = k.unifiedBudget
			}
		}
	}
}

// remaining is the tracked balance for res; 0 for search, whose balance
// is not tracked (callers gate on tracksBudget first).
func (k *APIKey) remaining(res Resource) int {
	switch res {
	case ResourceGraphQL:
		return k.GraphQLRemaining
	case ResourceSearch:
		return 0
	}
	return k.Remaining
}

// resetAt is the tracked window reset for res; zero for search.
func (k *APIKey) resetAt(res Resource) time.Time {
	switch res {
	case ResourceGraphQL:
		return k.GraphQLResetAt
	case ResourceSearch:
		return time.Time{}
	}
	return k.ResetAt
}

func (k *APIKey) refusedUntilFor(res Resource) time.Time {
	switch res {
	case ResourceGraphQL:
		return k.graphQLRefusedUntil
	case ResourceSearch:
		return k.searchRefusedUntil
	}
	return k.refusedUntil
}

// refusedAt reports whether GitHub's last refusal of k for res still
// stands at now.
func (k *APIKey) refusedAt(now time.Time, res Resource) bool {
	return now.Before(k.refusedUntilFor(res))
}

// selectLocked evaluates the pool for one Acquire attempt. Caller holds
// kp.mu. Returns the chosen key on verdictAdmit; on verdictBudgetBlocked
// the earliest instant any key could become eligible (zero if unknown —
// the caller stamps the probe window). allInvalid is true only when every
// key is sidelined (Invalid).
func (kp *KeyPool) selectLocked(now time.Time, res Resource, background bool) (*APIKey, admissionVerdict, time.Time, bool) {
	// Pool-level foreground reservation: background is admitted only
	// while the resource's usable total is ABOVE reservePct% of capacity
	// (at or below the line blocks). Capacity is the per-key window
	// budget x usable keys. "Usable" excludes keys resting on a
	// secondary limit or a 401 quarantine: their budget is not
	// spendable now, so counting it would admit a sweep that then
	// drains the keys that ARE usable past the line's intent (review
	// round on the 2026-09-12 change).
	if background && kp.foregroundReservePct > 0 {
		usable, spendable, total, line := kp.reserveStateLocked(now, res)
		// With ZERO usable keys the line is 0 and "0 <= 0" would read as
		// reserve pacing. That state is BUDGET-blocked (every key rests or
		// is dry): selection below computes the right verdict and wake —
		// the earliest rest/quarantine expiry, which is minutes, not the
		// window reset, which is up to an hour (L10 pass on the
		// review-round fixes: an all-resting pool logged "paced by the
		// foreground reserve … wait=49m59s").
		// A reserve block is "some usable key holds SPENDABLE budget, but
		// the total is below the line". Spendability is PER KEY: no usable
		// key above the buffer is exhaustion, not pacing, and falls through
		// to selection (verdictBudgetBlocked, the probe stamp, the
		// ops-grepped "exhausted" text for every caller class — the history
		// sweep is a background caller and must log the incident line).
		// The pass-3 draft tested the SUM against usable*buffer, which let
		// one key holding the window's last points serve a background
		// sweep below the line while its siblings were dry (L10 pass 4).
		if usable > 0 && spendable > 0 && total <= line {
			// A release cannot lift the total; a window reset can, and so
			// can a resting key rejoining the usable set.
			return nil, verdictReserveBlocked, kp.earliestReserveWakeLocked(now, res), false
		}
	}

	var (
		best         *APIKey
		bestIdx      = -1
		budgetSeen   bool // some key has budget and is not resting/quarantined
		allInvalid   = true
		cursor       = kp.rrIndex
		earliestWake time.Time
	)
	if res == ResourceGraphQL {
		cursor = kp.rrIndexGQL
	}
	n := len(kp.keys)
	for i := 0; i < n; i++ {
		idx := (cursor + i) % n // walk from the cursor so ties keep rotating
		k := kp.keys[idx]
		if k.Invalid {
			continue
		}
		allInvalid = false
		resting := k.restingAt(now)
		if resting || !kp.spendable(k, res, now) {
			// Not eligible now; remember when it might be. Each cause that
			// applies pushes the wake later: the key is eligible only once
			// all of them have cleared.
			var wake time.Time
			if res.tracksBudget() && k.remaining(res) <= kp.buffer {
				wake = k.resetAt(res)
				if wake.IsZero() {
					// Below buffer with no known reset (headers never carried
					// one): stamp the probe window so the refill guard can fire
					// (Copilot round 22 on PR #193).
					wake = now.Add(graphQLDepletedProbe)
					if res == ResourceGraphQL {
						k.GraphQLResetAt = wake
					} else {
						k.ResetAt = wake
					}
				}
			}
			if refused := k.refusedUntilFor(res); refused.After(wake) {
				wake = refused
			}
			if res == ResourceCore {
				if hour := kp.hourlyBlockedUntil(k, now); hour.After(wake) {
					wake = hour
				}
			}
			if k.quarantineUntil.After(wake) {
				wake = k.quarantineUntil
			}
			if k.secondaryUntil.After(wake) {
				wake = k.secondaryUntil
			}
			if !wake.IsZero() && (earliestWake.IsZero() || wake.Before(earliestWake)) {
				earliestWake = wake
			}
			continue
		}
		budgetSeen = true
		if kp.maxInflightPerKey > 0 && k.inflight >= kp.maxInflightPerKey {
			continue
		}
		if k.windowUnread && k.inflight > 0 {
			continue // a request is out on it (its reader, or one from before the reset); the release wakes the waiters
		}
		// Least in-flight, then most remaining, then cursor order (first seen).
		if best == nil ||
			k.inflight < best.inflight ||
			(k.inflight == best.inflight && k.remaining(res) > best.remaining(res)) {
			best, bestIdx = k, idx
		}
	}
	if best == nil {
		if budgetSeen {
			return nil, verdictSlotsFull, time.Time{}, false
		}
		return nil, verdictBudgetBlocked, earliestWake, allInvalid
	}
	if kp.maxInflight > 0 && kp.inflight >= kp.maxInflight {
		return nil, verdictSlotsFull, time.Time{}, false
	}
	next := (bestIdx + 1) % n
	if res == ResourceGraphQL {
		kp.rrIndexGQL = next
	} else {
		kp.rrIndex = next
	}
	return best, verdictAdmit, time.Time{}, false
}

// earliestResetLocked is the soonest window reset among alive keys for
// res (zero if none is known). Caller holds kp.mu.
func (kp *KeyPool) earliestResetLocked(now time.Time, res Resource) time.Time {
	var earliest time.Time
	for _, k := range kp.keys {
		if k.Invalid {
			continue
		}
		r := k.resetAt(res)
		if r.IsZero() || !r.After(now) {
			continue
		}
		if earliest.IsZero() || r.Before(earliest) {
			earliest = r
		}
	}
	return earliest
}

// earliestReserveWakeLocked is the soonest instant a reserve block could
// clear: the earliest window reset (the total refills) or the earliest
// rest/quarantine expiry (a key rejoins the usable set, lifting both the
// total and the line). Zero if neither is known. Caller holds kp.mu.
func (kp *KeyPool) earliestReserveWakeLocked(now time.Time, res Resource) time.Time {
	wake := kp.earliestResetLocked(now, res)
	for _, k := range kp.keys {
		if k.Invalid {
			continue
		}
		// A resting key rejoins the usable set when its rest ends; a
		// refused key's budget rejoins the total when its refusal ends.
		for _, until := range []time.Time{k.quarantineUntil, k.secondaryUntil, k.refusedUntilFor(res)} {
			if until.After(now) && (wake.IsZero() || until.Before(wake)) {
				wake = until
			}
		}
	}
	if wake.IsZero() {
		// No key knows its reset and none is resting: a usable key with an
		// UNKNOWN reset is holding the sweep at the line (the round-22
		// Remaining-only-header shape, one branch up). Selection never
		// stamps such a key because it would ADMIT it; the reserve branch
		// must, or refillLocked can never refill it and the sweep re-logs
		// every probe window until a foreground response happens to
		// carry a reset (L10 pass 2, finding 1).
		wake = now.Add(graphQLDepletedProbe)
		for _, k := range kp.keys {
			if !res.tracksBudget() || !k.usableAt(now) || !k.resetAt(res).IsZero() {
				continue
			}
			if res == ResourceGraphQL {
				k.GraphQLResetAt = wake
			} else {
				k.ResetAt = wake
			}
		}
	}
	return wake
}

// reserveStateLocked is the ONE spelling of the foreground-reserve
// arithmetic (SR-17): the keys background could use right now, how many
// of those hold spendable budget (above the buffer — the same per-key
// test selection applies), their remaining total for res, and the line
// that total must stay above. Caller holds kp.mu.
func (kp *KeyPool) reserveStateLocked(now time.Time, res Resource) (usable, spendable, total, line int) {
	for _, k := range kp.keys {
		if !k.usableAt(now) {
			continue
		}
		usable++
		if kp.spendable(k, res, now) {
			spendable++
		}
		// A refused key's tracked balance is not budget: GitHub has said
		// it holds none until the refusal's reset.
		if !k.refusedAt(now, res) {
			total += k.remaining(res)
		}
	}
	perKey := 5000
	if res == ResourceGraphQL {
		perKey = graphQLPointsPerHour
	}
	line = usable * perKey * kp.foregroundReservePct / 100
	return usable, spendable, total, line
}

// spendable is the ONE per-key budget test (SR-17): a key can be handed
// out for res only while its remaining balance is above the buffer AND
// GitHub's last refusal of it for res has expired.
func (kp *KeyPool) spendable(k *APIKey, res Resource, now time.Time) bool {
	if res.tracksBudget() && k.remaining(res) <= kp.buffer {
		return false
	}
	if res == ResourceCore && !kp.hourlyBlockedUntil(k, now).IsZero() {
		return false
	}
	return !k.refusedAt(now, res)
}

// restingAt reports whether k is sitting out a 401 quarantine or a
// secondary-limit cooldown at now — the ONE spelling selection, the
// reserve and usableLocked all consult (SR-17).
func (k *APIKey) restingAt(now time.Time) bool {
	return now.Before(k.quarantineUntil) || now.Before(k.secondaryUntil)
}

// usableAt reports whether background or foreground could be handed k at
// now, ignoring budget: not permanently invalid and not resting.
func (k *APIKey) usableAt(now time.Time) bool {
	return !k.Invalid && !k.restingAt(now)
}

// waitLocked parks the caller on kp.cond until a Broadcast, until `until`
// passes (when non-zero), or until ctx is done. Caller holds kp.mu; the
// lock is released while parked and re-held on return, and the caller
// re-evaluates the pool (spurious wakeups are expected and harmless).
func (kp *KeyPool) waitLocked(ctx context.Context, until time.Time) {
	done := make(chan struct{})
	go func() {
		var tc <-chan time.Time
		if !until.IsZero() {
			d := time.Until(until)
			if d < 0 {
				d = 0
			}
			tm := time.NewTimer(d)
			defer tm.Stop()
			tc = tm.C
		}
		select {
		case <-ctx.Done():
		case <-tc:
		case <-done:
			return
		}
		kp.mu.Lock()
		kp.cond.Broadcast()
		kp.mu.Unlock()
	}()
	kp.cond.Wait()
	close(done)
}

// leaseReleaseObserver is a TEST seam: when non-nil, releaseFunc calls
// it with the key under kp.mu, before the in-flight counters drop and
// the Broadcast wakes waiters — the exact state a woken waiter's
// selection will read. Nil in production (pinned by the tests that set
// it).
var leaseReleaseObserver func(key *APIKey)

// releaseFunc returns the idempotent lease release for key.
func (kp *KeyPool) releaseFunc(key *APIKey) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			kp.mu.Lock()
			if leaseReleaseObserver != nil {
				leaseReleaseObserver(key)
			}
			key.inflight--
			kp.inflight--
			kp.cond.Broadcast()
			kp.mu.Unlock()
		})
	}
}

// MarkSecondaryLimited rests key for retryAfter after a 403 + Retry-After
// (GitHub's secondary rate limit). The pool's other keys keep serving —
// that is the whole point: a throttled key sits out its Retry-After
// while a healthy one carries the next request, instead of every
// concurrent caller being handed the throttled key and each earning its
// own 403 and its own 60-second sleep. Budget and auth state are NOT
// touched; the three causes stay distinguishable.
func (kp *KeyPool) MarkSecondaryLimited(key *APIKey, retryAfter time.Duration) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	kp.markSecondaryLimitedLocked(key, retryAfter)
}

// markSecondaryLimitedLocked is MarkSecondaryLimited under kp.mu —
// shared with UpdateFromResponse so the rest is applied in the same
// critical section as the budget headers.
func (kp *KeyPool) markSecondaryLimitedLocked(key *APIKey, retryAfter time.Duration) {
	if retryAfter <= 0 {
		retryAfter = time.Second
	}
	until := time.Now().Add(retryAfter)
	if until.After(key.secondaryUntil) {
		key.secondaryUntil = until
	}
	key.secondaryHits++
	// Debug, not Info: the client that tripped the limit already logs the
	// event with token_hash, and the 5-minute pool summary carries the
	// lifetime hit count — an Info here doubled the log volume in exactly
	// the storm this cooldown exists to end.
	kp.logger.Debug("API key secondary-rate-limited — resting it for Retry-After",
		"token_hash", TokenHash(key.Token), "key", key.Ref(), "retry_after", retryAfter,
		"lifetime_hits", key.secondaryHits, "inflight_on_key", key.inflight)
}

// UpdateFromResponse reads rate-limit headers and updates the key's state.
// Works for both GitHub (X-RateLimit-*) and GitLab (RateLimit-*).
//
// GitHub returns an X-RateLimit-Resource header ("core", "search", "graphql")
// indicating which rate-limit bucket the response counts against. The search
// API has a separate 30 req/min limit — we must not let a search response's
// low "remaining" value overwrite the core bucket's count, which would cause
// the key pool to unnecessarily rotate keys.
//
// It returns what the pool tracked for the answer's budget BEFORE the answer
// changed anything (TrackedBudget), for the refusal log lines. Nothing in the
// pool reads it.
func (kp *KeyPool) UpdateFromResponse(key *APIKey, resp *http.Response) TrackedBudget {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	return kp.updateFromResponseLocked(key, resp, time.Now())
}

// updateFromResponseLocked is UpdateFromResponse at the instant now, which
// every budget and refusal rule below is judged against. Production passes
// time.Now(); a test passes its own clock, as it does to selectLocked and
// refillLocked. The 401 bookkeeping keeps its own clock (authNow) and a
// secondary-limit rest is timed from the real clock. Caller holds kp.mu.
func (kp *KeyPool) updateFromResponseLocked(key *APIKey, resp *http.Response, now time.Time) TrackedBudget {
	// A successful (2xx) response proves the token is valid, so clear any
	// accumulated 401 strikes before the resource early-return below — this is
	// what keeps a transient 401 here and there from ever reaching the
	// quarantine threshold. Done for every resource bucket (core/search/graphql).
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		key.authStrikes = 0
		// The token works: whatever its 401s were, they were not a dead
		// key. The time is what lets another key's failures be told from
		// a forge-wide auth incident (recordAuthFailureLocked).
		key.lastSuccess = kp.authNow()
		key.quarantineStreak = 0
		key.failedRests = 0
		// v0.27.34: any success closes the API-outage breaker instantly.
		if kp.apiTripped {
			kp.logger.Info("API-outage circuit breaker: recovered — resuming collection claims",
				"consecutive_5xx_at_recovery", kp.consecutive5xx)
		}
		kp.consecutive5xx = 0
		kp.apiPauseUntil = time.Time{}
		kp.apiTripped = false
	}

	// Route the update by rate-limit RESOURCE. Core (or unknown — GitLab
	// sends no resource header) updates the core bucket; graphql updates
	// the key's SEPARATE graphql bucket (2026-09-01: discarding these was
	// the pytorch root cause — the pool was graphql-blind and kept handing
	// graphql-dead keys to GraphQL work). Search responses never update a
	// BALANCE: applying search's 30/min "remaining" to either bucket would
	// starve collection prematurely. A search REFUSAL benches the key for
	// search only (ResourceSearch, refusal-only — review round 1 on
	// v0.29.55), below.
	resource := resp.Header.Get("X-RateLimit-Resource")

	// GitHub: X-RateLimit-Remaining, X-RateLimit-Reset
	// GitLab: RateLimit-Remaining, RateLimit-Reset
	remaining := firstHeader(resp, "X-RateLimit-Remaining", "RateLimit-Remaining")
	reset := firstHeader(resp, "X-RateLimit-Reset", "RateLimit-Reset")

	refused := isPrimaryRefusal(resp)
	// before is read ahead of the window guard and the refusal: both change
	// what it reports.
	var before TrackedBudget
	switch resource {
	case "", "core":
		before = key.trackedBudget(ResourceCore)
		if unifiedBudgetHeaders(resp) {
			key.unifiedBudget = true
		}
		key.windowUnread = false                                // an answer ends the reading, with or without headers (see the field)
		kp.noteResetAgreement("core", key.ResetAt, resp, reset) // before the guard moves the window
		windowedBudgetUpdate(&key.Remaining, &key.ResetAt, remaining, reset, unifiedBudgetHeaders(resp), now)
		if refused {
			kp.markRefusedLocked(key, ResourceCore, reset, now, true)
		}
	case "graphql":
		before = key.trackedBudget(ResourceGraphQL)
		kp.noteResetAgreement("graphql", key.GraphQLResetAt, resp, reset)
		windowedBudgetUpdate(&key.GraphQLRemaining, &key.GraphQLResetAt, remaining, reset, false, now)
		if refused {
			kp.markRefusedLocked(key, ResourceGraphQL, reset, now, true)
		}
	case "search":
		// No balance is tracked (tracksBudget), but a refusal benches the
		// key for search so the request rotates.
		if refused {
			kp.markRefusedLocked(key, ResourceSearch, reset, now, true)
		}
	default:
		// Other resources (code_search, dependency_sbom, …) are untracked,
		// refusals included: the pool has no bucket to route around, and
		// the REST client waits for such a refusal's reset instead.
	}

	// Copilot review on PR #203: the SECONDARY-limit state rides the same
	// call as the primary budget, so both are applied while the caller
	// still holds the lease (the clients release right after this
	// returns). Pre-fix the clients released first and marked the rest
	// in their 403/429 branches afterwards, and a waiter woken by the
	// release could reacquire the just-throttled key in that gap. A 429
	// is a throttle by definition; a 403 is one only with Retry-After
	// (without it, it is a permission error — ErrForbidden). Secondary
	// limits are per token across resources, so a search 403 rests the
	// key too. This is the one place the rest is recorded from a
	// response's HEADERS; the clients' branches keep only their logging
	// and pacing. A GitHub 403 with neither Retry-After nor a primary
	// refusal is decided by its BODY, which this function never reads: the
	// REST client (httpclient.go Get) and the GraphQL client (graphql.go)
	// read that body under the same lease and call MarkSecondaryLimited
	// for a rate-limit body (worklist 67; PR #218 review E2/E3).
	// A 429 that is a primary refusal (Remaining: 0, no Retry-After) is
	// recorded above, not here, so the causes stay distinguishable.
	if (resp.StatusCode == http.StatusTooManyRequests && !refused) ||
		(resp.StatusCode == http.StatusForbidden && resp.Header.Get("Retry-After") != "") {
		kp.markSecondaryLimitedLocked(key, parseRetryAfter(resp))
	}

	// Copilot review round 2 on PR #203: the 401 auth strike rides the
	// same call for the same reason. Pre-fix both clients recorded it
	// after release(), and at the quarantine threshold every waiter the
	// release Broadcast to could lease the key this response was about
	// to quarantine. This is the ONE place a 401 is counted per
	// response; the clients' 401 arms only log and rotate.
	if resp.StatusCode == http.StatusUnauthorized {
		kp.recordAuthFailureLocked(key)
	}
	return before
}

// isPrimaryRefusal is the ONE spelling (SR-17) of a primary rate-limit
// refusal: 403 or 429, the remaining header exactly "0", and no
// Retry-After. GitHub documents primary exhaustion as "a 403 or 429
// response" with x-ratelimit-remaining 0 and says not to retry before
// x-ratelimit-reset; a Retry-After marks the SECONDARY limit instead.
// GitLab's RateLimit-Remaining spelling is read too (firstHeader).
func isPrimaryRefusal(resp *http.Response) bool {
	if resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusTooManyRequests {
		return false
	}
	return resp.Header.Get("Retry-After") == "" &&
		firstHeader(resp, "X-RateLimit-Remaining", "RateLimit-Remaining") == "0"
}

// resetHeaderUnit is the resolution of a rate-limit reset header: one whole
// epoch second.
const resetHeaderUnit = time.Second

// refusalEnd is the one spelling of when a refusal that names reset stops
// standing: the first instant after the reset second, reported only while
// the reset is still ahead of now. An absent or unparseable reset gives no
// end, and neither does one whose second has begun or passed: the callers
// then fall back to the probe window or a backoff, which bound how often a
// key in an unknown state is asked.
//
// The header names a whole second and the forge refuses the exhausted
// window through that second, so time.Unix(reset, 0), the start of it, is
// one unit early. Measured on a production fleet over 20 hours: 152 of 663
// primary refusals were answered in the second their own reset named, at
// every tenth of it, the latest 0.03 s after it ended; 141 of them were on a
// key benched until exactly that reset and leased again within a second of
// the bench lifting. None of 511 benches was followed by such a refusal once
// the second had passed. A key asked inside the second costs a refused
// request, and that refusal names a reset no longer ahead, so the key then
// sat out the probe window while holding a new, full budget.
func refusalEnd(reset string, now time.Time) (time.Time, bool) {
	epoch, err := strconv.ParseInt(reset, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	start := time.Unix(epoch, 0)
	if !start.After(now) {
		return time.Time{}, false
	}
	return start.Add(resetHeaderUnit), true
}

// markRefusedLocked benches key for res until the refusal ends: the first
// instant after the reset second when the reset is still ahead (refusalEnd),
// otherwise the probe window. It never shortens a standing refusal.
// Deliberately NOT window-guarded: the refusal is GitHub's answer for THIS
// key now, whatever window the pool is tracking. count adds the response to
// the lifetime refusal count; the one caller that re-marks a response
// UpdateFromResponse already counted (the GraphQL belt) passes false, so one
// response is one refusal. Caller holds kp.mu.
func (kp *KeyPool) markRefusedLocked(key *APIKey, res Resource, reset string, now time.Time, count bool) {
	until, ok := refusalEnd(reset, now)
	if !ok {
		until = now.Add(graphQLDepletedProbe)
	}
	target := &key.refusedUntil
	switch res {
	case ResourceGraphQL:
		target = &key.graphQLRefusedUntil
	case ResourceSearch:
		target = &key.searchRefusedUntil
	}
	if until.After(*target) {
		*target = until
	}
	if count {
		key.refusals++
	}
}

// windowedBudgetUpdate applies a response's absolute rate-limit
// headers to a tracked bucket, WINDOW-GUARDED (Copilot round 10 on
// PR #193): concurrent requests complete out of order, and blindly
// assigning each response's absolute Remaining let an OLDER response
// with a higher value arrive after a newer one and raise the tracked
// budget back up — re-admitting an exhausted key or spending through
// the background reserve. The reset epoch identifies the window:
//
//   - a NEWER window (reset > tracked) accepts both values — the
//     refill is legitimate;
//   - the SAME window (reset equal, or absent with a known window)
//     accepts only DECREASES — within one window the true balance is
//     monotonically non-increasing, so an increase is a stale
//     response (this also preserves the round-8 optimistic checkout
//     spend instead of letting a pre-spend response undo it);
//   - an OLDER window is ignored outright.
//
// A zero tracked reset (a fresh key, or one refillLocked just refilled)
// accepts a response that CARRIES a reset — that response identifies the
// window. A response WITHOUT a reset may only lower the balance, whether
// or not a window is tracked (Copilot review 5189042842 on PR #203:
// through v0.29.8 the zero-window case accepted everything, so
// header-less responses arriving as 50 then a stale 60 raised it again).
// Nothing needs a header-less raise: keys start full, and refill comes
// from refillLocked once a known or probe-stamped window passes.
// One spelling for both buckets (SR-17).
//
// unified (0.29.338) is set for a forge that answers with one unified
// budget (unifiedBudgetHeaders: GitLab). On such a forge, two different
// resets named while a window is live are the SAME window in two servers'
// words, not two windows. So for an answer that names a reset, while the
// tracked reset has not passed, unified replaces the three rules above
// with one: the balance only goes DOWN, and the reset only goes LATER (to
// a reset that has not itself passed). An answer with no reset keeps the
// down-only rule above. Once the tracked reset HAS passed, the three rules
// above apply again: after refillLocked has zeroed it, or for an answer
// naming a later reset, the answer is taken whole as the key's reading.
// Measured on gitlab.com, 2026-12-17: the burst counter (100 a
// minute for each user) lives 60 seconds from its first request; about 95
// of 100 answers named the next clock minute as the reset and about 5
// named the real end, up to a minute later, all with the true balance.
// Under the rules above, after one of the 5 the 95 were discarded as an
// older window, the pool stopped counting down, and one collection was
// refused 68 times; a late answer that was the first to name the real
// end raised a stopped key's balance as a newer window (review round 3);
// and answers naming a clock minute that had just passed were dropped as
// an older window while the counter lived on (round 4).
// A balance rises again only when the tracked reset has passed, through
// refillLocked and the one reader it sends (windowUnread). The cost is
// waiting: a counter that ends before the latest reset named for it is not
// seen to have ended until that reset passes. It stays off for GitHub,
// which was seen answering one token under `core` with two windows holding
// DIFFERENT balances (2026-09-17): a refusal there benches the key by its
// own mechanism (markRefusedLocked).
func windowedBudgetUpdate(rem *int, resetAt *time.Time, remaining, reset string, unified bool, now time.Time) {
	haveRem, newRem := false, 0
	if remaining != "" {
		if r, err := strconv.Atoi(remaining); err == nil {
			haveRem, newRem = true, r
		}
	}
	haveReset, newReset := false, time.Time{}
	if reset != "" {
		if epoch, err := strconv.ParseInt(reset, 10, 64); err == nil {
			haveReset, newReset = true, time.Unix(epoch, 0)
		}
	}
	switch {
	case unified && haveReset && resetAt.After(now):
		// One live window, however it is named: down only, and the latest
		// reset named for it is the one to wait for. A reset that has
		// PASSED lowers too (the clock minute passes while the counter
		// lives, round 4), and is never the time to wait for.
		if haveRem && newRem < *rem {
			*rem = newRem
		}
		if newReset.After(*resetAt) {
			*resetAt = newReset
		}
	case haveReset && (resetAt.IsZero() || newReset.After(*resetAt)):
		// First identified window, or a newer one: both values are real.
		if haveRem {
			*rem = newRem
		}
		*resetAt = newReset
	case !haveReset || newReset.Equal(*resetAt):
		// Same or unidentifiable window (including no tracked window and
		// no reset header): monotonic down only.
		if haveRem && newRem < *rem {
			*rem = newRem
		}
	default:
		// Older window: stale response, ignore.
	}
}

// unifiedBudgetHeaders reports whether resp carries GitLab's rate-limit
// headers (RateLimit-Remaining, with no X- prefix) and not GitHub's: one
// budget for every request, which is what windowedBudgetUpdate's
// unified rule is for. Read from the answer itself, so no pool
// has to be told which forge it serves.
func unifiedBudgetHeaders(resp *http.Response) bool {
	return resp.Header.Get("X-RateLimit-Remaining") == "" && resp.Header.Get("RateLimit-Remaining") != ""
}

// UnifiedBudgetInflightPerKey is the per-key in-flight ceiling for a pool
// whose keys each spend one small window on every request (GitLab: 100 a
// minute, 0.29.338). It is the buffer, by derivation: a key is leased only
// while its tracked balance is above the buffer, and the tracked balance
// runs ahead of the true one by at most the requests in flight on that key
// that have not answered yet. With no more than `buffer` in flight, the
// true balance after a lease is at least (buffer+1) - buffer = 1, whatever
// the number of collectors. This is pacing, not a guarantee (the docs list
// the cases in which the forge can still refuse). Three things the bound
// rests on: the tracked balance was READ from an answer (after a
// passed reset it is not, and windowUnread sends one reader first; a key
// with no answer yet in this process has no reader), it never rises
// inside a live window (windowedBudgetUpdate's unified rule), and every
// request in flight ends in an answer. One the forge counted that
// then fails in transport frees its slot uncounted, so a burst of those
// near the buffer can still reach the limit; the refusal is then obeyed. Without a
// ceiling, forty collectors leased the same key at a tracked balance of 16.
// A minute of 100 requests is no faster with more in flight.
func (kp *KeyPool) UnifiedBudgetInflightPerKey() int {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	return kp.buffer
}

// MarkBudgetExhausted is the GraphQL client's belt for a response that says
// the key is rate-limited but whose headers may not have benched the bucket
// the client CHECKS OUT by: an in-body RATE_LIMITED (HTTP 200 with an errors
// array, which no status-code path sees), or a primary refusal without
// X-RateLimit-Resource (UpdateFromResponse files that under core). res is
// the checkout bucket: graphql on GitHub, core on GitLab, whose GraphQL
// shares the unified budget (Copilot round 2 on PR #193, suppressed #2).
//
// The refusal is the bench: it ends after the response's reset second when
// that reset is still ahead (refusalEnd), otherwise after the probe window.
// Before review round 1 on
// v0.29.55 the belt benched until the key's TRACKED window and zeroed the
// balance, so a +3 m refusal on a key tracked on a +55 m window sat out 55
// minutes (round 2 closed the same hole for a past or unparseable reset).
// When the pool tracks no future window for the bucket (GitLab's in-body
// shape on a fresh key), the balance is also zeroed, with the refusal's end
// as its reset.
//
// One response is one refusal: a response UpdateFromResponse already
// counted (isPrimaryRefusal) is not counted again. Replaces
// MarkGraphQLExhausted / MarkCoreExhausted (one spelling, SR-17).
func (kp *KeyPool) MarkBudgetExhausted(key *APIKey, res Resource, resp *http.Response) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	now := time.Now()
	count := !isPrimaryRefusal(resp)
	// The refusal is the bench: until the response's reset second has
	// passed when that reset is still ahead, otherwise (absent, begun or
	// past, unparseable) the probe window — markRefusedLocked decides.
	kp.markRefusedLocked(key, res, firstHeader(resp, "X-RateLimit-Reset", "RateLimit-Reset"), now, count)
	// The balance is zeroed only when the pool tracks no future window for
	// the bucket, and then with the refusal's end as its reset, so the zero
	// never outlives the refusal. Zeroing under a tracked LATER window held
	// the key out until that window (up to an hour) whatever the refusal
	// said: review round 2 on v0.29.55 (a reset 2 s in the past on a +55 m
	// window benched graphql for 55 minutes).
	rem, resetAt := &key.Remaining, &key.ResetAt
	if res == ResourceGraphQL {
		rem, resetAt = &key.GraphQLRemaining, &key.GraphQLResetAt
	}
	if resetAt.IsZero() || !resetAt.After(now) {
		*rem = 0
		*resetAt = key.refusedUntilFor(res)
	}
}

// ErrGraphQLBudgetExhausted is returned by Acquire(ResourceGraphQL) under
// WithGraphQLFastFail when no key has graphql budget (or, for a
// background caller, the pool is at the foreground reservation) — the
// fast-fail caller's own machinery (batch subdivision, deferred
// re-claims) is the retry strategy, so blocking until a window reset
// would defeat it. NOT returned for a full in-flight ceiling: that is
// contention, not exhaustion, and Acquire waits it out. Classifies as
// ClassRateLimit.
var ErrGraphQLBudgetExhausted = &classifiedGraphQLError{
	class:   ClassRateLimit,
	message: "no key clears the caller's minimum graphql budget (fast-fail checkout refuses to wait for the window reset)",
}

// GetKey and GetGraphQLKey (the bare hand-outs, through 2026-09-12) were
// REMOVED. They returned a *APIKey with no lease, no in-flight count and
// no release, so the same key could be handed to any number of concurrent
// callers — the mechanism behind 46,612 secondary-limit rejections in
// five days. Acquire is the one path. Remove-don't-deprecate: a wrapper
// that returned no release would leak a slot per call.

// MarkDepleted was DELETED (fresh-context round 2026-09-02 #5): it
// had zero production callers since v0.27.5 retired the scorecard
// GetKey checkout, and its fabricated ResetAt = now+1h would have
// poisoned the round-10 windowedBudgetUpdate for any future caller —
// the fabricated epoch upper-bounds every real reset, so the window
// guard would discard every subsequent header update on the key as an
// "older window" for up to an hour (frozen Remaining, real 403s).
// Remove-don't-deprecate; a future external-tool depletion signal
// should follow MarkBudgetExhausted's short probe-window shape instead.

// InvalidateKey marks a key as permanently invalid (bad credentials).
// Escalates to ERROR when this was the last valid key — all collection
// for the platform stops silently otherwise.
func (kp *KeyPool) InvalidateKey(key *APIKey) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	key.Invalid = true

	// Count remaining valid keys.
	validRemaining := 0
	for _, k := range kp.keys {
		if !k.Invalid {
			validRemaining++
		}
	}

	name := TokenHash(key.Token)
	if validRemaining == 0 {
		kp.logger.Error("LAST API key invalidated — all collection for this platform will fail",
			"token_hash", name, "key", key.Ref())
	} else {
		kp.logger.Warn("API key invalidated",
			"token_hash", name, "key", key.Ref(), "valid_keys_remaining", validRemaining)
	}
}

// recordAuthFailureLocked records a 401 (bad-credentials) response for
// key and returns true if this call quarantined the key. Caller holds
// kp.mu; the one caller is UpdateFromResponse, so the strike lands in
// the same critical section as the response's budget headers, while the
// wire client still holds the lease (Copilot review round 2 on PR #203).
//
// It deliberately does NOT disable the key on a single 401. GitHub's auth
// backend intermittently returns "Bad credentials" for valid tokens during
// incidents (the cause of the 2026-06-17 production outage, where 18 good
// keys bled out one at a time over 15 hours and the scheduler then crash-looped
// on ErrAllKeysInvalidated). Only after maxAuthStrikes CONSECUTIVE failures —
// any successful response resets the count via UpdateFromResponse — is the key
// quarantined, and even then it recovers automatically once an exponentially
// growing cooldown elapses. Until 0.29.146 no key was ever permanently
// disabled by this path, which left a revoked token to be rested and retried
// for ever; now a key is sidelined for the life of the process, and only
// when the evidence rules out an incident at the forge (see below and
// authSidelineFailedRests). A pool's last working key can never be: no
// other key could have worked.
//
// The exported RecordAuthFailure / RecordAuthSuccess wrappers were REMOVED
// in v0.29.8 (fresh-context review of the round-2 fixes): once the strike
// moved into UpdateFromResponse neither had a production caller, and an
// exported way to count a 401 a second time is how a double count (a valid
// key quarantined after two transient 401s instead of three) comes back.
// Remove-don't-deprecate; tests drive UpdateFromResponse.
func (kp *KeyPool) recordAuthFailureLocked(key *APIKey) bool {
	now := kp.authNow()
	key.lastAuthFailure = now
	if key.Invalid {
		// Sidelined already: the answer to a request that was in flight
		// when it happened. Nothing more to decide, and the ERROR is not
		// said twice (review round 6).
		return false
	}
	if now.Before(key.quarantineUntil) {
		// The answer to a request that was already in flight when the key
		// was quarantined. It says nothing the quarantine has not already
		// acted on: counted, a burst of them quarantined the key again and
		// again with no rest served between (and, since 0.29.146, could
		// have sidelined it within milliseconds; review round 1).
		return false
	}
	key.authStrikes++
	if key.authStrikes < maxAuthStrikes {
		kp.logger.Warn("API key 401 — treating as transient, key not quarantined",
			"token_hash", TokenHash(key.Token), "key", key.Ref(),
			"strike", key.authStrikes, "threshold", maxAuthStrikes)
		return false
	}

	// Is this a dead token, or a forge rejecting valid ones? The 2026-06-17
	// outage was the second: GitHub answered "Bad credentials" to good keys,
	// intermittently, for hours. Judged per failed rest (a quarantine that
	// follows another one of this streak: the key rested, was tried again
	// and failed): over that stretch, did MOST of the pool's other keys
	// work cleanly, a 2xx and not one 401? If so the forge's authentication
	// was sound and this key was refused anyway. In an incident the other
	// keys are refused too, so they are not clean and the stretch counts
	// for nothing; it takes nothing away either. The key's own next success
	// clears the count. The first quarantine of a streak is never judged:
	// nothing was retried yet.
	if key.quarantineStreak > 0 {
		if clean, others := kp.cleanWitnessesLocked(key, key.restStarted); 2*clean > others {
			key.failedRests++
		}
	}
	key.quarantineStreak++
	key.restStarted = now

	// Threshold reached — quarantine with exponential backoff.
	key.quarantineCount++
	cooldown := authQuarantineBase
	for i := 1; i < key.quarantineCount; i++ {
		cooldown *= 2
		if cooldown >= authQuarantineMax {
			cooldown = authQuarantineMax
			break
		}
	}
	key.quarantineUntil = now.Add(cooldown)
	key.authStrikes = 0 // must re-accumulate before it can re-quarantine

	usable := kp.usableLocked(time.Now())
	if key.failedRests >= authSidelineFailedRests {
		key.Invalid = true
		kp.logger.Error("API key sidelined until restart: with no success of its own it came back from rests still refused, each while most other keys of the pool worked (the count is failed_rests_while_others_worked) — the token is revoked or expired; remove or replace it",
			"token_hash", TokenHash(key.Token), "key", key.Ref(),
			"failed_rests_while_others_worked", key.failedRests,
			"quarantine_count", key.quarantineCount,
			"usable_keys", usable)
		return true
	}
	if key.quarantineCount >= authQuarantineEscalate || usable == 0 {
		kp.logger.Error("API key quarantined after repeated 401s — verify the token is valid",
			"token_hash", TokenHash(key.Token), "key", key.Ref(),
			"quarantine_count", key.quarantineCount,
			"failed_rests_while_others_worked", key.failedRests,
			"sidelined_at", authSidelineFailedRests,
			"cooldown", cooldown, "usable_keys", usable)
	} else {
		kp.logger.Warn("API key quarantined after consecutive 401s (will auto-recover)",
			"token_hash", TokenHash(key.Token), "key", key.Ref(),
			"cooldown", cooldown, "usable_keys", usable)
	}
	return true
}

// authNow is the 401 bookkeeping's clock: time.Now, or the test seam.
func (kp *KeyPool) authNow() time.Time {
	if kp.authClock != nil {
		return kp.authClock()
	}
	return time.Now()
}

// cleanWitnessesLocked counts the pool's other keys that are not sidelined
// (others) and, of those, the ones that worked cleanly since the given
// time: a 2xx after it and no 401 after it (clean). A key that made no
// request in the stretch is not clean: it saw nothing. Caller holds kp.mu.
func (kp *KeyPool) cleanWitnessesLocked(key *APIKey, since time.Time) (clean, others int) {
	for _, k := range kp.keys {
		if k == key || k.Invalid {
			continue
		}
		others++
		if k.lastSuccess.After(since) && !k.lastAuthFailure.After(since) {
			clean++
		}
	}
	return clean, others
}

// NoteServerError records one 5xx attempt for the platform
// (v0.27.34 API-outage breaker). Called from both the REST and
// GraphQL retry loops. At APIOutageThreshold consecutive failures the
// breaker opens; while errors keep arriving at/above the threshold
// the pause keeps extending, so a long outage stays paused without
// any timer management — recovery is driven purely by the first
// successful response (UpdateFromResponse) or by traffic stopping
// long enough for the probe window to elapse.
func (kp *KeyPool) NoteServerError() {
	if kp == nil {
		return
	}
	kp.mu.Lock()
	defer kp.mu.Unlock()
	kp.consecutive5xx++
	if kp.consecutive5xx < APIOutageThreshold {
		return
	}
	kp.apiPauseUntil = time.Now().Add(APIOutagePause)
	if !kp.apiTripped {
		kp.apiTripped = true
		kp.logger.Warn("API-outage circuit breaker TRIPPED — pausing new collection claims (in-flight jobs keep retrying; any success reopens instantly)",
			"consecutive_5xx", kp.consecutive5xx,
			"threshold", APIOutageThreshold,
			"probe_window", APIOutagePause)
	}
}

// APIHealthy reports whether the platform's API-outage breaker is
// closed. The scheduler consults this before claiming new work; a
// nil pool (keyless deployments) is always healthy.
func (kp *KeyPool) APIHealthy() bool {
	if kp == nil {
		return true
	}
	kp.mu.Lock()
	defer kp.mu.Unlock()
	return time.Now().After(kp.apiPauseUntil)
}

// usableLocked counts keys usable at time now: not permanently invalid and
// not resting on a quarantine OR a secondary limit — the same predicate the
// reserve and selection use, so the 401 log's `usable_keys` can never say
// 53 during a secondary storm the pool cannot serve (L10 pass on the
// review-round fixes). Caller must hold kp.mu.
func (kp *KeyPool) usableLocked(now time.Time) int {
	count := 0
	for _, k := range kp.keys {
		if k.usableAt(now) {
			count++
		}
	}
	return count
}

// tokenHashHexLen is how many hex digits of the SHA-256 fingerprint name a
// key: 32 bits, so a pool of a few hundred keys has no realistic collision.
const tokenHashHexLen = 8

// tokenTypePrefixes are the public type markers the forges put at the
// front of a token (GitHub: personal, OAuth, user-to-server, server-to-
// server, refresh, fine-grained; GitLab: personal, OAuth application
// secret, deploy, runner, pipeline trigger, feed). They carry no secret.
var tokenTypePrefixes = []string{
	"github_pat_", "ghp_", "gho_", "ghu_", "ghs_", "ghr_",
	"glpat-", "gloas-", "gldt-", "glrt-", "glptt-", "glft-",
}

// TokenHash is the ONE way a key is named in a log, a snapshot or a
// summary (SR-17): the token's public type marker, "#", and the first
// tokenHashHexLen hex digits of its SHA-256. No character of the secret
// reaches the output (CodeQL go/clear-text-logging, alert 201 on PR #220:
// the old 8-character prefix carried 4 secret characters of a "ghp_"
// token, and every fine-grained token read "github_p..."). An operator
// finds a key's name with:
//
//	printf '%s' "$TOKEN" | shasum -a 256 | cut -c1-8
//
// CodeQL's go/weak-sensitive-data-hashing flags the SHA-256 here (it classes
// config.APIKeys as a password): dismissed as a false positive by operator
// decision, 2026-09-29. That rule guards low-entropy passwords a fast hash
// lets a dictionary recover; a forge token is random (~178 bits for ghp_)
// and only 32 bits of the digest are kept, so nothing is recoverable.
//
// "" for no token.
func TokenHash(t string) string {
	if t == "" {
		return ""
	}
	kind := ""
	for _, p := range tokenTypePrefixes {
		if len(t) > len(p) && strings.HasPrefix(t, p) {
			kind = p
			break
		}
	}
	sum := sha256.Sum256([]byte(t))
	return kind + "#" + hex.EncodeToString(sum[:])[:tokenHashHexLen]
}

// IsEmpty returns true if the pool was created with zero keys.
func (kp *KeyPool) IsEmpty() bool {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	return len(kp.keys) == 0
}

// Len returns the number of configured keys (invalid ones included).
// Copilot round 24 (PR #193): the GraphQL retry loop bounds its
// rate-limit KEY rotations by this so every key is considered before the
// error escapes.
func (kp *KeyPool) Len() int {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	return len(kp.keys)
}

// HasUsableKey reports whether a request can be made at all: at least one
// non-invalidated key (benched, secondary-limited or refused keys count —
// they come back). The ONE spelling every "is GitHub reachable" gate uses
// (worklist items 40/21): a pool built from GitLab-only keys is non-nil and
// empty, so a nil check is not this question. This is NOT LendTokens'
// admission predicate (usableAt): a pool whose every key is quarantined or
// resting still HAS a usable key here — it comes back — and lends nothing
// until it does.
func (kp *KeyPool) HasUsableKey() bool {
	return kp != nil && kp.AliveCount() > 0
}

// AliveCount returns the number of non-invalidated keys.
func (kp *KeyPool) AliveCount() int {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	count := 0
	for _, k := range kp.keys {
		if !k.Invalid {
			count++
		}
	}
	return count
}

// LendTokens hands up to n usable token strings to a caller that cannot
// hold a Go lease — a SUBPROCESS (scorecard's comma-separated
// GITHUB_TOKEN). n <= 0 lends every usable key. The borrow is ACCOUNTED:
// lending prefers the least-lent keys (then the most remaining budget,
// then pool order), each key's lent count is visible in Snapshot, and the
// returned release (idempotent) hands them back. This replaces AllTokens
// (v0.27.5 - 2026-09-12), which gave every token to every subprocess with
// no record — the one bypass around the pool's accounting.
//
// "Usable" is the admission predicate (usableAt) — narrower than
// HasUsableKey, which asks only whether a non-invalidated key EXISTS: a
// key that is invalidated, quarantined after repeated 401s, or resting on
// a secondary limit is NOT lent — Acquire refuses it to every other caller
// for the same reason. Nor is a key with a standing primary refusal
// (403/429 + Remaining: 0) on either bucket: that is GitHub's answer, not
// the pool's estimate. The pool's tracked budget ESTIMATE is deliberately
// not consulted: scorecard paces itself across the list per request, and a
// subprocess's ~40 calls over ~25 s are negligible per key. What matters
// is that the pool KNOWS. (Copilot review round 2 on PR #203: this
// paragraph used to say quarantine was not consulted either — true
// before round 1's usableAt filter, the opposite of the code after it.)
func (kp *KeyPool) LendTokens(n int) ([]string, func()) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	// Copilot review on PR #203: a key the pool itself refuses to
	// Acquire — quarantined after repeated 401s, or resting on a
	// secondary limit — is not lent either. Handing scorecard a token
	// every other caller is routed around would re-earn the 401/403
	// the rest exists to end. Same predicate as admission (usableAt).
	now := time.Now()
	cands := make([]*APIKey, 0, len(kp.keys))
	for _, k := range kp.keys {
		// 2026-09-17 (SR-20): a standing refusal on either bucket is
		// GitHub refusing the key, the same kind of "no" as a rest, so it
		// is withheld too (a subprocess would wait it out inside its slot).
		if k.usableAt(now) && !k.refusedAt(now, ResourceCore) && !k.refusedAt(now, ResourceGraphQL) {
			cands = append(cands, k)
		}
	}
	// Stable: least lent, then most budget, then pool order.
	sort.SliceStable(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		if a.lent != b.lent {
			return a.lent < b.lent
		}
		return a.Remaining+a.GraphQLRemaining > b.Remaining+b.GraphQLRemaining
	})
	if n > 0 && n < len(cands) {
		cands = cands[:n]
	}
	tokens := make([]string, 0, len(cands))
	for _, k := range cands {
		k.lent++
		tokens = append(tokens, k.Token)
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			kp.mu.Lock()
			for _, k := range cands {
				k.lent--
			}
			kp.mu.Unlock()
		})
	}
	return tokens, release
}

// KeySnapshot is one key's admission state for the operator summary.
type KeySnapshot struct {
	Hash            string // TokenHash of the key
	Core            int
	GraphQL         int
	Inflight        int
	Lent            int
	SecondaryHits   int
	SecondaryUntil  time.Time
	QuarantineUntil time.Time
	Invalid         bool
	// Ref is where the operator finds the key (APIKey.Ref).
	Ref string
	// Primary refusals (2026-09-17): when each bucket's refusal ends,
	// and the lifetime count (one per refused response).
	CoreRefusedUntil    time.Time
	GraphQLRefusedUntil time.Time
	SearchRefusedUntil  time.Time
	Refusals            int
	// The tracked windows (Phase 0 item 2): the reset each bucket's
	// balance is held against.
	CoreResetAt    time.Time
	GraphQLResetAt time.Time
}

// Snapshot returns per-key admission state plus the pool-wide in-flight
// count. This is the observability the 2026-09-12 analysis lacked: an
// aggregate "270,000 remaining, 54 alive" is identical whether load is
// even or 96% on one key, and no log line named the serving key.
func (kp *KeyPool) Snapshot() ([]KeySnapshot, int) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	out := make([]KeySnapshot, 0, len(kp.keys))
	for _, k := range kp.keys {
		out = append(out, KeySnapshot{
			Hash: TokenHash(k.Token), Ref: k.Ref(), Core: k.Remaining, GraphQL: k.GraphQLRemaining,
			Inflight: k.inflight, Lent: k.lent, SecondaryHits: k.secondaryHits,
			SecondaryUntil: k.secondaryUntil, QuarantineUntil: k.quarantineUntil, Invalid: k.Invalid,
			CoreRefusedUntil: k.refusedUntil, GraphQLRefusedUntil: k.graphQLRefusedUntil,
			SearchRefusedUntil: k.searchRefusedUntil, Refusals: k.refusals,
			CoreResetAt: k.ResetAt, GraphQLResetAt: k.GraphQLResetAt,
		})
	}
	return out, kp.inflight
}

// TotalRemaining returns the sum of remaining requests across all alive keys.
func (kp *KeyPool) TotalRemaining() int {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	total := 0
	for _, k := range kp.keys {
		if !k.Invalid {
			total += k.Remaining
		}
	}
	return total
}

func firstHeader(resp *http.Response, names ...string) string {
	for _, name := range names {
		if v := resp.Header.Get(name); v != "" {
			return v
		}
	}
	return ""
}

// SetHourlyRequestCap makes the pool count each key's core leases over the
// last 60 minutes and stop leasing a key at n less the buffer (0.29.338).
// It is for a forge whose hourly limit no header carries: gitlab.com allows
// each user 5,000 requests an hour beside its 100 a minute, and at 85 to 99
// a minute a key would send up to about 5,700. n <= 0 is no cap, and no
// count is kept (the GitHub pool: its hourly budget is in its headers).
//
// The count is the pool's own, so it knows nothing of other users of the
// same token (another process, a person): the buffer is the margin for
// them, as it is for the tracked balance. It is a count over EVERY
// 60-minute span, not over a window with a start: whether the forge's hour
// is a clock hour, runs from a first request or slides was not measured,
// and a sender under the cap in every 60-minute span is under it in each
// of those. A lease is counted when given, answered or not: the forge
// counts refused requests too, and a transport failure may have been
// counted.
func (kp *KeyPool) SetHourlyRequestCap(n int) {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	if n < 0 {
		n = 0
	}
	if n > 0 && n <= kp.buffer+1 {
		// cap less the buffer is then 1 or less: one lease in 60 minutes.
		kp.logger.Warn("the hourly request cap (collection.gitlab_max_requests_per_hour for the GitLab pool) is at or under the key pool's buffer plus one, so each key is leased once an hour; set the forge's real hourly limit, or a negative value for no hourly cap",
			"hourly_cap", n, "buffer", kp.buffer, "requests_an_hour_per_key", 1)
	}
	kp.hourlyCap = n
	kp.cond.Broadcast()
}

// hourlyCapWaitMsg is the line for a caller whose wait is the hourly cap.
const hourlyCapWaitMsg = "API keys are held by the hourly request cap, waiting for the oldest requests to be an hour old"

// hourlyWakeIsNews reports whether a wait on the hourly cap until wake
// should be logged, and records it when so: the first, and any whose wake
// is hourlyCapWaitLogEvery or more from the last logged. Caller holds kp.mu.
func (kp *KeyPool) hourlyWakeIsNews(wake time.Time) bool {
	moved := wake.Sub(kp.lastHourlyLoggedWake)
	if moved < 0 {
		moved = -moved
	}
	if !kp.lastHourlyLoggedWake.IsZero() && moved < hourlyCapWaitLogEvery {
		return false
	}
	kp.lastHourlyLoggedWake = wake
	return true
}

// hourlyCapWaitLogEvery is how far a wait on the hourly cap must move
// before a pool logs hourlyCapWaitMsg again: a minute, the step at which
// the per-minute pacing already logs its own wait for a saturated key.
const hourlyCapWaitLogEvery = time.Minute

// hourlyRequestWindow is the span the hourly cap counts over.
const hourlyRequestWindow = time.Hour

// hourlyBlockedUntil reports when k may be leased again under the hourly
// cap: the zero time when it may be now. It drops the leases that are an
// hour old. With `effective` = cap less the buffer leases allowed in the
// span, the key is free again when enough of the oldest have aged out to
// leave fewer than that. Caller holds kp.mu.
func (kp *KeyPool) hourlyBlockedUntil(k *APIKey, now time.Time) time.Time {
	if kp.hourlyCap <= 0 {
		return time.Time{}
	}
	cutoff := now.Add(-hourlyRequestWindow)
	old := 0
	for old < len(k.hourLeases) && !k.hourLeases[old].After(cutoff) {
		old++
	}
	if old > 0 {
		k.hourLeases = append(k.hourLeases[:0], k.hourLeases[old:]...)
	}
	effective := kp.hourlyCap - kp.buffer
	if effective < 1 {
		effective = 1 // a cap at or under the buffer: one lease in the hour (SetHourlyRequestCap warns)
	}
	if len(k.hourLeases) < effective {
		return time.Time{}
	}
	return k.hourLeases[len(k.hourLeases)-effective].Add(hourlyRequestWindow)
}
