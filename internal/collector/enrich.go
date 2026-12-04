// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — enrich.go enriches thin contributor records with full
// profile data from the platform API (GET /users/{login}).
//
// The Contributors API (/repos/{owner}/{repo}/contributors) only returns basic
// data (login, avatar, type). Contributors discovered lazily from issue/PR/message
// UserRefs get even less. This enrichment phase calls the full user profile
// endpoint to populate company, location, email, name, and created_at.
//
// Enrichment runs incrementally after each collection pass: up to 500 thin
// contributors per run to avoid excessive API calls. Over multiple collection
// cycles, all contributors eventually get enriched.
package collector

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// EnrichBatchSize limits how many contributors are enriched per collection pass.
// At 14,000 per pass, the current ~13K thin contributors will be fully enriched
// in a single pass. Each enrichment is one API call (GET /users/{login}), and
// with 73 GitHub tokens at 5,000 requests each, 14K calls is well within budget.
const EnrichBatchSize = 14000

// EnrichThinContributors finds contributors with missing profile data and
// enriches them via the platform API. Called by the scheduler's periodic
// enrichment ticker (v0.18.29 — moved off the per-job hot path).
//
// Accumulates the answers into a slice and hands them to the store in one
// call at the end (RecordEnrichmentAnswers, which flushes them through the
// batch upsert). v0.18.28's per-login UpsertContributor loop produced
// ~14,000 single-row transactions per call; the batch path runs them under
// one transaction with in-memory dedup, an order-of-magnitude reduction in
// DB write traffic on a fleet-wide enrichment cycle.
//
// GitHub is asked by a row's LOGIN, and a login is not an identity: the
// account that answers may be another one than the row carries (the login
// changed hands). So each answer goes to the store beside the ID of the
// row it was asked for, and the store decides what of it may be written
// (nothing, for another account; no row is ever made for an account the
// enrichment alone has heard of). Rows are stamped by that id too. It
// returns how many answers were written.
func EnrichThinContributors(ctx context.Context, store *db.PostgresStore, resolver *db.ContributorResolver, client platform.Client, logger *slog.Logger) int {
	thin, err := resolver.GetThinContributorLogins(ctx, EnrichBatchSize)
	if errors.Is(err, context.Canceled) {
		return 0 // shutdown, not a failure
	}
	if err != nil {
		logger.Warn("failed to query thin contributors for enrichment", "error", err)
		return 0
	}
	if len(thin) == 0 {
		return 0
	}

	logger.Info("enriching thin contributor profiles", "count", len(thin))
	enriched := make([]db.EnrichmentAnswer, 0, len(thin))
	// Lookups that failed without an answer about the login: not marked,
	// so the next tick retries them. One WARN after the loop, not one per
	// login (the v0.27.91 flood class).
	unanswered := 0
	var firstUnanswered error

	for _, row := range thin {
		if ctx.Err() != nil {
			return 0 // shutdown: one exit, not 14,000 no-op calls (pass 35)
		}
		login := row.Login
		contrib, err := client.EnrichContributor(ctx, login)
		if err != nil {
			if !platform.IsDefinitiveAnswer(err) {
				// Rate limit, transient or auth failure, shutdown, an empty
				// key pool, a cut-off body: nothing was learned about this
				// login, so stamping the 30-day cooldown would hide it with
				// no data. On a production fleet, 2026-09-17, ~500 rate-limited
				// lookups were stamped that way (SR-5).
				unanswered++
				if firstUnanswered == nil {
					firstUnanswered = err
				}
				logger.Debug("contributor enrichment lookup failed without an answer — not marked, retried next tick", "login", login, "error", err)
				continue
			}
			// The forge answered about the login (not found, gone, not
			// visible, or the request rejected): mark the row that was
			// asked about so it is not retried before the cooldown.
			if mErr := resolver.MarkContributorEnriched(ctx, row.CntrbID); mErr != nil {
				logger.Debug("failed to mark contributor enriched", "login", login, "cntrb_id", row.CntrbID, "error", mErr)
			}
			logger.Debug("failed to enrich contributor", "login", login, "error", err)
			continue
		}
		enriched = append(enriched, db.EnrichmentAnswer{CntrbID: row.CntrbID, Profile: *contrib})
	}

	if unanswered > 0 && ctx.Err() == nil {
		logger.Warn("contributor enrichment: lookups failed without an answer about the login — not marked enriched, retried next tick",
			"failed", unanswered, "of", len(thin), "first_error", firstUnanswered)
	}
	if len(enriched) == 0 {
		return 0
	}

	// One call for the pass: the store writes what may be written (one
	// batch, one transaction, in-memory dedup) and stamps every row an
	// answer came for, so users with genuinely empty profiles (no
	// company/location on GitHub) are not re-enriched every cycle. When the
	// write fails nothing is stamped: the batch is asked again next tick.
	report, err := store.RecordEnrichmentAnswers(ctx, enriched)
	if errors.Is(err, context.Canceled) {
		return 0 // shutdown, not a failure: the batch re-enriches next tick
	}
	if err != nil {
		logger.Warn("failed to flush enriched contributor batch",
			"count", len(enriched), "error", err)
		return 0
	}
	logger.Info("contributor enrichment complete", "enriched", report.Written,
		"answer_is_another_account", report.AnotherAccount,
		"would_make_a_row_for_an_account_never_observed", report.NotObserved,
		"of", len(thin))
	return report.Written
}

// GitLabEnrichBatchSize is how many GitLab members one enrichment tick
// looks up. PROVISIONAL (0.29.283), for the operator to confirm or change:
// it is SearchResolveBatchSize's value, the one other per-tick figure this
// package's periodic lookups use, and not a measurement. A deployment has
// few GitLab keys (often one), each lookup is one request against the
// budget collection shares, and a tick of this size is a small part of it.
const GitLabEnrichBatchSize = 100

// gitLabProfiles is the GitLab client's profile lookup by numeric user id.
type gitLabProfiles interface {
	UserProfileByID(ctx context.Context, id int64) (*model.Contributor, error)
}

// gitLabEnrichStore is what the GitLab half of the enrichment needs of the
// store.
type gitLabEnrichStore interface {
	GetThinGitLabContributors(ctx context.Context, limit int) ([]db.ThinGitLabContributor, error)
	RecordGitLabProfile(ctx context.Context, cntrbID string, gitLabID int64, company, location string) (int64, error)
}

// LookupRests remembers, for the life of the process, the lookups that got
// no answer, and rests each for the program's backoff (the square of its
// failures in a row times db.AdvisoryFetchBackoffUnit, capped at
// db.AdvisoryFetchBackoffCap: 1, 4, 9 hours ...) before it is asked again
// (0.29.287; the operator, 2026-11-29: not "recalling every time"). An
// unanswered lookup is not stamped in the database, so that a rate limit
// is never recorded as "this user has no profile" (SR-5); without a rest it
// was asked again at EVERY tick, each time through the client's own
// retries. The memory is the process's: a restart asks everyone once more.
//
// It is for one goroutine at a time (the enrichment tick is single-flight).
type LookupRests struct {
	now   func() time.Time
	rests map[string]lookupRest
}

type lookupRest struct {
	failures int
	until    time.Time
}

// NewLookupRests returns an empty memory. now is the clock; nil is the
// wall clock.
func NewLookupRests(now func() time.Time) *LookupRests {
	if now == nil {
		now = time.Now
	}
	return &LookupRests{now: now, rests: map[string]lookupRest{}}
}

// Resting reports whether key's last unanswered lookup is still resting.
func (r *LookupRests) Resting(key string) bool {
	rest, ok := r.rests[key]
	return ok && r.now().Before(rest.until)
}

// RestingCount is how many keys are resting now. The tick asks the store
// for that many rows beyond its batch, so that a page whose head rests
// still reaches the rows behind it (0.29.309, review round 1, IC-1).
func (r *LookupRests) RestingCount() int {
	now, n := r.now(), 0
	for _, rest := range r.rests {
		if now.Before(rest.until) {
			n++
		}
	}
	return n
}

// Unanswered records one more lookup of key with no answer and returns how
// long it now rests.
func (r *LookupRests) Unanswered(key string) time.Duration {
	rest := r.rests[key]
	rest.failures++
	wait := time.Duration(rest.failures*rest.failures) * db.AdvisoryFetchBackoffUnit
	if wait > db.AdvisoryFetchBackoffCap || wait <= 0 {
		wait = db.AdvisoryFetchBackoffCap
	}
	rest.until = r.now().Add(wait)
	r.rests[key] = rest
	return wait
}

// Answered forgets key: its lookup got an answer.
func (r *LookupRests) Answered(key string) { delete(r.rests, key) }

// gitLabUnansweredInARowEndsThePass is how many lookups in a row with no
// answer end a pass: two. One can be that user (GitLab errors for one id);
// two in a row is the instance not answering, and going on would spend the
// client's retries on each of the rest. Two is the least count that tells
// the two apart (review round 11: ending at the first let one such user at
// the head of the order block everyone behind it at every tick).
const gitLabUnansweredInARowEndsThePass = 2

// notReachedAfter is how many of rest a pass that ended early would still
// have asked: those not resting, up to the batch it had left.
func notReachedAfter(rest []db.ThinGitLabContributor, rests *LookupRests, left int) int {
	n := 0
	for _, c := range rest {
		if n == left {
			break
		}
		if !rests.Resting(c.CntrbID) {
			n++
		}
	}
	return n
}

// EnrichThinGitLabContributors is the GitLab half of the periodic profile
// enrichment (0.29.283; the operator's decision of 2026-11-29; worklist
// item 62). A thin contributor with a GitLab user id, and no GitHub
// evidence for its login, is looked up on GitLab BY THAT ID, and the
// answer's company and location fill the row's empty ones. Nothing else of
// the answer is written: not the name, the address, the login or an
// identity row.
//
// A lookup GitLab answered (the profile; no such user) stamps the cooldown,
// as in the GitHub half. One that failed without an answer (a rate limit, a
// transient failure, an empty pool) stamps nothing; that contributor RESTS
// in rests and is not asked again until its rest is over, and the pass goes
// on to the next. Two unanswered lookups in a row end the pass. One WARN
// says how many got no answer, how many were resting and how many were not
// reached. An answer for ANOTHER id than the one asked is written nowhere
// and is reported: the store would refuse it too (RecordGitLabProfile).
// It returns how many contributors got a company or a location.
//
// The store is asked for the batch plus the rows resting now, and at most a
// batch is looked up (0.29.309, review round 1, IC-1): the store's order
// does not know the rests, so with a batch's worth of resting rows at its
// head a tick of exactly a batch asked nobody, logged only how many it was
// given, and was given the same rows at the next tick. When every row the
// store gave rests, one INFO line says so.
func EnrichThinGitLabContributors(ctx context.Context, store gitLabEnrichStore, client gitLabProfiles, rests *LookupRests, logger *slog.Logger) int {
	resting := rests.RestingCount()
	thin, err := store.GetThinGitLabContributors(ctx, GitLabEnrichBatchSize+resting)
	if errors.Is(err, context.Canceled) {
		return 0 // shutdown, not a failure
	}
	if err != nil {
		logger.Warn("failed to query thin GitLab contributors for enrichment", "error", err)
		return 0
	}
	if len(thin) == 0 {
		return 0
	}
	logger.Info("enriching thin GitLab contributor profiles", "count", len(thin), "resting", resting)
	filled, unanswered, mismatched, unwritten, rested, notReached := 0, 0, 0, 0, 0, 0
	var firstUnanswered, firstUnwritten error
	inARow, asked := 0, 0
	for at, c := range thin {
		if ctx.Err() != nil {
			return filled // shutdown: what was written stays, the rest waits
		}
		if rests.Resting(c.CntrbID) {
			rested++
			continue
		}
		if asked == GitLabEnrichBatchSize {
			break // the tick's batch is spent; the rest waits for the next tick
		}
		asked++
		company, location := "", ""
		profile, err := client.UserProfileByID(ctx, c.GitLabID)
		if err != nil && !platform.IsDefinitiveAnswer(err) {
			if ctx.Err() != nil {
				return filled // the stop ended this lookup: it is not a failure of the user's
			}
			rests.Unanswered(c.CntrbID)
			unanswered++
			if firstUnanswered == nil {
				firstUnanswered = err
			}
			if inARow++; inARow >= gitLabUnansweredInARowEndsThePass {
				notReached = notReachedAfter(thin[at+1:], rests, GitLabEnrichBatchSize-asked)
				break
			}
			continue
		}
		inARow = 0
		rests.Answered(c.CntrbID)
		switch {
		case err != nil:
			// GitLab answered about the id (no such user, not visible):
			// the stamp alone, so it is not asked again before the cooldown.
		case len(profile.Identities) != 1 || profile.Identities[0].UserID != c.GitLabID:
			// Not the user asked for: nothing of it is written, the stamp
			// alone.
			mismatched++
		default:
			company, location = profile.Company, profile.Location
		}
		n, werr := store.RecordGitLabProfile(ctx, c.CntrbID, c.GitLabID, company, location)
		if errors.Is(werr, context.Canceled) {
			return filled
		}
		if werr != nil {
			unwritten++
			if firstUnwritten == nil {
				firstUnwritten = werr
			}
			continue
		}
		if n > 0 && (company != "" || location != "") {
			filled++
		}
	}
	if ctx.Err() != nil {
		return filled
	}
	if asked == 0 && rested > 0 {
		logger.Info("GitLab contributor enrichment: every contributor offered is resting after a lookup with no answer; none was asked this tick",
			"resting", rested, "of", len(thin))
	}
	if unanswered > 0 {
		logger.Warn("GitLab contributor enrichment: lookups failed without an answer about the user — not marked enriched; each rests before it is asked again, and a pass ends at two in a row",
			"unanswered", unanswered, "not_reached", notReached, "resting_and_skipped", rested, "of", len(thin), "first_error", firstUnanswered)
	}
	if mismatched > 0 {
		logger.Warn("GitLab contributor enrichment: GitLab answered with another user id than the one asked for; nothing of those answers was written",
			"answers", mismatched, "of", len(thin))
	}
	if unwritten > 0 {
		logger.Warn("GitLab contributor enrichment: profiles could not be written; they are looked up again next tick",
			"failed", unwritten, "of", len(thin), "first_error", firstUnwritten)
	}
	if filled > 0 {
		logger.Info("GitLab contributor enrichment complete", "enriched", filled, "of", len(thin))
	}
	return filled
}
