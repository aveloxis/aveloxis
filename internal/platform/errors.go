// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"context"
	"errors"
)

// ErrorClass is a coarse categorization of what a caller should do with an
// error. It exists so every call site has the same vocabulary: instead of
// each loop writing its own `errors.Is(err, ErrNotFound) || errors.Is(err,
// ErrForbidden) || errors.Is(err, ErrGone)` chain, it writes
// `ClassifyError(err) == ClassSkip`.
//
// The set is closed on purpose — unknown errors fall to ClassFatal so they
// bubble up visibly rather than being silently swallowed. The regression at
// v0.17.2 happened because a new error shape ("issue N is a pull request")
// slipped through the sentinel-only check and was treated as fatal by the
// gap filler. Under this taxonomy, adding a new error type requires an
// explicit decision about its class, and untyped errors stay safe-by-default.
type ErrorClass int

const (
	// ClassOK is the class of a nil error. Makes it safe to call
	// ClassifyError unconditionally without a nil guard.
	ClassOK ErrorClass = iota

	// ClassNotModified corresponds to a 304 response (GitHub respected our
	// If-None-Match header). Callers with an ETag cache should consult it;
	// callers without a cache should treat this like an empty-page response.
	ClassNotModified

	// ClassSkip means "this item can't be collected, continue the loop."
	// Covers 404 (doesn't exist or invisible), 403-private (token lacks
	// scope), 410 (deliberately removed), and routine classification errors
	// (issue-number-that-is-actually-a-PR). None of these indicate a bug on
	// our side; all represent normal states of the remote API.
	ClassSkip

	// ClassTransient is a temporary failure: 5xx, connection reset, DNS
	// blip, request deadline. httpclient.Get's internal retry loop
	// absorbs most of these — callers only see them when the retry
	// budget was exhausted.
	//
	// Context CANCELLATION is deliberately NOT in this class as of
	// v0.27.28 — see ClassCanceled. The original phase-0 mapping of
	// cancellation to Transient existed "to keep shutdown logs free of
	// spurious ERROR lines", which was harmless until v0.20.8's batch
	// subdivision and v0.20.20's REST fallback started keying RETRY
	// behavior off this class: once v0.27.25 made `aveloxis stop`
	// actually cancel contexts, every shutdown triggered subdivision
	// cascades (10→5→2→1) and doomed size-1 REST fallbacks against a
	// dead context — 85 of each in one minute in the 2026-07-21
	// production log.
	ClassTransient

	// ClassRateLimit is a rate-limit signal. Like ClassTransient, these are
	// handled internally by httpclient; callers only see them if the
	// context was cancelled during the wait. Kept distinct from Transient
	// so logs/metrics can break out throttling vs genuine transient errors.
	ClassRateLimit

	// ClassAuth means the token was rejected. httpclient invalidates the
	// key and rotates; callers see this class only when every key has
	// been invalidated. The scheduler treats this as "abort all in-flight
	// jobs and stop" since no amount of retry will help without operator
	// intervention (new/refreshed tokens).
	ClassAuth

	// ClassCanceled (v0.27.28) means the CONTEXT was cancelled — the
	// operator (or a parent scope) asked this work to stop. It is a
	// terminal condition, never a failure of the remote: NEVER retry,
	// NEVER subdivide, NEVER fall back to another protocol — every
	// follow-up call inherits the same dead context and fails
	// instantly. Callers should treat it like Fatal for control flow
	// but log it quietly (Info/Debug): "we were told to stop" is not
	// an error. context.DeadlineExceeded is deliberately EXCLUDED —
	// a timed-out request is legitimately retryable (Transient); a
	// cancelled one never is.
	ClassCanceled

	// ClassFatal is the safe default for any error the classifier doesn't
	// recognize: JSON parse failures, database errors, unknown 4xx status
	// codes, corrupted state. Callers bubble these up to runJob which
	// marks the job failed with the error message preserved.
	ClassFatal
)

// String returns the class name for logging. Keep in sync with the const block.
func (c ErrorClass) String() string {
	switch c {
	case ClassOK:
		return "ok"
	case ClassNotModified:
		return "not-modified"
	case ClassSkip:
		return "skip"
	case ClassTransient:
		return "transient"
	case ClassRateLimit:
		return "rate-limit"
	case ClassAuth:
		return "auth"
	case ClassCanceled:
		return "canceled"
	case ClassFatal:
		return "fatal"
	default:
		return "unknown"
	}
}

// ClassifiedError is the escape hatch for error types that don't match one
// of the package sentinels but still know their own class. Typical
// implementors: GraphQL-specific errors (phase 1) whose class depends on
// the GraphQL "type" field in the response, not on an HTTP status code.
//
// Classify checks for this interface BEFORE the sentinel ladder, so an
// implementor that returns ClassAuth dominates a wrap that otherwise looks
// like ErrNotFound. Use this power carefully — the sentinel mapping is the
// norm and implementing ClassifiedError is opting out of it.
type ClassifiedError interface {
	error
	Class() ErrorClass
}

// ErrAllKeysInvalidated is returned by KeyPool.GetKey when every configured
// token has been marked invalid by a 401 response. Maps to ClassAuth so
// callers stop retrying — no amount of backoff repairs a bad credential.
var ErrAllKeysInvalidated = errors.New("all API keys invalidated")

// ErrNoKeys is returned by KeyPool.Acquire when the pool has no key at all
// (none configured, or every key removed by a live reload). Deliberately
// not in ClassifyError's ladder: it stays ClassFatal, as it always was
// (Transient would drive subdivision against a pool that cannot serve).
// v0.29.70: typed so callers decide with errors.Is — the commit resolver
// matched its text, and a repository named with the words aborted as a
// false key exhaustion (SR-5).
var ErrNoKeys = errors.New("no API keys configured")

// ErrUnprocessableEntity marks a 422 response (always wrapped together with
// ErrRequestRejected, which a 400 also carries), so a caller that must tell
// a 422 apart decides with errors.Is rather than on the text (v0.29.70).
var ErrUnprocessableEntity = errors.New("unprocessable entity")

// ErrIncompleteChildSet marks a per-item child list (a merge request's
// approvers) that came back with a member the reader could not identify
// (0.30.3). The list is not the set: replacing the stored set with the
// members that were readable would remove the unreadable one's stored row,
// and an unidentifiable member is no evidence that anyone withdrew. The
// caller withholds the replacement (the stored set stays) and goes on; the
// reader logs one WARN. Callers decide on it with errors.Is before any
// class check: it is neither a skip (no answer about the item) nor a
// failure that should fail the batch on every cycle.
var ErrIncompleteChildSet = errors.New("a child list named a member that could not be identified")

// ErrPRBatch marks a failed GraphQL pull-request batch — the fetch or its
// child pagination — which leaves PR child data incomplete. The job fails,
// and a full collection or gap fill arms force_full (v0.18.24); an
// incremental job's held window covers it (0.29.339, the scheduler's
// prBatchErrorNeedsFullWalk). The scheduler decides with errors.Is on the error
// it records; before v0.29.71 it searched the error TEXT for this message,
// the error-text class the ratchet cannot see across a function boundary.
// Its message keeps the recorded last_error text unchanged.
var ErrPRBatch = errors.New("graphql PR batch")

// ErrWrongEntityKind is returned when the API responds with the right
// status code (200 OK) but the wrong shape — specifically, when
// FetchIssueByNumber receives a 200 for a number that turns out to be a
// pull request, or vice versa. GitHub shares the issue/PR number space,
// so /issues/{N} returning a PR-shaped response is routine: it means
// "this N is not an issue, try /pulls/{N} instead."
//
// Mapped to ClassSkip so gap-fill loops continue past the item instead of
// bailing. Before the sentinel, this was a raw fmt.Errorf that escaped as
// ClassFatal-equivalent (v0.17.2 regression — see issue 4 / heudiconv).
var ErrWrongEntityKind = errors.New("wrong entity kind")

// ErrOptionalListingFailed marks the failure, after the client's retries,
// of a listing the job is complete enough without: a client wraps it
// around the failure ("%w: %w"), and the caller records the failure (a
// WARN with the error's kind, and a count) instead of failing the job.
// Today the one such listing is GitLab's git contributors, the second half
// of its ListContributors (gitlab/client.go; 0.29.310, review round 2,
// ID2-F2). It lives here, beside the error classes, so the collector
// decides with errors.Is on a platform error and not on one client
// package's (0.29.311, review round 3, I3-F3, L18).
//
// Deliberately not in ClassifyError's ladder: the error's class is its
// cause's (a wrapped ErrTransient stays ClassTransient), which the record
// reports as the kind.
var ErrOptionalListingFailed = errors.New("optional listing failed")

// ClassifyError returns the class a caller should use to decide what to
// do with err. Nil errors are ClassOK; unknown errors are ClassFatal.
//
// Lookup order:
//  1. nil → ClassOK
//  2. errors.As into ClassifiedError interface (GraphQL errors, custom types)
//  3. context.Canceled / context.DeadlineExceeded → ClassTransient
//  4. errors.Is against the package sentinels (ErrNotModified, ErrNotFound,
//     ErrForbidden, ErrGone, ErrWrongEntityKind) → their fixed class
//  5. everything else → ClassFatal
//
// The function is safe to call on wrapped errors; it uses errors.Is/As
// internally.
func ClassifyError(err error) ErrorClass {
	if err == nil {
		return ClassOK
	}

	var ce ClassifiedError
	if errors.As(err, &ce) {
		return ce.Class()
	}

	// v0.27.28: cancellation and deadline diverge on purpose. A
	// cancelled context is terminal (ClassCanceled — no retry, no
	// subdivision, no fallback; the 2026-07-21 shutdown cascade). A
	// deadline-exceeded request timed out and is retry-worthy.
	if errors.Is(err, context.Canceled) {
		return ClassCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ClassTransient
	}

	switch {
	case errors.Is(err, ErrListingTruncated):
		// v0.29.12: wraps a skip-class ErrOffHostRefused, but the listing it
		// cut short must fail so the window is re-listed — checked before
		// the skip arm.
		return ClassFatal
	case errors.Is(err, ErrNotModified):
		return ClassNotModified
	case errors.Is(err, ErrNotFound),
		errors.Is(err, ErrForbidden),
		errors.Is(err, ErrGone),
		errors.Is(err, ErrOffHostRefused),
		errors.Is(err, ErrNoContent),
		errors.Is(err, ErrConflict),
		errors.Is(err, ErrPaginationLimitExceeded),
		errors.Is(err, ErrWrongEntityKind):
		return ClassSkip
	case errors.Is(err, ErrTransient):
		return ClassTransient
	case errors.Is(err, ErrAllKeysInvalidated):
		return ClassAuth
	}

	return ClassFatal
}

// IsDefinitiveAnswer reports whether a failed lookup is the forge's ANSWER
// about the item — not found, gone, not visible, no content, past the
// pagination cap (ClassSkip), or the request itself rejected
// (ErrRequestRejected) — so a caller may record it (stamp a cooldown, mark
// an attempt). Everything else says nothing about the item and must be
// retried, never recorded as "no" (SR-5/SR-16): rate limits, transient and
// auth failures, shutdown, an empty key pool, a cut-off body, an unknown
// error — and the client's own off-host refusal (ErrOffHostRefused, also
// ClassSkip), which is a security decision on our side, not the forge's
// answer: a redirect that moves a whole instance elsewhere would otherwise
// stamp every lookup (Copilot review on PR #209). It lists the definitive
// answers rather than the non-definitive classes on purpose: the v0.29.55
// draft did the opposite and an empty pool's plain Fatal error stamped a
// whole enrichment batch (review round 1).
func IsDefinitiveAnswer(err error) bool {
	if err == nil || errors.Is(err, ErrOffHostRefused) {
		return false
	}
	return ClassifyError(err) == ClassSkip || errors.Is(err, ErrRequestRejected)
}
