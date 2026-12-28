// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/depsdev"
	"github.com/aveloxis/aveloxis/internal/platform/ecosystems"
	"github.com/aveloxis/aveloxis/internal/platform/github"
)

// CompositeScanner composes the five v0.24.0 distribution sources
// into a single Scanner. Each source runs sequentially; per-source
// failures are aggregated best-effort rather than aborting the whole
// scan.
//
// v0.25.0 — failure contract loosened. Pre-v0.25.0 the gate
// `len(errsList) > 0 && zero data` failed the scan whenever ANY
// source errored and no other source produced data, conflating two
// distinct situations:
//
//   - "Repo legitimately doesn't publish anywhere we can see"
//     (success, stamp last_run, do not retry for 180 days), and
//   - "Sources we needed had transient failures"
//     (failure, quadratic backoff, retry sooner).
//
// The diagnostic that surfaced this: every production distribution
// failure on 2026-05-22/23 was a Julia or R repo where ecosyste.ms
// 500'd and every other source legitimately had nothing. The
// pre-v0.25.0 contract recorded these as failures, walked the
// backoff to the 10-strike sideline, and locked them out for 6
// months — even though the working sources had returned clean
// "no data" responses.
//
// New contract: fail only when EVERY enabled source actually
// errored AND no evidence was collected. At least one clean
// completion = scan succeeded (the empty-truth answer). One exception
// since v0.29.55: a GitHub source that failed WITHOUT an answer fails
// the scan whatever the other sources returned (githubNonAnswers in Scan).
//
// Per-source-class diagnostic logging: external package-registry
// sources (deps.dev + ecosyste.ms) get distinct treatment from
// GitHub sources. When BOTH external sources fail in the same
// scan, the composite emits an ERROR-level log entry with each
// source's error labeled as its own slog key — never aggregated
// or swallowed — so operators can see per-source what failed
// while we build confidence the error classification is right.
type CompositeScanner struct {
	DepsDev    *depsdev.Client
	Ecosystems *ecosystems.Client
	GitHub     *github.Client
	Logger     *slog.Logger

	// CrossCheckSources, when true, ensures BOTH deps.dev and
	// ecosyste.ms are always queried for every repo even if one
	// has already returned non-empty data. Each source persists
	// its own rows into repo_distribution (source column
	// distinguishes them; UNIQUE constraint includes source so
	// both can coexist). Default in production: true. Set false
	// only when an operator wants to halve registry traffic at
	// the cost of single-source-of-truth dependence. v0.25.0.
	CrossCheckSources bool
}

// NewCompositeScanner constructs a Scanner with the standard
// production fetchers wired in.
func NewCompositeScanner(
	depsDev *depsdev.Client,
	eco *ecosystems.Client,
	gh *github.Client,
	logger *slog.Logger,
) *CompositeScanner {
	if logger == nil {
		logger = slog.Default()
	}
	return &CompositeScanner{
		DepsDev:           depsDev,
		Ecosystems:        eco,
		GitHub:            gh,
		Logger:            logger,
		CrossCheckSources: true, // v0.25.0 default; see field doc
	}
}

// Scan runs all five fetchers and returns the combined evidence.
//
//   - deps.dev: registry reverse-lookup for the 7 major registries
//   - ecosyste.ms: long-tail registries (Conda, Homebrew, CRAN, ...)
//   - github_release_asset: catalog asset filename extensions
//   - github_packages: GitHub's own registry (best-effort, needs scope)
//   - github_contents: walk root + first-level dirs for well-known
//     manifests; parse declared name from each
//
// GitHub-only for v1: GitLab repos return empty evidence + nil
// error (the operator's design decision recorded in CLAUDE.md).
// Future work could add a GitLab path here without changing the
// outer Worker contract.
func (s *CompositeScanner) Scan(ctx context.Context, repoID int64, owner, repo, repoGit string) ([]model.PackageDistribution, []model.DistributionManifest, bool, error) {
	// A stored URL carrying credentials is refused before any lookup (the
	// ecosyste.ms client would send it to a third party; round 3). The error
	// makes the worker record a failure, so the row is not reclaimed every
	// tick; no URL is changed (SR-7).
	if err := platform.RefuseURLUserinfo(repoGit); err != nil {
		s.Logger.Error("distribution scanner: repo URL carries credentials — not scanned; correct repo_git",
			"repo_id", repoID, "repo_git", platform.RedactURLUserinfo(repoGit), "error", err)
		return nil, nil, false, err
	}
	// Platform gate: deps.dev expects github.com URLs; ecosyste.ms
	// can lookup gitlab.com too but the GitHub Contents API doesn't
	// work for GitLab. Easiest to opt in only for github.com hosts.
	//
	// A non-GitHub repo is a "complete scan with no evidence" —
	// stamp it complete=true so the cadence gate applies normally.
	if !strings.Contains(strings.ToLower(repoGit), "github.com") {
		s.Logger.Debug("distribution scanner: non-GitHub repo, skipping",
			"repo_id", repoID, "repo_git", platform.RedactURLUserinfo(repoGit))
		return nil, nil, true, nil
	}

	var (
		distributions []model.PackageDistribution
		manifests     []model.DistributionManifest

		// Per-class error tracking (v0.25.0). External-registry
		// errors get distinct treatment from GitHub errors per
		// operator direction: we want explicit per-source visibility
		// when both external sources fail until we have confidence
		// the classification is right.
		depsDevErr     error
		ecosystemsErr  error
		githubErrs     []error // ListReleaseAssetExtensions, ListRepoPackages, ListRootManifests
		enabledSources int     // total number of sources actually attempted
		erroredSources int     // count of sources that returned non-nil err

		// scanIncomplete tracks whether ANY enabled external source
		// (deps.dev or ecosyste.ms) had a transient error or was
		// skipped due to an open circuit breaker. When true, the
		// store stamps distribution_scan_complete=FALSE on this
		// row, which makes the claim query treat it as immediately
		// re-eligible (bypassing the cadence gate). The 10 repos
		// that trip the ecosyste.ms breaker get full re-scans this
		// way; their partial-scan rows rotate to history on the
		// next snapshot replace.
		//
		// GitHub source errors do NOT set scanIncomplete. An ANSWER
		// (403/404 — private repos, missing OAuth scope, archived/empty
		// repos) is routinely benign and changes nothing;
		// a NON-answer fails the whole scan instead (githubNonAnswers,
		// below — v0.29.55).
		scanIncomplete bool

		// githubNonAnswers collects GitHub source errors that say nothing
		// about the repository (githubErrorIsNonAnswer: retries exhausted,
		// a body that did not decode, an empty key pool). Any one fails the
		// scan: the worker records a strike (quadratic backoff, the 10-strike
		// sideline) and replaces nothing. Before v0.29.55 they were swallowed
		// and the scan stored as complete — the manifest snapshot replaced by
		// what little was seen, the repo held for the 180-day cadence.
		// Marking the scan incomplete was rejected: an incomplete row
		// re-claims immediately, first in the claim order, with no backoff,
		// so a repo whose GitHub source keeps failing would loop at the head
		// of the queue (operator decision (a), 2026-09-17).
		githubNonAnswers []error

		// pomNames counts the pom.xml files of the scan and, for those left
		// without a declared name, why (pomNameCounts.log).
		pomNames pomNameCounts
	)

	// Source 1: deps.dev (external package registry, primary)
	if s.DepsDev != nil {
		enabledSources++
		dd, err := s.DepsDev.GetPackageVersions(ctx, owner, repo)
		if err != nil {
			erroredSources++
			depsDevErr = err
			class := platform.ClassifyError(err)
			// Transient/rate-limit class from an external registry
			// marks the scan incomplete so the row gets re-collected
			// once the source recovers (v0.25.0).
			if class == platform.ClassTransient || class == platform.ClassRateLimit {
				scanIncomplete = true
			}
			if !errors.Is(err, context.Canceled) { // a stop serve mid-scan is not a failure (worklist §4)
				s.Logger.Warn("distribution: deps.dev fetch failed",
					"repo_id", repoID, "owner", owner, "repo", repo,
					"class", class.String(), "error", err)
			}
		} else {
			distributions = append(distributions, dd...)
		}
	}

	// Source 2: ecosyste.ms (external package registry, long-tail).
	//
	// CrossCheckSources gating: when false AND deps.dev returned
	// non-empty data, skip ecosyste.ms. Default true → always
	// query both so each writes its own (source-distinguished)
	// rows. The UNIQUE (repo_id, ecosystem, package_name, source)
	// constraint in repo_distribution makes two-source rows for the
	// same package legal — and useful for cross-checking.
	skipEcosystems := !s.CrossCheckSources && len(distributions) > 0
	if s.Ecosystems != nil && !skipEcosystems {
		enabledSources++
		em, err := s.Ecosystems.LookupPackages(ctx, repoGit)
		if err != nil {
			// v0.25.0: ErrCircuitOpen is a typed sentinel from the
			// ecosystems client indicating the source-level circuit
			// breaker is currently tripped and the call short-
			// circuited without consulting upstream. Treat it as a
			// "source unavailable" skip (NOT an error) — but mark
			// the scan incomplete so the row gets re-collected once
			// the breaker closes. The 10 repos that trip the breaker
			// in the first place ALSO go through this path on their
			// second attempt (the partial-scan rows get rotated to
			// history on the re-collection).
			if errors.Is(err, ecosystems.ErrCircuitOpen) {
				scanIncomplete = true
				s.Logger.Debug("distribution: ecosyste.ms skipped — circuit open, scan marked incomplete",
					"repo_id", repoID, "owner", owner, "repo", repo)
			} else {
				erroredSources++
				ecosystemsErr = err
				class := platform.ClassifyError(err)
				if class == platform.ClassTransient || class == platform.ClassRateLimit {
					scanIncomplete = true
				}
				if !errors.Is(err, context.Canceled) {
					s.Logger.Warn("distribution: ecosyste.ms fetch failed",
						"repo_id", repoID, "owner", owner, "repo", repo,
						"class", class.String(), "error", err)
				}
			}
		} else {
			distributions = append(distributions, em...)
		}
	}

	// When BOTH external registries failed in the same scan, emit
	// an ERROR-level log line with each source's error labeled as
	// its own slog key (NOT joined / aggregated). This is the
	// operator-mandated diagnostic visibility: per-source errors
	// while we build confidence the classification is right.
	bothExternalAttempted := s.DepsDev != nil && s.Ecosystems != nil && !skipEcosystems
	if bothExternalAttempted && depsDevErr != nil && ecosystemsErr != nil {
		s.Logger.Error("distribution: BOTH external registries failed (per-source detail follows)",
			"repo_id", repoID, "owner", owner, "repo", repo,
			"repo_git", platform.RedactURLUserinfo(repoGit),
			"deps_dev_class", platform.ClassifyError(depsDevErr).String(),
			"deps_dev_error", depsDevErr.Error(),
			"ecosystems_class", platform.ClassifyError(ecosystemsErr).String(),
			"ecosystems_error", ecosystemsErr.Error())
	}

	// Sources 3, 4, 5: GitHub (release assets, packages, manifests).
	// Errors here keep WARN level. The client answers a 403/404 (a
	// private repo, a missing OAuth scope, an archived or empty repo)
	// with nil, nil — those never reach these arms (worklist item 26); an
	// unsolicited 304 does reach them, as a non-answer (round 8);
	// what does is a rejected request or a NON-answer, and one non-answer
	// fails the scan (below), so the later GitHub arms are skipped once
	// one is recorded: their calls would be spent on a scan already lost.
	if s.GitHub != nil {
		// Release assets
		enabledSources++
		assets, err := s.GitHub.ListReleaseAssetExtensions(ctx, owner, repo)
		if err != nil {
			erroredSources++
			githubErrs = append(githubErrs, err)
			if githubListingIsNonAnswer(err) {
				githubNonAnswers = append(githubNonAnswers, err)
			}
			// Round-8 burn-down: a cancelled context is a `stop serve`, not a
			// defect. Only the log is suppressed — surrounding behaviour is
			// unchanged and the work is retried on the next cycle.
			if !errors.Is(err, context.Canceled) {
				s.Logger.Warn("distribution: github release assets failed",
					"repo_id", repoID, "owner", owner, "repo", repo, "error", err)
			}
		} else {
			distributions = append(distributions, assets...)
		}

		// GitHub Packages (best-effort)
		enabledSources++
		var pkgs []model.PackageDistribution
		err = nil // the previous arm's error was recorded there; a skipped call has none
		if len(githubNonAnswers) == 0 {
			pkgs, err = s.GitHub.ListRepoPackages(ctx, owner, repo)
		}
		if err != nil {
			erroredSources++
			githubErrs = append(githubErrs, err)
			if githubListingIsNonAnswer(err) {
				githubNonAnswers = append(githubNonAnswers, err)
			}
			// Round-8 burn-down: a cancelled context is a `stop serve`, not a
			// defect. Only the log is suppressed — surrounding behaviour is
			// unchanged and the work is retried on the next cycle.
			if !errors.Is(err, context.Canceled) {
				s.Logger.Warn("distribution: github packages failed",
					"repo_id", repoID, "owner", owner, "repo", repo, "error", err)
			}
		} else {
			distributions = append(distributions, pkgs...)
		}

		// Manifests + declared-name parsing
		enabledSources++
		var rawManifests []model.DistributionManifest
		err = nil
		if len(githubNonAnswers) == 0 {
			rawManifests, err = s.GitHub.ListRootManifests(ctx, owner, repo)
		}
		if err != nil {
			erroredSources++
			githubErrs = append(githubErrs, err)
			if githubListingIsNonAnswer(err) {
				githubNonAnswers = append(githubNonAnswers, err)
			}
			// Round-8 burn-down: a cancelled context is a `stop serve`, not a
			// defect. Only the log is suppressed — surrounding behaviour is
			// unchanged and the work is retried on the next cycle.
			if !errors.Is(err, context.Canceled) {
				s.Logger.Warn("distribution: github manifests failed",
					"repo_id", repoID, "owner", owner, "repo", repo, "error", err)
			}
		} else {
			for _, m := range rawManifests {
				if len(githubNonAnswers) > 0 {
					break // the scan is already lost (review round 1 of item 26)
				}
				// Best-effort: fetch content and parse declared
				// name. Failure to fetch any one manifest does NOT
				// drop the row — manifest_type alone is still
				// useful intent signal.
				content, fetchErr := s.GitHub.FetchManifestContent(ctx, owner, repo, m.ManifestPath)
				// pomWhy is why a pom.xml gets no declared name: the forge
				// gave no content for it, or the reader's own reason.
				var pomWhy manifest.PomNoName
				if fetchErr != nil {
					// An unreadable manifest would be stored with its declared
					// name blanked; a non-answer fails the scan instead (the
					// worker logs the scan error).
					if githubErrorIsNonAnswer(fetchErr) {
						githubNonAnswers = append(githubNonAnswers, fetchErr)
					}
					s.Logger.Debug("distribution: manifest content fetch failed",
						"repo_id", repoID, "path", m.ManifestPath, "error", fetchErr)
					pomWhy = pomNoContent
				} else if content != "" {
					// The readers are the manifest package's (0.30.5: one
					// owner for the declared name, which the analysis
					// reads from the clone with the same functions).
					m.PackageNameDeclared, pomWhy = manifest.DeclaredNameWhy(m.ManifestPath, content)
				} else {
					pomWhy = pomNoContent
				}
				if manifest.IsPomManifest(m.ManifestPath) {
					pomNames.add(pomWhy)
				}
				manifests = append(manifests, m)
			}
		}
	}

	// v0.29.55: a GitHub source that failed without an answer fails the
	// scan whatever the other sources returned (githubNonAnswers above), so
	// the stored snapshot is never replaced by a partial GitHub view.
	if len(githubNonAnswers) > 0 {
		return nil, nil, false, fmt.Errorf("github source failed without an answer; scan failed so the stored snapshot is kept: %w", errors.Join(githubNonAnswers...))
	}

	// v0.25.0 contract: otherwise (no GitHub non-answer, checked above),
	// fail the scan only when EVERY enabled source actually errored AND
	// no evidence was collected. Empty-but-clean responses from at
	// least one source, with no GitHub non-answer, represent the
	// truthful "this repo doesn't publish anywhere we can see"
	// answer — that's a success, last_run gets stamped, no
	// backoff, no 180-day sideline. The pre-v0.25.0 contract
	// (`len(errsList) > 0 && zero data` = failure) conflated this
	// with "sources we needed had transient failures" and stuck
	// legitimate-no-data repos in an indefinite retry loop until
	// the 10-strike sideline.
	//
	// Whenever this gate is reached, githubErrs holds no GitHub non-answer
	// or rejected listing (those returned above). With the real client the
	// only GitHub error left is a cancelled context (a `stop serve`), which
	// githubListingIsNonAnswer leaves out on purpose; the join keeps it so
	// the worker still sees the cancellation (PR #218 review A4).
	if enabledSources > 0 && erroredSources == enabledSources && len(distributions) == 0 && len(manifests) == 0 {
		allErrs := make([]error, 0, 2+len(githubErrs))
		if depsDevErr != nil {
			allErrs = append(allErrs, depsDevErr)
		}
		if ecosystemsErr != nil {
			allErrs = append(allErrs, ecosystemsErr)
		}
		allErrs = append(allErrs, githubErrs...)
		// Failed scan: complete is moot — the worker routes to
		// RecordDistributionFailure and doesn't touch
		// distribution_scan_complete. Return false defensively.
		return nil, nil, false, errors.Join(allErrs...)
	}

	// Success path. complete = !scanIncomplete. The store stamps
	// distribution_scan_complete with this value; the claim query
	// treats scan_complete=FALSE as immediately re-eligible.
	pomNames.log(s.Logger, repoID, owner, repo)
	return distributions, manifests, !scanIncomplete, nil
}

// pomNoContent is the scanner's own reason a pom.xml has no declared name,
// beside the reader's (manifest.PomNoNames): the forge gave no content for
// the file. That is a file over one megabyte (the Contents API sends none),
// an empty file, a 404 or a 403 for the file alone, and a rejected request
// for it.
const pomNoContent manifest.PomNoName = "no_content"

// pomNameCounts are the pom.xml files of one scan: how many there are, and
// how many were left without a declared name for each reason.
type pomNameCounts struct {
	poms    int
	unnamed map[manifest.PomNoName]int
}

// add counts one pom.xml: why is manifest.PomNamed for one with a name.
func (c *pomNameCounts) add(why manifest.PomNoName) {
	c.poms++
	if why == manifest.PomNamed {
		return
	}
	if c.unnamed == nil {
		c.unnamed = map[manifest.PomNoName]int{}
	}
	c.unnamed[why]++
}

// log writes ONE line for a scan that left a pom.xml without a declared
// name, and none for a scan that named every pom: the number of poms, the
// number left without a name, and a count for each reason that occurred,
// under the reason's own name (the fixed vocabulary of
// manifest.PomNoNames, and pomNoContent). A withheld name is otherwise
// seen only as an empty column; the line is what each reason is measured
// by. It is written for a scan whose rows are returned, never for one that
// failed: a failed scan stores nothing.
func (c *pomNameCounts) log(logger *slog.Logger, repoID int64, owner, repo string) {
	total := 0
	for _, n := range c.unnamed {
		total += n
	}
	if total == 0 {
		return
	}
	attrs := []any{"repo_id", repoID, "owner", owner, "repo", repo, "poms", c.poms, "unnamed", total}
	for _, why := range append(append([]manifest.PomNoName{}, manifest.PomNoNames...), pomNoContent) {
		if n := c.unnamed[why]; n > 0 {
			attrs = append(attrs, string(why), n)
		}
	}
	logger.Info("distribution: pom.xml files left without a declared name", attrs...)
}

// Healthy reports whether the CompositeScanner's external sources
// are currently in a healthy state. Returns false when ecosyste.ms
// is enabled AND its source-level circuit breaker is currently open
// — the DistributionWorker's dispatcher consults this before each
// claim and pauses while unhealthy, so we don't dispatch new repos
// into a known-bad upstream and end up stamping their cadence with
// partial-scan data.
//
// deps.dev does not (yet) have a source-level circuit breaker; if
// one is added in the future, OR its IsCircuitOpen() in here.
//
// v0.25.0.
func (s *CompositeScanner) Healthy() bool {
	if s.Ecosystems != nil && s.Ecosystems.IsCircuitOpen() {
		return false
	}
	return true
}

// githubErrorIsNonAnswer reports whether a GitHub source error says nothing
// about the repository, so the scan must fail rather than be stored: any
// error that is not an answer (platform.IsDefinitiveAnswer). Answers — 404,
// 410, a non-rate-limit 403, 204, the pagination cap — keep the
// pre-v0.29.55 treatment (routinely benign). A rejected request (400/422) is
// an answer HERE, for one manifest's content fetch; for a whole-source
// listing it is not (githubListingIsNonAnswer). An unsolicited 304 is
// a non-answer (review round 8 of items 22–25);
// a cancelled context is a shutdown, which the worker releases without a
// strike.
//
// An empty GitHub key pool ("no API keys configured") is a non-answer too,
// so a serve without GitHub keys strikes previously collected GitHub repos
// toward the sideline at the dispatcher's start rate (review round 5 on
// v0.29.55). Kept on purpose: nothing is replaced, whereas through v0.29.54
// the same scan wiped the repo's GitHub-sourced rows and stamped it complete
// for the full cadence; a refused, rate-limited or quarantined pool never
// errors here (Acquire waits).
func githubErrorIsNonAnswer(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	// A 304 the readers never solicited is a non-answer too (review round 8
	// of items 22–25): it says nothing about the repository, and read as
	// "empty" it wiped the snapshot the ETag bypass exists to protect.
	return !platform.IsDefinitiveAnswer(err)
}

// githubListingIsNonAnswer reports whether a WHOLE-SOURCE GitHub listing
// error (release assets, packages, root manifests) fails the scan: a
// non-answer (githubErrorIsNonAnswer), or a rejected request (400/422). A
// rejected listing is the forge's answer about the request, not about the
// repository's distributions (worklist item 25): as an answer it emptied
// those rows and stamped the scan complete. A rejected fetch of one
// manifest's content stays an answer for that file, so that arm uses
// githubErrorIsNonAnswer alone. One predicate for the three listing arms
// (PR #218 review A4, SR-17).
func githubListingIsNonAnswer(err error) bool {
	return githubErrorIsNonAnswer(err) || errors.Is(err, platform.ErrRequestRejected)
}
