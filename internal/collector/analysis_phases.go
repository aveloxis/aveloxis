// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"log/slog"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// AnalysisPhases owns the settings of the three analysis-side phases of a
// repository's COLLECTION: the dependency analysis
// (AnalysisCollector.AnalyzeRepo), SBOM generation (GenerateAndStoreSBOMs)
// and the vulnerability scan (ScanVulnerabilities). The scheduler's job and
// `aveloxis collect --analysis` both build it with NewAnalysisPhases and
// run the phases through its methods, so those two cannot configure a
// phase differently.
//
// Left apart, each calling ScanVulnerabilities itself with the same config
// accessor: `aveloxis heal-vulnerabilities` and the scheduler's advisory
// re-link. Neither is a collection (no analysis, no SBOMs, a scope of
// their own), so they do not take this type. Its fields are exported for
// the tests of other packages; build it with the constructor (a pin in
// internal/db holds that for the analysis collector, not for a literal).
//
// The ORDER is analysis, SBOMs, scan. RunAll is that order for a caller with
// nothing in between; the scheduler calls the three methods itself because
// its scorecard and commit-resolution phases sit between analysis and SBOMs
// (TestAnalysisPhaseOrderIsTheSameInTheJobAndRunAll holds the two together).
type AnalysisPhases struct {
	// Store is where every phase reads and writes.
	Store *db.PostgresStore
	// Logger receives each phase's own lines.
	Logger *slog.Logger
	// CloneDir is the base directory of the bare clones the facade writes
	// (collection.repo_clone_dir): analysis checks a repository out of it.
	CloneDir string

	// TransitiveLockfiles, DevBuildDeps and GitHubActionsDeps are the
	// analysis collector's fields of the same names (see AnalysisCollector).
	TransitiveLockfiles bool
	DevBuildDeps        bool
	GitHubActionsDeps   bool
	// OwnPackageNamesCompare is the analysis collector's field of the same
	// name (0.30.5, collection.own_package_names_compare; measure only).
	OwnPackageNamesCompare bool
	// GitHubAPI is the key-pooled GitHub REST client for the libyear lookups
	// GitHub hosts; nil when no GitHub keys are loaded.
	GitHubAPI *platform.HTTPClient

	// OSVCache is the process's OSV answer cache; nil scans without one.
	OSVCache *OSVCache
	// ScanTransitive is the scan's transitive flag
	// (collection.vuln_scan_transitive through its accessor).
	ScanTransitive bool

	// RetainClone keeps analysis's temporary full clone and hands its path
	// to the caller in AnalysisResult.ClonePath; the caller then removes it.
	// The scheduler sets it (its scorecard phase reads that clone and
	// removes it); false, the default, removes the clone when analysis ends.
	RetainClone bool

	// The seams below replace a phase in a unit test; nil runs the real one.
	analyzeFn func(ctx context.Context, repoID int64) (*AnalysisResult, error)
	sbomsFn   func(ctx context.Context, repoID int64)
	scanFn    func(ctx context.Context, repoID int64) (*VulnerabilityResult, error)
	// attempts, when set, receives the "skipped for no clone" record in
	// place of Store; tempDir, when set, replaces the analysis collector's
	// temporary directory.
	attempts inventoryAttemptStore
	tempDir  string
}

// NewAnalysisPhases builds the phases' settings from the collection config:
// the one place a config value becomes a phase's setting. githubAPI and osv
// may be nil (no GitHub keys; no cache).
func NewAnalysisPhases(store *db.PostgresStore, logger *slog.Logger, cc *config.CollectionConfig, githubAPI *platform.HTTPClient, osv *OSVCache) *AnalysisPhases {
	// One read of the transitive knob, through its accessor (the one default
	// layer, SR-10): the lockfile closure analysis stores and the closure
	// the scan asks OSV about are the same setting.
	transitive := cc.VulnScanTransitiveValue()
	return &AnalysisPhases{
		Store:               store,
		Logger:              logger,
		CloneDir:            cc.RepoCloneDir,
		TransitiveLockfiles: transitive,
		DevBuildDeps:        cc.DevBuildDeps,
		GitHubActionsDeps:   cc.GitHubActionsDeps,
		// A bool whose zero value is its default (off): the field is the
		// one layer, as dev_build_deps is.
		OwnPackageNamesCompare: cc.OwnPackageNamesCompare,
		GitHubAPI:              githubAPI,
		OSVCache:               osv,
		ScanTransitive:         transitive,
	}
}

// SettingsAttrs is the phases' EFFECTIVE settings as log attributes: what
// each phase will use, after the config's defaults.
//
// own_package_names_compare (0.30.5) is among them only when it is ON: with
// the key off the line that carries these is the one 0.30.4 wrote.
func (p *AnalysisPhases) SettingsAttrs() []any {
	attrs := []any{
		"repo_clone_dir", p.CloneDir,
		"transitive_lockfiles", p.TransitiveLockfiles,
		"dev_build_deps", p.DevBuildDeps,
		"github_actions_deps", p.GitHubActionsDeps,
		"vuln_scan_transitive", p.ScanTransitive,
		"keyed_github_client", p.GitHubAPI != nil,
		"osv_cache", p.OSVCache != nil,
		"retain_clone", p.RetainClone,
	}
	if p.OwnPackageNamesCompare {
		attrs = append(attrs, "own_package_names_compare", true)
	}
	return attrs
}

// newCollector builds the analysis collector with the phases' settings: the
// one place they reach it.
func (p *AnalysisPhases) newCollector() *AnalysisCollector {
	ac := NewAnalysisCollector(p.Store, p.Logger, p.CloneDir)
	ac.RetainClone = p.RetainClone
	ac.TransitiveLockfiles = p.TransitiveLockfiles
	ac.DevBuildDeps = p.DevBuildDeps
	ac.GitHubActionsDeps = p.GitHubActionsDeps
	ac.OwnPackageNamesCompare = p.OwnPackageNamesCompare
	if p.GitHubAPI != nil {
		// Guarded: a nil *HTTPClient in the interface field would read as
		// a client and panic on the first lookup.
		ac.GitHubAPI = p.GitHubAPI
	}
	if p.tempDir != "" {
		ac.tempDir = p.tempDir
	}
	return ac
}

// Analyze runs the dependency analysis (dependencies, libyear, lockfiles,
// scc) on the repository's bare clone. With RetainClone the result's
// ClonePath names the temporary full clone, which the caller removes.
func (p *AnalysisPhases) Analyze(ctx context.Context, repoID int64) (*AnalysisResult, error) {
	if p.analyzeFn != nil {
		return p.analyzeFn(ctx, repoID)
	}
	return p.newCollector().AnalyzeRepo(ctx, repoID)
}

// SBOMs generates and stores the repository's CycloneDX and SPDX SBOMs. It
// returns nothing: a failure is logged where it happens and never fails the
// run.
func (p *AnalysisPhases) SBOMs(ctx context.Context, repoID int64) {
	if p.sbomsFn != nil {
		p.sbomsFn(ctx, repoID)
		return
	}
	GenerateAndStoreSBOMs(ctx, p.Store, repoID, p.Logger)
}

// Scan asks OSV about the repository's dependencies and stores the findings.
func (p *AnalysisPhases) Scan(ctx context.Context, repoID int64) (*VulnerabilityResult, error) {
	if p.scanFn != nil {
		return p.scanFn(ctx, repoID)
	}
	return ScanVulnerabilities(ctx, p.Store, repoID, p.Logger, p.OSVCache, p.ScanTransitive)
}

// AnalysisPhasesResult is what RunAll's phases returned, for the caller to
// log. SBOM generation returns nothing: it logs its own failures.
type AnalysisPhasesResult struct {
	// Analysis and AnalysisErr are Analyze's results; both are zero when
	// the analysis was skipped.
	Analysis    *AnalysisResult
	AnalysisErr error
	// SkippedNoClone: the repository has no bare clone, so the analysis
	// was not entered and the skip was recorded in the coverage record.
	SkippedNoClone bool
	// Scan and ScanErr are Scan's results.
	Scan    *VulnerabilityResult
	ScanErr error
	// Interrupted: the context ended before every phase had run.
	Interrupted bool
}

// RunAll runs the three phases for one repository in the scheduler's order,
// for a caller with nothing to run in between (`aveloxis collect
// --analysis`), and mirrors what the scheduler's job does around them:
//
//   - a repository with no bare clone is not analysed; the skip goes to the
//     coverage record (RecordAnalysisSkippedForNoClone) and SBOMs and the
//     scan still run;
//   - a phase that fails does not stop the ones after it: its error comes
//     back for the caller to log;
//   - a context that has ended stops the run before the next phase, and the
//     result says Interrupted (a shutdown is not a failure: a phase the
//     stop ended returns the context's error, which the caller passes
//     over; a phase that had FAILED before the stop is still the caller's
//     to log).
func (p *AnalysisPhases) RunAll(ctx context.Context, repoID int64) (out AnalysisPhasesResult) {
	defer func() { out.Interrupted = ctx.Err() != nil }()
	if ctx.Err() != nil {
		return out
	}
	if HasBareClone(p.CloneDir, repoID) {
		out.Analysis, out.AnalysisErr = p.Analyze(ctx, repoID)
	} else {
		out.SkippedNoClone = true
		p.recordSkippedForNoClone(ctx, repoID)
	}
	if ctx.Err() != nil {
		return out
	}
	p.SBOMs(ctx, repoID)
	if ctx.Err() != nil {
		return out
	}
	out.Scan, out.ScanErr = p.Scan(ctx, repoID)
	return out
}

// recordSkippedForNoClone writes the skip through the analysis's one attempt
// writer.
func (p *AnalysisPhases) recordSkippedForNoClone(ctx context.Context, repoID int64) {
	if p.attempts != nil {
		RecordAnalysisSkippedForNoClone(ctx, p.attempts, p.Logger, repoID)
		return
	}
	RecordAnalysisSkippedForNoClone(ctx, p.Store, p.Logger, repoID)
}
