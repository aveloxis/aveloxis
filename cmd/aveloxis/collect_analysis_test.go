// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// `collect --analysis` is off by default, and its help says what the phases
// contact and what collect does not run.
func TestCollectAnalysisFlagIsOffByDefaultAndSaysWhatItContacts(t *testing.T) {
	cfgPath := ""
	cmd := collectCmd(&cfgPath)
	flag := cmd.Flags().Lookup(collectAnalysisFlag)
	if flag == nil {
		t.Fatal("collect has no --analysis flag")
	}
	if flag.DefValue != "false" {
		t.Errorf("--analysis defaults to %q, want false: collect without it does what it always did", flag.DefValue)
	}
	for _, text := range []string{flag.Usage, cmd.Long} {
		for _, want := range []string{"OSV", "registries", "Scorecard"} {
			if !strings.Contains(text, want) {
				t.Errorf("the --analysis help must name %q (what the phases contact; what collect does not run): %q", want, text)
			}
		}
	}
}

// Without --analysis nothing of the phases is built or run: the phases
// value is nil unless the flag is set, and its one use is behind a nil
// check. With it, they run after every collection (CollectRepo returns no
// error to wait for; 0.29.283), through the scheduler's constructor, with no retained clone (scorecard,
// the clone's one reader, is not run by collect, so nothing would remove it).
func TestCollectRunsTheAnalysisPhasesOnlyWithTheFlag(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runCollect("))

	build := regexp.MustCompile(`var phases \*collector\.AnalysisPhases\s+if analysis \{`).FindStringIndex(body)
	if build == nil {
		t.Fatal("runCollect must declare a nil phases and build it only under `if analysis {`")
	}
	loop := strings.Index(body, "for _, repoURL := range repoURLs {")
	assign := strings.Index(body, "phases = collector.NewAnalysisPhases(store, logger, &cfg.Collection, analysisGitHubAPI, collector.NewOSVCache())")
	if loop < 0 || assign < build[1] || assign > loop {
		t.Fatal("the phases must be built once, inside the flag's block and before the repository loop, by collector.NewAnalysisPhases from the collection config")
	}
	if n := strings.Count(body, "phases = "); n != 1 {
		t.Errorf("phases is assigned at %d sites, want 1 (inside the flag's block)", n)
	}
	if !regexp.MustCompile(`if phases != nil \{\s+logCollectAnalysis\(logger, repoURL, phases\.RunAll\(ctx, repoID\)\)\s+\}`).MatchString(body) {
		t.Error("the phases must run after each collection when --analysis built them, and their results must be logged")
	}
	if strings.Contains(body, "RetainClone") {
		t.Error("collect must not retain the analysis clone: nothing in collect removes it")
	}
	// The effective settings are logged once, where they are used.
	settings := strings.Index(body, "phases.SettingsAttrs()...")
	if settings < assign || settings > loop {
		t.Error("the phases' effective settings must be logged once, after they are built and before the loop")
	}
	// The caller hands the flag through.
	if cmd := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func collectCmd(")); !strings.Contains(cmd, "runCollect(*cfgPath, args, full, useAugurKeys, analysis)") {
		t.Error("collectCmd must hand the --analysis flag to runCollect")
	}
}

// Every failure of a phase is logged; a shutdown is not logged as one.
func TestLogCollectAnalysisLogsFailuresButNotAShutdown(t *testing.T) {
	render := func(out collector.AnalysisPhasesResult) string {
		var buf bytes.Buffer
		logCollectAnalysis(slog.New(slog.NewTextHandler(&buf, nil)), "https://user:secret@github.com/o/r", out)
		return buf.String()
	}
	failed := errors.New("registry unreachable (test)")

	log := render(collector.AnalysisPhasesResult{AnalysisErr: failed, ScanErr: failed})
	if strings.Count(log, "level=WARN") != 2 || !strings.Contains(log, "analysis failed") || !strings.Contains(log, "vulnerability scan failed") {
		t.Errorf("a failed analysis and a failed scan must each be logged:\n%s", log)
	}
	if strings.Contains(log, "secret") {
		t.Errorf("the repository URL's credentials reached the log:\n%s", log)
	}

	log = render(collector.AnalysisPhasesResult{
		Analysis: &collector.AnalysisResult{Dependencies: 7},
		Scan:     &collector.VulnerabilityResult{TotalDepsScanned: 7, VulnsFound: 2},
	})
	if strings.Contains(log, "level=WARN") || !strings.Contains(log, "dependencies=7") || !strings.Contains(log, "vulns_found=2") {
		t.Errorf("a clean run logs its counts and no warning:\n%s", log)
	}

	log = render(collector.AnalysisPhasesResult{SkippedNoClone: true, Scan: &collector.VulnerabilityResult{}})
	if !strings.Contains(log, "level=WARN") || !strings.Contains(log, "no clone") {
		t.Errorf("an analysis skipped for a missing clone must be said:\n%s", log)
	}

	cancelled := fmt.Errorf("scan: %w", context.Canceled)
	if log := render(collector.AnalysisPhasesResult{Interrupted: true, AnalysisErr: cancelled, ScanErr: cancelled}); strings.Contains(log, "level=WARN") || strings.Contains(log, "level=ERROR") || strings.Contains(log, "failed") {
		t.Errorf("a shutdown was logged as a failure:\n%s", log)
	}
	// A phase cancelled while the run is alive was not stopped by the
	// operator: it failed, and is said (0.29.287: it was silent).
	if log := render(collector.AnalysisPhasesResult{AnalysisErr: cancelled, ScanErr: cancelled}); strings.Count(log, "level=WARN") != 2 || strings.Contains(log, "interrupted") {
		t.Errorf("phases cancelled under a live run must each be logged as failed, and nothing called interrupted:\n%s", log)
	}
	// No clone, then a stop before the SBOMs and the scan: the missing clone
	// is still a warning, and nothing is said to have run (0.29.285, 287).
	log = render(collector.AnalysisPhasesResult{SkippedNoClone: true, Interrupted: true})
	if strings.Count(log, "level=WARN") != 1 || strings.Contains(log, "ran on the stored") || !strings.Contains(log, "has no clone") || !strings.Contains(log, "interrupted before all of them ran") {
		t.Errorf("a missing clone followed by a stop:\n%s", log)
	}
	// No clone, the scan returned, and a stop landed after it: the scan DID
	// run, and that is said.
	log = render(collector.AnalysisPhasesResult{SkippedNoClone: true, Interrupted: true, Scan: &collector.VulnerabilityResult{}})
	if !strings.Contains(log, "ran on the stored") || !strings.Contains(log, "vulnerability scan complete") {
		t.Errorf("a missing clone, a scan that returned, then a stop:\n%s", log)
	}
	// A phase that had already failed when the stop came is still said
	// (0.29.283: the interrupt's line used to be the only one).
	log = render(collector.AnalysisPhasesResult{Interrupted: true, AnalysisErr: failed, ScanErr: cancelled})
	if strings.Count(log, "level=WARN") != 1 || !strings.Contains(log, "analysis failed") || !strings.Contains(log, "interrupted before all of them ran") {
		t.Errorf("a failed analysis followed by a stop: the failure and the interruption must both be said, the stopped scan not as a failure:\n%s", log)
	}
}
