// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — scancode.go provides scancode JSON output
// parsing and ingest into aveloxis_scan tables.
//
// The actual scancode subprocess invocation lives in
// scancode_worker.go (v0.21.0). Pre-v0.21.0 this file also owned
// the subprocess invocation + a 2-slot package-level semaphore +
// a 30-day inline skip check; all of that moved into the
// ScancodeWorker pool after the 2026-05-14 incident showed the
// semaphore stalled 177 of 180 collection workers for 7+ hours.
// See docs/architecture/scancode.md for the architectural
// rationale and the four-state recovery table.
//
// What stays here:
//   - The scancode JSON output struct definitions (scancodeOutput,
//     scancodeHeader, scancodeFile) — these are the wire format
//     scancode emits to its --json output file.
//   - hasFindings(f) — returns true if a parsed file entry has any
//     detection worth persisting.
//   - ingestScancodeOutput — parses the JSON output file at the
//     given path and writes the results to aveloxis_scan tables
//     (with history rotation). Called from scancode_worker.runOne
//     after cmd.Wait() succeeds, and from the recovery monitor for
//     orphaned scans that exited while aveloxis was down.
package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/aveloxis/aveloxis/internal/db"
)

// scancodeOutputMaxBytes is the largest scancode report that is ingested.
// PROVISIONAL, and from an estimate, not from a report: a record was taken
// to be about 1.5 KB per file with one finding (a synthetic record; real
// ones carry every match and are larger), by which the Linux kernel's some
// 80,000 files make a report of about 120 MB, and 256 MiB is twice that,
// or some 183,000 files of one finding each. It is to be sized again on
// the largest reports a fleet has produced (the vulnerability program's
// chunk 3 takes this with the worker's other memory bounds). Ingestion holds about two and a half times the report (its
// text, then the decoded records and the rows made of them), so the bound
// on what one ingestion holds is about 640 MiB. Past it the repository's
// scan fails by name and its previous results stand.
const scancodeOutputMaxBytes = 256 << 20

// decodeScancodeReport reads and decodes a report no larger than
// scancodeOutputMaxBytes. The file's text is released when this returns:
// the decoded report holds its own copies.
func decodeScancodeReport(outputPath string) (scancodeOutput, error) {
	var raw scancodeOutput
	data, err := readToolOutputWithin(outputPath, scancodeOutputMaxBytes)
	if err != nil {
		return raw, fmt.Errorf("reading scancode output: %w", err)
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return raw, fmt.Errorf("parsing scancode output: %w", err)
	}
	return raw, nil
}

// errScancodeResultNotStored marks an error of ingestScancodeOutput that
// came from the write: the result was read and decoded, and the store
// refused its rows or could not be reached. The result itself is good, and
// another ingest of the same file can succeed. Every other error of the
// ingest says the result could not be read (it is missing, past the size
// bound, or does not decode), or that the context had ended before it began.
//
// A caller tells the two apart with errors.Is, never by the error's text.
// The recovery of a result an earlier process left keeps the result on this
// error and clears it on the others (recoverOrphans, monitorOrphan).
var errScancodeResultNotStored = errors.New("the scancode result was read but could not be stored")

// ingestScancodeOutput parses a scancode JSON output file and
// writes scancode_scans + scancode_file_results, rotating any
// previous results to the *_history tables first. Returns the
// scancode binary version that produced the output (from the
// JSON's headers).
//
// An error from the write wraps errScancodeResultNotStored.
//
// Safe to call from multiple goroutines on different repoIDs
// because all writes target rows keyed by repoID with appropriate
// per-row history rotation.
func ingestScancodeOutput(ctx context.Context, store ScancodeStore, repoID int64, outputPath string, logger *slog.Logger) (string, error) {
	if ctx.Err() != nil {
		// Cheap early-out. The rotate-then-insert WINDOW this guard was
		// written for (pass 39) is closed by ReplaceScancodeSnapshot,
		// which rotates and re-inserts in ONE transaction — so a
		// cancellation can no longer leave the repo with a rotated-away
		// snapshot and nothing current. Skipping the file read and the
		// parse on a dead ctx is all this still buys.
		return "", ctx.Err()
	}
	// The report holds one record per file with a finding, so its size is
	// the repository's to choose, and this runs in the process every
	// collection worker shares: it is taken up to scancodeOutputMaxBytes
	// and refused, by name, past it (0.29.215; a million small files with
	// a copyright line each made a 1.5 GB report and 3.3 GiB resident).
	raw, err := decodeScancodeReport(outputPath)
	if err != nil {
		return "", err
	}

	var version string
	var duration float64
	var filesScanned int
	if len(raw.Headers) > 0 {
		version = raw.Headers[0].ToolVersion
		duration = raw.Headers[0].Duration
		if raw.Headers[0].ExtraData.FilesCount > 0 {
			filesScanned = raw.Headers[0].ExtraData.FilesCount
		}
	}

	var filesWithFindings int
	for _, f := range raw.Files {
		if f.Type != "file" {
			continue
		}
		if hasFindings(f) {
			filesWithFindings++
		}
	}

	var dbRows []*db.ScancodeFileRow
	for _, f := range raw.Files {
		if f.Type != "file" || !hasFindings(f) {
			continue
		}
		copyrightsJSON, _ := json.Marshal(f.Copyrights)
		holdersJSON, _ := json.Marshal(f.Holders)
		licenseDetJSON, _ := json.Marshal(f.LicenseDetections)
		packageJSON, _ := json.Marshal(f.PackageData)
		errorsJSON, _ := json.Marshal(f.ScanErrors)
		dbRows = append(dbRows, &db.ScancodeFileRow{
			Path:                          db.StripScancodeRootPrefix(f.Path),
			FileType:                      f.FileType,
			ProgrammingLanguage:           f.ProgrammingLanguage,
			DetectedLicenseExpression:     f.DetectedLicenseExpression,
			DetectedLicenseExpressionSPDX: f.DetectedLicenseExpressionSPDX,
			PercentageOfLicenseText:       f.PercentageOfLicenseText,
			Copyrights:                    copyrightsJSON,
			Holders:                       holdersJSON,
			LicenseDetections:             licenseDetJSON,
			PackageData:                   packageJSON,
			ScanErrors:                    errorsJSON,
		})
	}

	// Rotation and both inserts in ONE transaction. Three independent
	// transactions left a window — widest across the per-finding file
	// inserts — where a cancellation or failure after the rotation
	// committed left the repo with its previous snapshot deleted and
	// nothing current, until a full re-scan 180 days later. The ctx
	// check at the top of this function only prevents STARTING the
	// sequence; it never covered the middle (Copilot, v0.28.19).
	scanID, err := store.ReplaceScancodeSnapshot(ctx, repoID, db.ScancodeScanMeta{
		Version:           version,
		FilesScanned:      filesScanned,
		FilesWithFindings: filesWithFindings,
		DurationSecs:      duration,
	}, dbRows)
	if err != nil {
		return version, fmt.Errorf("%w: replacing scancode snapshot: %w", errScancodeResultNotStored, err)
	}
	logger.Debug("scancode scan recorded", "repo_id", repoID, "scan_id", scanID)
	return version, nil
}

// hasFindings returns true if a scancode file entry has any
// detection worth recording. Pre-v0.21.0 this was conservative
// (excluded files with only license-text-percentage signals); kept
// as-is for behavioral parity with existing scancode_file_results
// rows.
func hasFindings(f scancodeFile) bool {
	return f.DetectedLicenseExpression != "" ||
		len(f.Copyrights) > 0 ||
		len(f.PackageData) > 0
}

// scancodeOutput is the top-level JSON structure from
// `scancode --json`.
type scancodeOutput struct {
	Headers []scancodeHeader `json:"headers"`
	Files   []scancodeFile   `json:"files"`
}

type scancodeHeader struct {
	ToolName    string   `json:"tool_name"`
	ToolVersion string   `json:"tool_version"`
	Duration    float64  `json:"duration"`
	Errors      []string `json:"errors"`
	ExtraData   struct {
		FilesCount int `json:"files_count"`
	} `json:"extra_data"`
}

type scancodeFile struct {
	Path                          string            `json:"path"`
	Type                          string            `json:"type"`
	FileType                      string            `json:"file_type"`
	ProgrammingLanguage           string            `json:"programming_language"`
	DetectedLicenseExpression     string            `json:"detected_license_expression"`
	DetectedLicenseExpressionSPDX string            `json:"detected_license_expression_spdx"`
	PercentageOfLicenseText       float64           `json:"percentage_of_license_text"`
	Copyrights                    []json.RawMessage `json:"copyrights"`
	Holders                       []json.RawMessage `json:"holders"`
	LicenseDetections             []json.RawMessage `json:"license_detections"`
	PackageData                   []json.RawMessage `json:"package_data"`
	ScanErrors                    []json.RawMessage `json:"scan_errors"`
}
