// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// The loaders of the enrichment sources (summary/70, 5.6): CISA's
// catalogue of known exploited vulnerabilities, the EPSS daily score file,
// the bulk file of CVE records, and EUVD's exploited list.
//
// One shape for all four. A loader takes the source's lock (so that the
// operator's confirmation and a load never interleave), starts the
// source's first-load hold, fetches through the hardened request path of
// registry_boundary.go (its address rule, its redirect rule, a bound on
// the body), reads the file with internal/enrich, which refuses a copy
// that is not whole, and hands the result to the store, which derives the
// advisory facts and owes the stamps. A load that fails applies nothing:
// a failed read never clears (SR-5).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/enrich"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// The sources' addresses: vars so tests point them at their own servers.
// Their hosts are trusted by name (enrichmentHosts).
var (
	kevCatalogueURL = "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json"
	// epssCurrentURL answers with a redirect to the day's file.
	epssCurrentURL = "https://epss.empiricalsecurity.com/epss_scores-current.csv.gz"
	// cveReleaseLatestURL is the release list entry of the CVE list
	// repository, read without a key: the loader only needs the name and
	// address of one static file, once per load.
	cveReleaseLatestURL = platform.PublicGitHubAPIBase + "/repos/CVEProject/cvelistV5/releases/latest"
	euvdSearchURL       = "https://euvdservices.enisa.europa.eu/api/search"
	// euvdDumpURL is the one file of EUVD's whole exploited list: every
	// entry by its CVE and EUVD identifier, without the other aliases the
	// paged search carries.
	euvdDumpURL = "https://euvdservices.enisa.europa.eu/api/kev/dump"
)

// enrichmentHosts are the hosts the loaders are written against, trusted by
// name as the fixed registries are. A release file's download is a
// redirect to GitHub's file host, which is judged by the full
// outbound-address rule like any redirect target.
var enrichmentHosts = []string{
	"api.osv.dev", // the OSV client (vulnerability.go), on this path since 0.29.243
	"osv-vulnerabilities.storage.googleapis.com", // OSV's modified lists (advisory_feed.go)
	"www.cisa.gov",
	"epss.empiricalsecurity.com",
	"api.github.com",
	"github.com",
	"euvdservices.enisa.europa.eu",
}

// Bounds on what a loader reads. Each is a refusal of something that is
// not the source's file, set well above the file's size on 2026-11-28
// (given beside it), not a tuning value.
var (
	kevMaxBytes         int64 = 64 << 20  // 1.9 MB
	epssMaxBytes        int64 = 256 << 20 // 2.9 MB compressed
	cveArchiveMaxBytes  int64 = 4 << 30   // 676 MB
	cveInnerMaxBytes    int64 = 8 << 30   // the archive inside it, about the same
	euvdPageMaxBytes    int64 = 64 << 20  // 272 KB for 100 entries
	euvdDumpMaxBytes    int64 = 64 << 20  // 270 KB for 1,829 entries (2026-11-29)
	cveReleaseListBytes int64 = 4 << 20   // a few kilobytes
)

// euvdPageSize is the most entries the search answers with per page
// (a larger size is served as 100; read 2026-11-28).
var euvdPageSize = 100

// euvdMaxPages stops a walk whose total never comes: the list had 1,827
// entries on 2026-11-28, 19 pages; this is fifty times that.
const euvdMaxPages = 1000

// enrichDownloadTimeout bounds one bulk download. The largest file is the
// CVE list's, 676 MB; at one megabit per second, a slow link, that takes
// an hour and a half.
const enrichDownloadTimeout = 2 * time.Hour

// EnrichOptions is what a load is told by its caller.
type EnrichOptions struct {
	// Guard is the mass-clear guard for the snapshot sources.
	Guard db.ClearGuard
	// WorkDir is where a bulk download is kept while it is read; the
	// caller gives each process its own (two serve processes can share a
	// host). Empty means the system's temporary directory.
	WorkDir string
	// Catalogues, when not nil, is the configuration's list of
	// exploitation catalogues (collection.exploited_catalogues). A
	// confirmation is refused for a catalogue that is not in it: the
	// command would otherwise contact a source the operator switched off,
	// or never switched on, and leave a hold nothing ends (review round 1,
	// A3). nil: not checked (the scheduler passes only the plans it built).
	Catalogues []string
	// EPSSOff: the configuration switches the exploit-probability scores
	// off (collection.epss_scores). A confirmation of epss is refused
	// then, for the same reason (review round 2). False: not checked.
	EPSSOff bool
}

// EnrichOutcome says what a load did.
type EnrichOutcome struct {
	Source string
	// Skipped says why nothing was applied when that is not a failure:
	// another process is loading the source, or the source's file is the
	// one already applied.
	Skipped string
	// Stamp is what the applied file calls itself.
	Stamp string
	// Note says what an applied load went without, when that is not a
	// failure (EnrichEUVDFileNotRead). Empty otherwise.
	Note string
	Load db.AdvisoryFactLoad
}

// enrichStore is what the loaders need of the store.
type enrichStore interface {
	HoldAdvisorySourceLock(ctx context.Context, source string) (lock db.SourceLock, held bool, err error)
	GetAdvisorySourceState(ctx context.Context, source string) (db.AdvisorySourceState, error)
	// The writes take the source lock the load holds: each is fenced by
	// it (db.ErrSourceLoadSuperseded once another load claimed the source).
	RecordAdvisorySourceLoad(ctx context.Context, held db.SourceLock, source, stamp string, fileRows int) error
	StartAdvisorySourceHold(ctx context.Context, held db.SourceLock, source string) error
	EndAdvisorySourceHold(ctx context.Context, held db.SourceLock, source string) error
	ApplyExploitedSnapshot(ctx context.Context, held db.SourceLock, source string, ids []string, guard db.ClearGuard) (db.AdvisoryFactLoad, error)
	AddExploitedAssertions(ctx context.Context, held db.SourceLock, source string, ids []string) (db.AdvisoryFactLoad, error)
	ApplyExploitScores(ctx context.Context, held db.SourceLock, scores []model.ExploitScore, scoreDate time.Time, guard db.ClearGuard) (db.AdvisoryFactLoad, error)
	ApplyCVERecords(ctx context.Context, held db.SourceLock, recs []model.CVERecordState) (db.AdvisoryFactLoad, error)
	HeldSourceIDs(ctx context.Context) ([]string, error)
}

// Why a load applied nothing when that is not a failure.
const (
	EnrichBusy     = "another process is loading or confirming this source"
	EnrichSameFile = "the source's file is the one already applied"
	EnrichDeclined = "the confirmation was declined; nothing was applied"
)

// EnrichEUVDFileNotRead is the note of an EUVD load whose snapshot is the
// walk's alone.
const EnrichEUVDFileNotRead = "the file of the whole exploited list was not read; the snapshot is the paged walk's alone"

// errSameFile: the source's file is the one already applied.
var errSameFile = errors.New("the source's file is the one already applied")

// Where a failed load stopped, when that was at its apply or after it
// (VA-3, round 1 of the chunk-2 review: the loop reported every failure as
// "nothing was cleared", including a load whose apply had completed). A
// load that fails with neither stopped before its apply: nothing was
// applied and nothing cleared (a failed read may have added what it did
// read; it never clears).
var (
	// ErrEnrichApplyStopped: the apply began and did not complete. It
	// writes in batches, so what it wrote before it stopped stays, clears
	// included; the file is not recorded as applied, and the next load
	// applies the source's file again.
	ErrEnrichApplyStopped = errors.New("the apply stopped before it completed")
	// ErrEnrichApplied: the apply completed, clears included, and a step
	// after it failed (the error names which).
	ErrEnrichApplied = errors.New("the file was applied and a later step failed")
)

// loadStageError carries the stage a load stopped at beside its error,
// without changing the error's text: errors.Is finds either.
type loadStageError struct {
	stage error
	err   error
}

func (e *loadStageError) Error() string   { return e.err.Error() }
func (e *loadStageError) Unwrap() []error { return []error{e.err, e.stage} }

// sourceFile is a source's file after it was fetched and read whole: what
// it calls itself, its rows, and how to apply it under a guard. note is
// what the read went without, for the outcome (EnrichOutcome.Note). Both
// write under held, the source lock the load holds, which fences each of
// their transactions (db.HoldAdvisorySourceLock).
//
// additions is what a read that FAILED may still apply, returned beside
// its error: assertions to add, never a clear (EUVD's partial walk). The
// load applies it under its lock's confirmation, as it applies a whole
// file (VA-2, round 1 of the chunk-2 review: the reader added them itself,
// before any confirmation, so a load that had lost its lock still wrote).
type sourceFile struct {
	stamp     string
	rows      int
	note      string
	apply     func(ctx context.Context, held db.SourceLock, guard db.ClearGuard) (db.AdvisoryFactLoad, error)
	additions func(ctx context.Context, held db.SourceLock) (db.AdvisoryFactLoad, error)
}

// sourceReader fetches and reads a source's file. prev is the source's
// stored state. It returns errSameFile when the file is the one already
// applied and nothing asks for it to be measured again.
type sourceReader func(ctx context.Context, store enrichStore, logger *slog.Logger, prev db.AdvisorySourceState, opts EnrichOptions) (sourceFile, error)

// loadSource is the shape every loader shares. confirm is nil for an
// ordinary load. For the operator's confirmation it is asked, with the
// number of facts the file would clear measured against the store as it is
// now, whether to apply; the fetch, the measurement and the apply happen
// under the one hold of the source's lock, so no load lands between them.
//
// The lock is a database session's (db.HoldAdvisorySourceLock), held idle
// across the fetch, and can be lost while the load goes on (R2L-5). It is
// confirmed on its session before the apply (and before a failed read's
// additions), so a load that lost it applies nothing, and again before the
// file is recorded as applied: a lock lost during the apply leaves the file
// unrecorded, and the next load applies it again whole. A failure at the
// apply or after it carries its stage (ErrEnrichApplyStopped,
// ErrEnrichApplied), so its caller does not report that nothing was
// cleared.
//
// The apply itself runs on other connections, batch by batch, so a lock
// lost DURING it could let a second loader take the lock and apply at the
// same time (Copilot's review of PR #264). Taking the lock claims the
// source (the state row's load_generation), and every write the load makes
// is handed the lock and checks that claim in its own transaction: each
// fact batch, the read time, the held removals, the record and the
// first-load hold. A newer loader's claim waits for a write of this load
// in flight, and every write of this load after it is refused
// (db.ErrSourceLoadSuperseded): the load stops, records nothing, and the
// newer load's file is applied over what this one wrote before it.
func loadSource(ctx context.Context, store enrichStore, logger *slog.Logger, source string, opts EnrichOptions,
	read sourceReader, confirm func(stamp string, wouldClear int) bool) (EnrichOutcome, error) {
	out := EnrichOutcome{Source: source}
	lock, held, err := store.HoldAdvisorySourceLock(ctx, source)
	if err != nil {
		return out, fmt.Errorf("taking the lock of source %s: %w", source, err)
	}
	if !held {
		out.Skipped = EnrichBusy
		return out, nil
	}
	defer lock.Release()
	prev, err := store.GetAdvisorySourceState(ctx, source)
	if err != nil {
		return out, fmt.Errorf("reading the state of source %s: %w", source, err)
	}
	// Started once, by the first load ever; a later call finds it.
	if err := store.StartAdvisorySourceHold(ctx, lock, source); err != nil {
		return out, fmt.Errorf("starting the first-load hold of source %s: %w", source, err)
	}
	if confirm != nil {
		// A confirmation reads the file whatever its stamp.
		prev.Stamp, prev.HeldClears = "", 1
	}
	file, err := read(withRegistryLogger(ctx, logger), store, logger, prev, opts)
	if errors.Is(err, errSameFile) {
		out.Skipped, out.Stamp = EnrichSameFile, prev.Stamp
		return out, nil
	}
	if err != nil {
		// What the failed read did read is added, under the lock like
		// any apply. A shutdown asks nothing more.
		if file.additions != nil && ctx.Err() == nil {
			if cerr := lock.Confirm(ctx); cerr != nil {
				err = fmt.Errorf("%w (and its lock could not be confirmed held, so what was read was not added: %v)", err, cerr)
			} else if _, aerr := file.additions(ctx, lock); aerr != nil {
				err = fmt.Errorf("%w (and adding what was read failed: %v)", err, aerr)
			}
		}
		return out, fmt.Errorf("loading source %s: %w", source, err)
	}
	out.Stamp, out.Note = file.stamp, file.note
	guard := opts.Guard
	if confirm != nil {
		measure := guard
		measure.MeasureOnly = true
		would, err := file.apply(ctx, lock, measure)
		if err != nil {
			return out, fmt.Errorf("measuring what source %s would clear: %w", source, err)
		}
		out.Load = would
		if !confirm(file.stamp, would.HeldClears) {
			out.Skipped = EnrichDeclined
			return out, nil
		}
		guard.Confirmed = true
	}
	if err := lock.Confirm(ctx); err != nil {
		return out, fmt.Errorf("source %s: its lock could not be confirmed held before the apply, so nothing was applied: %w", source, err)
	}
	if out.Load, err = file.apply(ctx, lock, guard); err != nil {
		if errors.Is(err, db.ErrSourceLoadSuperseded) {
			return out, &loadStageError{ErrEnrichApplyStopped, fmt.Errorf("loading source %s: another load claimed the source during this one's apply, so it stopped; what it wrote before that claim stays, under the newer load's apply, and this file is not recorded as applied: %w", source, err)}
		}
		return out, &loadStageError{ErrEnrichApplyStopped, fmt.Errorf("loading source %s: its apply stopped before it completed; what it wrote stays, and the file is not recorded as applied, so the next load applies it again: %w", source, err)}
	}
	if err := lock.Confirm(ctx); err != nil {
		return out, &loadStageError{ErrEnrichApplied, fmt.Errorf("source %s: its lock could not be confirmed held after the apply, so the file is not recorded as applied and the next load applies it again: %w", source, err)}
	}
	if err := store.RecordAdvisorySourceLoad(ctx, lock, source, file.stamp, file.rows); err != nil {
		return out, &loadStageError{ErrEnrichApplied, fmt.Errorf("recording the load of source %s: %w", source, err)}
	}
	// The first load is complete: its held stamps may settle.
	if err := store.EndAdvisorySourceHold(ctx, lock, source); err != nil {
		return out, &loadStageError{ErrEnrichApplied, fmt.Errorf("ending the first-load hold of source %s: %w", source, err)}
	}
	if out.Load.HeldClears > 0 {
		logger.Error("an enrichment source's file would clear more advisory facts than the configured share; its additions were applied and its removals are HELD, so those facts may be stale. Review the source, then run: aveloxis advisory-sources confirm "+source,
			"source", source, "file", file.stamp, "removals_held", out.Load.HeldClears)
	}
	attrs := []any{"source", source, "file", file.stamp, "rows", file.rows,
		"added", out.Load.Added, "changed", out.Load.Changed, "cleared", out.Load.Cleared,
		"advisories_changed", out.Load.Advisories, "removals_held", out.Load.HeldClears}
	if out.Note != "" {
		attrs = append(attrs, "note", out.Note)
	}
	logger.Info("enrichment source loaded", attrs...)
	return out, nil
}

// ConfirmableSources are the sources whose removals can be held, and so
// confirmed: the ones applied as snapshots.
var ConfirmableSources = []string{db.SourceKEV, db.SourceEPSS, db.SourceEUVD}

// ConfirmSource is the operator's confirmation of a source whose removals
// are held (summary/70, 5.3): it fetches the source's CURRENT file, checks
// it, measures what it would clear against the store as it is now, asks
// confirm, and on yes applies it without the guard. No file is kept from
// the load that was held: applying an old one would undo newer additions.
func ConfirmSource(ctx context.Context, store enrichStore, logger *slog.Logger, source string, opts EnrichOptions,
	confirm func(stamp string, wouldClear int) bool) (EnrichOutcome, error) {
	var read sourceReader
	switch source {
	case db.SourceKEV:
		read = readKEV
	case db.SourceEPSS:
		read = readEPSS
	case db.SourceEUVD:
		read = readEUVD
	default:
		return EnrichOutcome{Source: source}, fmt.Errorf("%q has no removals to confirm; the sources that can are %v", source, ConfirmableSources)
	}
	if opts.Catalogues != nil && (source == db.SourceKEV || source == db.SourceEUVD) && !slices.Contains(opts.Catalogues, source) {
		return EnrichOutcome{Source: source}, fmt.Errorf("%q is not in collection.exploited_catalogues (%v), so it is not loaded and has nothing to confirm; nothing was contacted", source, opts.Catalogues)
	}
	if opts.EPSSOff && source == db.SourceEPSS {
		return EnrichOutcome{Source: source}, fmt.Errorf("%q is switched off (collection.epss_scores), so it is not loaded and has nothing to confirm; nothing was contacted", source)
	}
	return loadSource(ctx, store, logger, source, opts, read, confirm)
}

// fetchEnrichmentBytes reads one of the sources' small files whole, within
// max bytes.
func fetchEnrichmentBytes(ctx context.Context, rawURL string, max int64) ([]byte, error) {
	return fetchRegistryJSON(withRegistryBodyLimit(ctx, max), rawURL, "Accept: */*")
}

// fetchEnrichmentFile streams one of the sources' bulk files to a new file
// in dir, within max bytes and enrichDownloadTimeout, and returns its path.
// The caller removes it.
func fetchEnrichmentFile(ctx context.Context, rawURL, dir string, max int64) (string, error) {
	ctx, cancel := context.WithTimeout(withRegistryBulkBody(ctx), enrichDownloadTimeout)
	defer cancel()
	resp, err := doRegistryRequest(ctx, http.MethodGet, rawURL, "Accept: */*")
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	f, err := os.CreateTemp(dir, "aveloxis-enrich-*")
	if err != nil {
		return "", err
	}
	n, err := io.Copy(f, io.LimitReader(resp.Body, max+1))
	cerr := f.Close()
	platform.NoteResponseSize(registryLoggerFrom(ctx), "enrichment", rawURL, n)
	// A download that is given up is removed, and a removal that fails is
	// part of the error (review round 1, A6: these were discarded, and the
	// file is the CVE list's 676 MB archive).
	switch {
	case err != nil:
		return "", errors.Join(fmt.Errorf("downloading %s: %w", platform.RedactURLUserinfo(rawURL), err), removeDownloaded(f.Name()))
	case cerr != nil:
		return "", errors.Join(cerr, removeDownloaded(f.Name()))
	case n > max:
		return "", errors.Join(fmt.Errorf("%w (%d bytes): %s", errRegistryBodyTooLarge, max, platform.RedactURLUserinfo(rawURL)), removeDownloaded(f.Name()))
	}
	return f.Name(), nil
}

// LoadKEV loads CISA's catalogue as a snapshot of source "kev".
func LoadKEV(ctx context.Context, store enrichStore, logger *slog.Logger, opts EnrichOptions) (EnrichOutcome, error) {
	return loadSource(ctx, store, logger, db.SourceKEV, opts, readKEV, nil)
}

func readKEV(ctx context.Context, store enrichStore, _ *slog.Logger, prev db.AdvisorySourceState, _ EnrichOptions) (sourceFile, error) {
	{
		body, err := fetchEnrichmentBytes(ctx, kevCatalogueURL, kevMaxBytes)
		if err != nil {
			return sourceFile{}, err
		}
		kev, err := enrich.ParseKEV(bytes.NewReader(body))
		if err != nil {
			return sourceFile{}, err
		}
		// The version already applied changes nothing, unless removals
		// are held: then each load measures again and says so again.
		if kev.CatalogVersion != "" && kev.CatalogVersion == prev.Stamp && prev.HeldClears == 0 {
			return sourceFile{}, errSameFile
		}
		return sourceFile{stamp: kev.CatalogVersion, rows: kev.Entries, apply: func(ctx context.Context, held db.SourceLock, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
			return store.ApplyExploitedSnapshot(ctx, held, db.SourceKEV, kev.IDs, guard)
		}}, nil
	}
}

// LoadEPSS loads the day's score file. Scores are kept for identifiers the
// store carries; the file's completeness is the gzip stream's own trailer
// (enrich.ParseEPSS), a score date not older than the applied one, and a
// row count not below the floor: the previous file's rows less the guard's
// share. The file grows by a few hundred rows a day and lost none over the
// days measured (summary/73), so a file that has lost that share of its
// rows is not a whole file.
func LoadEPSS(ctx context.Context, store enrichStore, logger *slog.Logger, opts EnrichOptions) (EnrichOutcome, error) {
	return loadSource(ctx, store, logger, db.SourceEPSS, opts, readEPSS, nil)
}

func readEPSS(ctx context.Context, store enrichStore, _ *slog.Logger, prev db.AdvisorySourceState, opts EnrichOptions) (sourceFile, error) {
	{
		held, err := store.HeldSourceIDs(ctx)
		if err != nil {
			return sourceFile{}, fmt.Errorf("reading the identifiers the store carries: %w", err)
		}
		carried := make(map[string]bool, len(held))
		for _, id := range held {
			carried[id] = true
		}
		body, err := fetchEnrichmentBytes(ctx, epssCurrentURL, epssMaxBytes)
		if err != nil {
			return sourceFile{}, err
		}
		file, err := enrich.ParseEPSS(io.LimitReader(bytes.NewReader(body), epssMaxBytes), func(id string) bool { return carried[id] }, epssMaxBytes)
		if err != nil {
			return sourceFile{}, err
		}
		stamp := file.ScoreDate.Format(time.RFC3339)
		if prevDate, perr := time.Parse(time.RFC3339, prev.Stamp); perr == nil {
			switch {
			case file.ScoreDate.Before(prevDate):
				return sourceFile{}, fmt.Errorf("%w: the score file is dated %s, older than the one applied (%s)", enrich.ErrInconsistent, stamp, prev.Stamp)
			case file.ScoreDate.Equal(prevDate) && prev.HeldClears == 0:
				return sourceFile{}, errSameFile
			}
		}
		// The floor is for an ordinary load: a confirmation reads prev with
		// its stamp blanked, and the operator has looked at the source.
		if prev.Stamp != "" && opts.Guard.Share > 0 && float64(file.Rows) < float64(prev.FileRows)*(1-opts.Guard.Share) {
			return sourceFile{}, fmt.Errorf("%w: the score file has %d rows, the one applied before it had %d", enrich.ErrInconsistent, file.Rows, prev.FileRows)
		}
		return sourceFile{stamp: stamp, rows: file.Rows, apply: func(ctx context.Context, held db.SourceLock, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
			return store.ApplyExploitScores(ctx, held, file.Scores, file.ScoreDate, guard)
		}}, nil
	}
}

// LoadEUVD reads EUVD's exploited list from its two forms: the one file of
// every entry (each by its CVE and EUVD identifier) and the paged walk,
// which is what carries an entry's other aliases, its GHSA identifier above
// all. Every entry is asserted under source "euvd", whatever catalogue the
// file's own "sources" names.
//
// A walk that reads as many entries as the list states is a snapshot of the
// source: its identifiers with the file's. One that does not (a page
// failed, or the list changed under the walk) is not: absence from the
// pages read is not removal, so what was read, the file's identifiers
// included, is added, nothing is cleared, and the load is reported as
// failed.
//
// The file is an optional attempt. A file that cannot be fetched or is
// refused by its parser is logged at WARN and noted in the outcome
// (EnrichEUVDFileNotRead), and the walk alone decides the load, as it did
// before the file existed. The file alone is never a snapshot: it lacks
// the aliases, so applying it would clear every GHSA assertion.
func LoadEUVD(ctx context.Context, store enrichStore, logger *slog.Logger, opts EnrichOptions) (EnrichOutcome, error) {
	return loadSource(ctx, store, logger, db.SourceEUVD, opts, readEUVD, nil)
}

// readEUVDDump fetches and reads the file of the whole list. A shutdown is
// returned as the context's error; any other failure is the file's.
func readEUVDDump(ctx context.Context) (enrich.EUVDDump, error) {
	body, err := fetchEnrichmentBytes(ctx, euvdDumpURL, euvdDumpMaxBytes)
	if err != nil {
		return enrich.EUVDDump{}, err
	}
	return enrich.ParseEUVDDump(bytes.NewReader(body))
}

// unionIDs is the distinct identifiers of the lists, in the order first
// seen.
func unionIDs(lists ...[]string) []string {
	var out []string
	seen := map[string]bool{}
	for _, ids := range lists {
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				out = append(out, id)
			}
		}
	}
	return out
}

func readEUVD(ctx context.Context, store enrichStore, logger *slog.Logger, _ db.AdvisorySourceState, _ EnrichOptions) (sourceFile, error) {
	{
		note := ""
		dump, dumpErr := readEUVDDump(ctx)
		if dumpErr != nil {
			// A shutdown is not the file's failure: nothing more is asked.
			if ctx.Err() != nil {
				return sourceFile{}, fmt.Errorf("reading the exploited list's file: %w", ctx.Err())
			}
			if errors.Is(dumpErr, context.Canceled) {
				return sourceFile{}, fmt.Errorf("reading the exploited list's file: %w", dumpErr)
			}
			// Nothing of a refused file is used.
			dump, note = enrich.EUVDDump{}, EnrichEUVDFileNotRead
			logger.Warn("EUVD's file of its whole exploited list was not read; the load goes on with the paged walk alone, so an entry the walk does not show is not asserted by this load",
				"source", db.SourceEUVD, "url", platform.RedactURLUserinfo(euvdDumpURL), "reason", dumpErr)
		}
		var walked []string
		items, total := 0, -1
		var walkErr error
		for page := 0; page < euvdMaxPages; page++ {
			q := url.Values{"exploited": {"true"}, "size": {strconv.Itoa(euvdPageSize)}, "page": {strconv.Itoa(page)}}
			body, err := fetchEnrichmentBytes(ctx, euvdSearchURL+"?"+q.Encode(), euvdPageMaxBytes)
			if err != nil {
				walkErr = fmt.Errorf("page %d: %w", page, err)
				break
			}
			p, err := enrich.ParseEUVDPage(bytes.NewReader(body))
			if err != nil {
				walkErr = fmt.Errorf("page %d: %w", page, err)
				break
			}
			total = p.Total
			items += p.Items
			walked = append(walked, p.IDs...)
			if p.Items == 0 || items >= total {
				break
			}
		}
		if walkErr == nil && items != total {
			walkErr = fmt.Errorf("%w: the walk read %d entries and the list states %d", enrich.ErrInconsistent, items, total)
		}
		// A list that states no entry at all is not a snapshot to apply:
		// it would clear every assertion of the source (review round 1,
		// A4; the KEV parser refuses an empty catalogue for the same
		// reason). Not checked: that the entries read are distinct. The
		// identifiers kept are each entry's CVE aliases, which two entries
		// may share, so a count of distinct ones says nothing about the
		// walk; a list that shifts under it is not detected. Not checked
		// either: the file's entries against the walk's total. They are
		// two reads at two moments, the file states no count, and the
		// store's mass-clear guard is what answers for removals.
		if walkErr == nil && total == 0 {
			walkErr = fmt.Errorf("%w: the list states no entry", enrich.ErrInconsistent)
		}
		// What the walk read, then what only the file gave.
		ids := unionIDs(walked, dump.IDs)
		if walkErr != nil {
			// What the file and the walk did read is added (never a
			// clear) by the load, under its lock (loadSource).
			var failed sourceFile
			if len(ids) > 0 {
				failed.additions = func(ctx context.Context, held db.SourceLock) (db.AdvisoryFactLoad, error) {
					return store.AddExploitedAssertions(ctx, held, db.SourceEUVD, ids)
				}
			}
			return failed, fmt.Errorf("the walk did not complete, so nothing was cleared: %w", walkErr)
		}
		return sourceFile{stamp: strconv.Itoa(total) + " entries", rows: items, note: note, apply: func(ctx context.Context, held db.SourceLock, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
			return store.ApplyExploitedSnapshot(ctx, held, db.SourceEUVD, ids, guard)
		}}, nil
	}
}

// cveAllRecordsSuffix ends the name of the release file that holds every
// record (the others are an hour's changes and the notes).
const cveAllRecordsSuffix = "_all_CVEs_at_midnight.zip.zip"

// LoadCVERecords loads the state of the CVE records the store's advisories
// carry, from the CVE list's bulk release file.
func LoadCVERecords(ctx context.Context, store enrichStore, logger *slog.Logger, opts EnrichOptions) (EnrichOutcome, error) {
	return loadSource(ctx, store, logger, db.SourceCVE, opts, readCVERecords, nil)
}

func readCVERecords(ctx context.Context, store enrichStore, logger *slog.Logger, prev db.AdvisorySourceState, opts EnrichOptions) (sourceFile, error) {
	{
		// A GitHub REST request like any other: it pins the API version.
		body, err := fetchRegistryJSON(withRegistryBodyLimit(ctx, cveReleaseListBytes), cveReleaseLatestURL,
			"Accept: application/vnd.github+json", "X-GitHub-Api-Version: "+platform.GitHubAPIVersion)
		if err != nil {
			return sourceFile{}, err
		}
		var release struct {
			Assets []struct {
				Name string `json:"name"`
				URL  string `json:"browser_download_url"`
			} `json:"assets"`
		}
		if err := json.Unmarshal(body, &release); err != nil {
			return sourceFile{}, fmt.Errorf("%w: the release entry does not decode: %v", enrich.ErrInconsistent, err)
		}
		name, fileURL := "", ""
		for _, a := range release.Assets {
			if strings.HasSuffix(a.Name, cveAllRecordsSuffix) {
				name, fileURL = a.Name, a.URL
			}
		}
		if fileURL == "" {
			return sourceFile{}, fmt.Errorf("%w: the latest release lists no file named *%s", enrich.ErrInconsistent, cveAllRecordsSuffix)
		}
		if name == prev.Stamp {
			return sourceFile{}, errSameFile
		}
		held, err := store.HeldSourceIDs(ctx)
		if err != nil {
			return sourceFile{}, fmt.Errorf("reading the identifiers the store carries: %w", err)
		}
		carried := make(map[string]bool, len(held))
		for _, id := range held {
			carried[id] = true
		}
		path, err := fetchEnrichmentFile(ctx, fileURL, opts.WorkDir, cveArchiveMaxBytes)
		if err != nil {
			return sourceFile{}, err
		}
		// The archive is removed whatever the read gave. A removal that
		// fails does not undo a read that succeeded, so it is logged here,
		// with the path, and not returned.
		defer func() {
			if rerr := removeDownloaded(path); rerr != nil {
				logger.Warn("the downloaded CVE release file could not be removed; it is several hundred megabytes and one is left at each load until it is deleted", "error", rerr)
			}
		}()
		archive, err := enrich.CVEStatesFromArchive(ctx, path, opts.WorkDir, func(id string) bool { return carried[id] }, cveInnerMaxBytes)
		if err != nil {
			return sourceFile{}, err
		}
		if archive.Unreadable > 0 {
			logger.Warn("some CVE records the store's advisories carry could not be read from the release file; their stored state is unchanged",
				"file", name, "unreadable", archive.Unreadable, "read", len(archive.States))
		}
		if archive.Duplicates > 0 {
			logger.Warn("the CVE release file holds more than one record file for some identifiers; the first readable one of each in the file's order was used and the others were not",
				"file", name, "duplicates", archive.Duplicates)
		}
		return sourceFile{stamp: name, rows: archive.Records, apply: func(ctx context.Context, held db.SourceLock, _ db.ClearGuard) (db.AdvisoryFactLoad, error) {
			return store.ApplyCVERecords(ctx, held, archive.States)
		}}, nil
	}
}

// removeDownloaded removes a file fetchEnrichmentFile wrote. A file that is
// already gone is not an error; any other failure names the path.
func removeDownloaded(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("the downloaded file %s could not be removed (delete it by hand): %w", path, err)
	}
	return nil
}
