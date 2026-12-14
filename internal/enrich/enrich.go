// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package enrich reads the files of the enrichment sources (summary/70,
// 5.6): CISA's catalogue of known exploited vulnerabilities, the EPSS
// daily score file, the bulk file of CVE records, and EUVD's exploited
// list (a page of it, and its one file of every entry). It only reads:
// fetching is the collector's, and what a read means for an advisory is the
// store's.
//
// Every reader here refuses a copy that is not whole and well formed
// (ErrInconsistent). The catalogue and the score file are applied as
// snapshots, so a truncated or substituted copy that parsed would clear
// what it lost (SR-5: a failed read clears nothing).
//
// It imports internal/model and nothing else of Aveloxis.
package enrich

import (
	"archive/zip"
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// ErrInconsistent says the copy read is not a whole, well-formed copy of the
// source's file. Nothing may be applied from it.
var ErrInconsistent = errors.New("the source's file is not whole or not well formed")

// ErrTooLarge says a part of the file is larger than the caller's bound.
var ErrTooLarge = errors.New("the source's file is larger than its bound")

func inconsistent(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInconsistent, fmt.Sprintf(format, args...))
}

// cveIDPattern is a CVE identifier as the CVE programme writes it: the
// year, then four or more digits.
var cveIDPattern = regexp.MustCompile(`^CVE-[0-9]{4}-[0-9]{4,}$`)

// IsCVEID reports whether id has the form of a CVE identifier.
func IsCVEID(id string) bool { return cveIDPattern.MatchString(id) }

// KEV is one read of CISA's catalogue.
type KEV struct {
	CatalogVersion string
	// Entries is the catalogue's own count of entries; IDs are their
	// distinct CVE identifiers, sorted.
	Entries int
	IDs     []string
}

// ParseKEV reads the catalogue and checks it against itself: its stated
// count equals its entries, there is at least one, and each names a CVE.
func ParseKEV(r io.Reader) (KEV, error) {
	var doc struct {
		CatalogVersion  string `json:"catalogVersion"`
		Count           *int   `json:"count"`
		Vulnerabilities []struct {
			CVEID string `json:"cveID"`
		} `json:"vulnerabilities"`
	}
	dec := json.NewDecoder(r)
	if err := dec.Decode(&doc); err != nil {
		return KEV{}, inconsistent("the catalogue does not decode: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return KEV{}, inconsistent("the catalogue is followed by more data")
	}
	if doc.Count == nil {
		return KEV{}, inconsistent("the catalogue states no count")
	}
	if n := len(doc.Vulnerabilities); n == 0 || n != *doc.Count {
		return KEV{}, inconsistent("the catalogue states %d entries and holds %d", *doc.Count, n)
	}
	seen := make(map[string]bool, len(doc.Vulnerabilities))
	k := KEV{CatalogVersion: doc.CatalogVersion, Entries: len(doc.Vulnerabilities)}
	for i, v := range doc.Vulnerabilities {
		if !IsCVEID(v.CVEID) {
			return KEV{}, inconsistent("entry %d of the catalogue names %q, not a CVE", i, v.CVEID)
		}
		if !seen[v.CVEID] {
			seen[v.CVEID] = true
			k.IDs = append(k.IDs, v.CVEID)
		}
	}
	sort.Strings(k.IDs)
	return k, nil
}

// EPSS is one read of a daily score file.
type EPSS struct {
	ModelVersion string
	ScoreDate    time.Time
	// Rows is every score row of the file; Scores are those the caller
	// asked to keep, in the file's order.
	Rows   int
	Scores []model.ExploitScore
}

// epssColumns is the file's column line.
const epssColumns = "cve,epss,percentile"

// ParseEPSS reads a daily score file, a gzip stream, to its end. The
// stream's own trailer (its checksum and length, which the reader checks at
// the end) is what proves the copy whole: the file's header carries a model
// version and a date, not a row count. keep chooses the scores returned;
// every row is checked and counted.
//
// maxDecompressed bounds what the stream may unpack to (review round 1,
// A5: only the compressed copy was bounded, and every row's identifier is
// remembered to refuse a repeat, so a small stream that unpacks to a great
// many rows grew without limit). More than it is ErrTooLarge.
func ParseEPSS(r io.Reader, keep func(id string) bool, maxDecompressed int64) (EPSS, error) {
	// A byte reader, so the gzip reader takes exactly its member and what
	// follows it can be looked at.
	br := bufio.NewReader(r)
	zr, err := gzip.NewReader(br)
	if err != nil {
		return EPSS{}, inconsistent("the score file is not a gzip stream: %v", err)
	}
	defer zr.Close()
	// One member: a second stream appended to the first is not the file,
	// and is refused below, not passed over.
	zr.Multistream(false)
	unpacked := &io.LimitedReader{R: zr, N: maxDecompressed + 1}
	tooLarge := func() error {
		return fmt.Errorf("%w: the score file unpacks to more than %d bytes", ErrTooLarge, maxDecompressed)
	}
	sc := bufio.NewScanner(unpacked)
	var e EPSS
	if !sc.Scan() {
		return EPSS{}, inconsistent("the score file is empty: %v", sc.Err())
	}
	head := sc.Text()
	if !strings.HasPrefix(head, "#") {
		return EPSS{}, inconsistent("the score file has no header line")
	}
	for _, part := range strings.Split(strings.TrimPrefix(head, "#"), ",") {
		k, v, _ := strings.Cut(part, ":")
		switch k {
		case "model_version":
			e.ModelVersion = v
		case "score_date":
			if e.ScoreDate, err = time.Parse(time.RFC3339, v); err != nil {
				return EPSS{}, inconsistent("the score file's date %q does not parse", v)
			}
		}
	}
	if e.ScoreDate.IsZero() {
		return EPSS{}, inconsistent("the score file's header gives no score date")
	}
	e.ScoreDate = e.ScoreDate.UTC()
	if !sc.Scan() || sc.Text() != epssColumns {
		return EPSS{}, inconsistent("the score file's columns are %q, want %q", sc.Text(), epssColumns)
	}
	seen := map[string]bool{}
	for sc.Scan() {
		line := sc.Text()
		f := strings.Split(line, ",")
		if len(f) != 3 || !IsCVEID(f[0]) {
			if unpacked.N <= 0 {
				return EPSS{}, tooLarge() // the row is where the bound cut the stream
			}
			return EPSS{}, inconsistent("score row %d is %q", e.Rows+1, line)
		}
		score, err1 := strconv.ParseFloat(f[1], 64)
		pct, err2 := strconv.ParseFloat(f[2], 64)
		if err1 != nil || err2 != nil || !(score >= 0 && score <= 1) || !(pct >= 0 && pct <= 1) {
			if unpacked.N <= 0 {
				return EPSS{}, tooLarge() // the bound cut the row inside a number
			}
			return EPSS{}, inconsistent("score row %d is %q: a score and a percentile from 0 to 1 are expected", e.Rows+1, line)
		}
		if seen[f[0]] {
			return EPSS{}, inconsistent("the score file scores %s twice", f[0])
		}
		seen[f[0]] = true
		e.Rows++
		if keep(f[0]) {
			e.Scores = append(e.Scores, model.ExploitScore{SourceID: f[0], Score: score, Percentile: pct})
		}
	}
	// The scanner stops on the stream's error, which is where a truncated
	// or corrupted copy is caught: the trailer was not reached or does not
	// match.
	if err := sc.Err(); err != nil {
		return EPSS{}, inconsistent("the score file's stream ends in an error: %v", err)
	}
	if unpacked.N <= 0 {
		return EPSS{}, tooLarge()
	}
	if e.Rows == 0 {
		return EPSS{}, inconsistent("the score file holds no score")
	}
	// The member ended cleanly; nothing may follow it. A second member is
	// what a concatenation of two days' files, or an appended stream,
	// looks like: not the file, so not applied.
	if _, perr := br.Peek(1); perr == nil {
		return EPSS{}, inconsistent("data follows the score file's gzip stream (a second stream, or bytes appended to it)")
	}
	return e, nil
}

// EUVDPage is one page of EUVD's exploited list.
type EUVDPage struct {
	// Total is the list's size as the page states it; Items the entries on
	// this page; IDs every identifier those entries carry (EUVD's own and
	// each alias).
	Total, Items int
	IDs          []string
}

// ParseEUVDPage reads one page of the search answer.
func ParseEUVDPage(r io.Reader) (EUVDPage, error) {
	var doc struct {
		Items []struct {
			ID      string `json:"id"`
			Aliases string `json:"aliases"`
		} `json:"items"`
		Total *int `json:"total"`
	}
	dec := json.NewDecoder(r)
	if err := dec.Decode(&doc); err != nil {
		return EUVDPage{}, inconsistent("the page does not decode: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return EUVDPage{}, inconsistent("the page is followed by more data")
	}
	if doc.Total == nil {
		return EUVDPage{}, inconsistent("the page states no total")
	}
	if len(doc.Items) > *doc.Total {
		return EUVDPage{}, inconsistent("the page holds %d entries and states a total of %d", len(doc.Items), *doc.Total)
	}
	p := EUVDPage{Total: *doc.Total, Items: len(doc.Items)}
	for i, it := range doc.Items {
		if strings.TrimSpace(it.ID) == "" {
			return EUVDPage{}, inconsistent("entry %d of the page has no identifier", i)
		}
		p.IDs = append(p.IDs, strings.TrimSpace(it.ID))
		// The aliases are one text, an identifier per line.
		for _, a := range strings.Split(it.Aliases, "\n") {
			if a = strings.TrimSpace(a); a != "" {
				p.IDs = append(p.IDs, a)
			}
		}
	}
	return p, nil
}

// EUVDDump is one read of EUVD's file of its whole exploited list.
type EUVDDump struct {
	// Entries is every entry of the file; IDs are the distinct identifiers
	// they carry (each entry's CVE and EUVD's own), sorted. The file
	// carries no other alias: an entry's GHSA identifier is on the paged
	// list only.
	Entries int
	IDs     []string
}

// ParseEUVDDump reads the file: one array of entries with nothing after
// it, at least one entry, each with an identifier, and each CVE identifier
// of the CVE programme's form. The file states no count and no version, so
// there is nothing to check its length against.
func ParseEUVDDump(r io.Reader) (EUVDDump, error) {
	var doc []struct {
		CVEID  string `json:"cveId"`
		EUVDID string `json:"euvdId"`
	}
	dec := json.NewDecoder(r)
	if err := dec.Decode(&doc); err != nil {
		return EUVDDump{}, inconsistent("the exploited list's file does not decode as one array of entries: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return EUVDDump{}, inconsistent("the exploited list's file is followed by more data")
	}
	if len(doc) == 0 {
		return EUVDDump{}, inconsistent("the exploited list's file holds no entry")
	}
	seen := make(map[string]bool, 2*len(doc))
	d := EUVDDump{Entries: len(doc)}
	for i, e := range doc {
		cve, own := strings.TrimSpace(e.CVEID), strings.TrimSpace(e.EUVDID)
		if cve == "" && own == "" {
			return EUVDDump{}, inconsistent("entry %d of the exploited list's file has no identifier", i)
		}
		if cve != "" && !IsCVEID(cve) {
			return EUVDDump{}, inconsistent("entry %d of the exploited list's file names %q, not a CVE", i, cve)
		}
		for _, id := range []string{cve, own} {
			if id != "" && !seen[id] {
				seen[id] = true
				d.IDs = append(d.IDs, id)
			}
		}
	}
	sort.Strings(d.IDs)
	return d, nil
}

// CVEArchive is one read of the bulk file of CVE records.
type CVEArchive struct {
	// States are the records the caller asked for, sorted by identifier.
	States []model.CVERecordState
	// Records is every record file the archive holds; Unreadable those
	// among the ones asked for (or whose name could not be told) that did
	// not decode or whose content names another record.
	Records, Unreadable int
	// Duplicates counts record files for an identifier an earlier file of
	// the archive already gave a state for: the first READABLE one in the
	// archive's order is the one kept, so the result does not depend on anything else (review
	// round 1, A5: both were handed on, and which state was stored was
	// the store's batch order).
	Duplicates int
}

// cveRecordMaxBytes bounds one record's JSON. Records are a few kilobytes;
// the largest in the list are a few megabytes (long affected-product
// lists). The bound is a refusal of a file that is not a record, not a
// tuning value.
const cveRecordMaxBytes = 64 << 20

// innerArchiveName is the archive the release file wraps.
const innerArchiveName = "cves.zip"

// CVEStatesFromArchive reads the state of each CVE record keep asks for
// from the bulk release file at archivePath: a zip that holds cves.zip
// (which is unpacked into workDir, bounded by innerMaxBytes, and removed
// before the return), or a plain zip of records. Record files are named
// by their identifier, so only the files asked for are opened.
//
// ctx ends the read: it is checked between records and inside the copy
// of the inner archive, so a stop of serve does not wait minutes for the
// file, and the unpacked copy is removed on the way out (review round 6:
// nothing here could be cancelled, and a graceful stop during the read
// left the files a kill leaves).
func CVEStatesFromArchive(ctx context.Context, archivePath, workDir string, keep func(id string) bool, innerMaxBytes int64) (res CVEArchive, err error) {
	outer, err := zip.OpenReader(archivePath)
	if err != nil {
		return CVEArchive{}, inconsistent("the CVE file is not a zip archive: %v", err)
	}
	// Opened for reading: a failed close loses nothing that was read.
	defer func() { _ = outer.Close() }()
	for _, f := range outer.File {
		if path.Base(f.Name) != innerArchiveName {
			continue
		}
		if int64(f.UncompressedSize64) > innerMaxBytes {
			return CVEArchive{}, fmt.Errorf("%w: %s states %d bytes, the bound is %d", ErrTooLarge, innerArchiveName, f.UncompressedSize64, innerMaxBytes)
		}
		// Not ":=" with err: inside this loop that would declare a NEW err
		// and the deferred join below would write to it, not to the
		// function's result (review round 1: 0.29.263 did exactly that,
		// and the caller got nil with the file left behind).
		innerPath, unpackErr := unpackTo(ctx, f, workDir, innerMaxBytes)
		if unpackErr != nil {
			return CVEArchive{}, unpackErr
		}
		// The unpacked file is hundreds of megabytes. One left behind at
		// every load fills the work directory, so a failed removal is an
		// error of the read, joined to whatever else went wrong (0.29.263:
		// it was discarded).
		defer func() {
			if rerr := removeUnpacked(innerPath); rerr != nil {
				err = errors.Join(err, rerr)
			}
		}()
		inner, openErr := zip.OpenReader(innerPath)
		if openErr != nil {
			return CVEArchive{}, inconsistent("%s inside the CVE file is not a zip archive: %v", innerArchiveName, openErr)
		}
		// Closed before the removal above runs (deferred later, run first).
		defer func() { _ = inner.Close() }()
		return cveStates(ctx, inner.File, keep)
	}
	return cveStates(ctx, outer.File, keep)
}

// removeUnpacked removes a file unpackTo wrote. A file that is already gone
// is not an error; any other failure is, with the path, so that whoever
// reads it knows what to delete.
func removeUnpacked(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("the unpacked CVE file %s could not be removed (delete it by hand): %w", path, err)
	}
	return nil
}

// unpackTo writes one archive entry to a new file in dir, refusing more
// than max bytes whatever the entry's header states.
func unpackTo(ctx context.Context, f *zip.File, dir string, max int64) (string, error) {
	src, err := f.Open()
	if err != nil {
		return "", inconsistent("opening %s: %v", f.Name, err)
	}
	defer src.Close()
	dst, err := os.CreateTemp(dir, "cves-*.zip")
	if err != nil {
		return "", err
	}
	n, err := io.Copy(dst, io.LimitReader(ctxReader{ctx, src}, max+1))
	cerr := dst.Close()
	switch {
	case err != nil && ctx.Err() != nil:
		// A stop, not a bad file: the context's own error, and the
		// partial copy removed.
		return "", errors.Join(ctx.Err(), removeUnpacked(dst.Name()))
	case err != nil:
		return "", errors.Join(inconsistent("unpacking %s: %v", f.Name, err), removeUnpacked(dst.Name()))
	case cerr != nil:
		return "", errors.Join(cerr, removeUnpacked(dst.Name()))
	case n > max:
		return "", errors.Join(fmt.Errorf("%w: %s is over %d bytes", ErrTooLarge, f.Name, max), removeUnpacked(dst.Name()))
	}
	return dst.Name(), nil
}

// ctxReader ends a read when its context does.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func cveStates(ctx context.Context, files []*zip.File, keep func(id string) bool) (CVEArchive, error) {
	var res CVEArchive
	given := map[string]bool{}
	for _, f := range files {
		if err := ctx.Err(); err != nil {
			return CVEArchive{}, err
		}
		id, isRecord := strings.CutSuffix(path.Base(f.Name), ".json")
		if !isRecord || !IsCVEID(id) {
			continue
		}
		res.Records++
		if !keep(id) {
			continue
		}
		if given[id] {
			res.Duplicates++
			continue
		}
		state, ok := cveRecordState(f, id)
		if !ok {
			res.Unreadable++
			continue
		}
		given[id] = true
		res.States = append(res.States, model.CVERecordState{CVEID: id, State: state})
	}
	if res.Records == 0 {
		return CVEArchive{}, inconsistent("the CVE file holds no record")
	}
	sort.Slice(res.States, func(i, j int) bool { return res.States[i].CVEID < res.States[j].CVEID })
	return res, nil
}

// cveRecordState reads one record's state. A file that does not decode, or
// whose record is not the one its name says, gives nothing: one bad record
// does not void the archive, and it is counted.
func cveRecordState(f *zip.File, id string) (string, bool) {
	rc, err := f.Open()
	if err != nil {
		return "", false
	}
	defer rc.Close()
	var doc struct {
		Meta struct {
			CVEID string `json:"cveId"`
			State string `json:"state"`
		} `json:"cveMetadata"`
	}
	if err := json.NewDecoder(io.LimitReader(rc, cveRecordMaxBytes)).Decode(&doc); err != nil {
		return "", false
	}
	if doc.Meta.CVEID != id || doc.Meta.State == "" {
		return "", false
	}
	return doc.Meta.State, true
}
