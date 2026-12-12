// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package enrich

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

const kevGood = `{"title":"CISA Catalog of Known Exploited Vulnerabilities","catalogVersion":"2026.11.27",
 "dateReleased":"2026-11-27T18:03:12.5733Z","count":3,"vulnerabilities":[
 {"cveID":"CVE-2026-0002","dateAdded":"2026-11-27"},{"cveID":"CVE-2026-0001"},{"cveID":"CVE-2026-0002"}]}`

func TestParseKEV(t *testing.T) {
	k, err := ParseKEV(strings.NewReader(kevGood))
	if err != nil {
		t.Fatal(err)
	}
	if k.CatalogVersion != "2026.11.27" || !reflect.DeepEqual(k.IDs, []string{"CVE-2026-0001", "CVE-2026-0002"}) {
		t.Errorf("parsed %+v, want the version and the distinct identifiers, sorted", k)
	}
	if k.Entries != 3 {
		t.Errorf("Entries = %d, want 3 (the catalogue's own count, duplicates included)", k.Entries)
	}
	// A catalogue is applied as a snapshot, so a copy that is not whole
	// must never parse: it would clear what it lost.
	bad := map[string]string{
		"the stated count is above the entries": strings.Replace(kevGood, `"count":3`, `"count":4`, 1),
		"the stated count is below the entries": strings.Replace(kevGood, `"count":3`, `"count":2`, 1),
		"no count at all":                       strings.Replace(kevGood, `"count":3,`, ``, 1),
		"an entry without an identifier":        strings.Replace(kevGood, `{"cveID":"CVE-2026-0001"}`, `{"cveID":""}`, 1),
		"an identifier that is not a CVE":       strings.Replace(kevGood, `{"cveID":"CVE-2026-0001"}`, `{"cveID":"<html>"}`, 1),
		"an empty catalogue":                    `{"catalogVersion":"x","count":0,"vulnerabilities":[]}`,
		"cut short":                             kevGood[:len(kevGood)-40],
		"not JSON":                              "<html>maintenance</html>",
		"trailing data":                         kevGood + `{"count":0}`,
	}
	for name, body := range bad {
		if _, err := ParseKEV(strings.NewReader(body)); !errors.Is(err, ErrInconsistent) {
			t.Errorf("%s: err = %v, want ErrInconsistent", name, err)
		}
	}
}

func gz(t *testing.T, body string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

const epssGood = "#model_version:v2026.06.15,score_date:2026-11-28T12:00:21Z\ncve,epss,percentile\n" +
	"CVE-1999-0001,0.04753,0.92663\nCVE-1999-0002,0.27858,0.98534\nCVE-2026-0009,1,0\n"

func TestParseEPSS(t *testing.T) {
	keep := func(id string) bool { return id != "CVE-1999-0002" }
	e, err := ParseEPSS(bytes.NewReader(gz(t, epssGood)), keep, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if e.ModelVersion != "v2026.06.15" || !e.ScoreDate.Equal(time.Date(2026, 11, 28, 12, 0, 21, 0, time.UTC)) {
		t.Errorf("header: %+v", e)
	}
	if e.Rows != 3 {
		t.Errorf("Rows = %d, want 3: every row of the file is counted, kept or not", e.Rows)
	}
	want := []model.ExploitScore{{SourceID: "CVE-1999-0001", Score: 0.04753, Percentile: 0.92663}, {SourceID: "CVE-2026-0009", Score: 1, Percentile: 0}}
	if !reflect.DeepEqual(e.Scores, want) {
		t.Errorf("scores %+v, want %+v", e.Scores, want)
	}
	whole := gz(t, epssGood)
	bad := map[string][]byte{
		"cut short (no gzip trailer)":     whole[:len(whole)-6],
		"not gzip":                        []byte(epssGood),
		"no header line":                  gz(t, strings.SplitN(epssGood, "\n", 2)[1]),
		"a header without a score date":   gz(t, strings.Replace(epssGood, ",score_date:2026-11-28T12:00:21Z", "", 1)),
		"other columns":                   gz(t, strings.Replace(epssGood, "cve,epss,percentile", "cve,percentile,epss", 1)),
		"a score above one":               gz(t, strings.Replace(epssGood, "0.04753", "1.5", 1)),
		"a negative score":                gz(t, strings.Replace(epssGood, "0.04753", "-0.1", 1)),
		"a score that is not a number":    gz(t, strings.Replace(epssGood, "0.04753", "n/a", 1)),
		"a row with too few fields":       gz(t, strings.Replace(epssGood, "CVE-1999-0001,0.04753,0.92663", "CVE-1999-0001,0.04753", 1)),
		"an identifier that is not a CVE": gz(t, strings.Replace(epssGood, "CVE-1999-0001", "<html>", 1)),
		"no rows":                         gz(t, strings.Join(strings.SplitN(epssGood, "\n", 3)[:2], "\n")+"\n"),
		"the same CVE twice":              gz(t, epssGood+"CVE-1999-0001,0.5,0.5\n"),
		// Review round 1, A5: a second gzip member, and bytes that are
		// not gzip, after a member that is whole.
		"a second gzip member appended": append(append([]byte{}, whole...), gz(t, "CVE-1999-0003,0.5,0.5\n")...),
		"bytes appended to the stream":  append(append([]byte{}, whole...), 'x'),
	}
	for name, body := range bad {
		if _, err := ParseEPSS(bytes.NewReader(body), keep, 1<<20); !errors.Is(err, ErrInconsistent) {
			t.Errorf("%s: err = %v, want ErrInconsistent", name, err)
		}
	}
}

func TestParseEUVDPage(t *testing.T) {
	page := `{"items":[
	  {"id":"EUVD-2026-1","aliases":"GHSA-aaaa-bbbb-cccc\nCVE-2026-136716\n","exploitedSince":"Nov 27, 2026, 12:00:00 AM"},
	  {"id":"EUVD-2026-2","aliases":""},
	  {"id":"EUVD-2026-3"}],"total":1827}`
	p, err := ParseEUVDPage(strings.NewReader(page))
	if err != nil {
		t.Fatal(err)
	}
	if p.Total != 1827 || p.Items != 3 {
		t.Errorf("total %d items %d", p.Total, p.Items)
	}
	sort.Strings(p.IDs)
	if want := []string{"CVE-2026-136716", "EUVD-2026-1", "EUVD-2026-2", "EUVD-2026-3", "GHSA-aaaa-bbbb-cccc"}; !reflect.DeepEqual(p.IDs, want) {
		t.Errorf("identifiers %v, want %v", p.IDs, want)
	}
	for name, body := range map[string]string{
		"not JSON":              "<html>",
		"no total":              `{"items":[{"id":"EUVD-1"}]}`,
		"an item with no id":    `{"items":[{"aliases":"CVE-2026-1"}],"total":1}`,
		"more items than total": `{"items":[{"id":"EUVD-1"},{"id":"EUVD-2"}],"total":1}`,
		// 0.29.279: as the catalogue and the file are held to it.
		"data after the page": `{"items":[{"id":"EUVD-1"}],"total":1}{"items":[],"total":0}`,
	} {
		if _, err := ParseEUVDPage(strings.NewReader(body)); !errors.Is(err, ErrInconsistent) {
			t.Errorf("%s: err = %v, want ErrInconsistent", name, err)
		}
	}
}

// euvdDumpGood has the shapes the file showed on 2026-11-29: an entry with
// extra keys, one without an EUVD identifier, and (not seen in the file, but
// not refused) a CVE two entries share.
const euvdDumpGood = `[
 {"cveId":"CVE-2021-22555","euvdId":"EUVD-2021-9696","dateAdded":"2025-10-06","sources":["cisa_kev"]},
 {"cveId":" CVE-2026-0001 ","dateAdded":"2026-11-01","sources":["enisa"]},
 {"cveId":"CVE-2020-0002","euvdId":"EUVD-2020-7","vendorProject":"v","product":"p","vulnerabilityName":"n","sources":[]},
 {"cveId":"CVE-2020-0002","euvdId":"EUVD-2020-8"},
 {"euvdId":"EUVD-2019-3"}]`

func TestParseEUVDDump(t *testing.T) {
	d, err := ParseEUVDDump(strings.NewReader(euvdDumpGood))
	if err != nil {
		t.Fatal(err)
	}
	if d.Entries != 5 {
		t.Errorf("Entries = %d, want 5 (every entry of the file, a shared CVE included)", d.Entries)
	}
	want := []string{"CVE-2020-0002", "CVE-2021-22555", "CVE-2026-0001", "EUVD-2019-3", "EUVD-2020-7", "EUVD-2020-8", "EUVD-2021-9696"}
	if !reflect.DeepEqual(d.IDs, want) {
		t.Errorf("IDs = %v, want the distinct CVE and EUVD identifiers, trimmed and sorted: %v", d.IDs, want)
	}
	// The file's identifiers go into a snapshot, so a copy that is not the
	// file must never parse.
	bad := map[string]string{
		"not an array":               `{"items":[{"cveId":"CVE-2021-22555"}],"total":1}`,
		"not JSON":                   "<html>maintenance</html>",
		"cut short":                  euvdDumpGood[:len(euvdDumpGood)-20],
		"trailing data":              euvdDumpGood + `[]`,
		"an empty array":             `[]`,
		"null":                       `null`,
		"an entry with no id":        `[{"cveId":"CVE-2021-22555"},{"dateAdded":"2025-10-06","sources":["cisa_kev"]}]`,
		"an entry with blank ids":    `[{"cveId":"  ","euvdId":" "}]`,
		"a cveId that is not a CVE":  `[{"cveId":"<html>","euvdId":"EUVD-2021-9696"}]`,
		"a cveId cut short":          `[{"cveId":"CVE-2021-22"}]`,
		"an entry that is no object": `["CVE-2021-22555"]`,
	}
	for name, body := range bad {
		if _, err := ParseEUVDDump(strings.NewReader(body)); !errors.Is(err, ErrInconsistent) {
			t.Errorf("%s: err = %v, want ErrInconsistent", name, err)
		}
	}
}

func cveJSON(id, state string) string {
	return fmt.Sprintf(`{"dataType":"CVE_RECORD","cveMetadata":{"cveId":%q,"state":%q},"containers":{}}`, id, state)
}

func zipOf(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		f, err := w.Create(n)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(files[n])); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// The bulk file is a zip that holds cves.zip, which holds one JSON file per
// record. Only the records asked for are read; the rest are counted.
func TestCVEStatesFromArchive(t *testing.T) {
	inner := zipOf(t, map[string]string{
		"cves/2026/0xxx/CVE-2026-0001.json": cveJSON("CVE-2026-0001", "PUBLISHED"),
		"cves/2026/0xxx/CVE-2026-0002.json": cveJSON("CVE-2026-0002", "REJECTED"),
		"cves/2026/0xxx/CVE-2026-0003.json": cveJSON("CVE-2026-0003", "REJECTED"),
		"cves/2026/0xxx/CVE-2026-0004.json": "{not json",
		"cves/2026/0xxx/CVE-2026-0005.json": cveJSON("CVE-2026-9999", "PUBLISHED"), // the file's name and its record disagree
		"cves/2026/0xxx/CVE-2026-0006.json": cveJSON("CVE-2026-0006", "RESERVED"),
		"cves/delta.json":                   `{}`,
		"cves/deltaLog.json":                `[]`,
	})
	outer := zipOf(t, map[string]string{"cves.zip": string(inner)})
	dir := t.TempDir()
	path := filepath.Join(dir, "all.zip.zip")
	if err := os.WriteFile(path, outer, 0o600); err != nil {
		t.Fatal(err)
	}
	keep := func(id string) bool { return id != "CVE-2026-0003" }
	res, err := CVEStatesFromArchive(context.Background(), path, dir, keep, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.CVERecordState{{CVEID: "CVE-2026-0001", State: "PUBLISHED"}, {CVEID: "CVE-2026-0002", State: "REJECTED"},
		{CVEID: "CVE-2026-0006", State: "RESERVED"}}
	if !reflect.DeepEqual(res.States, want) {
		t.Errorf("states %+v, want %+v", res.States, want)
	}
	if res.Records != 6 || res.Unreadable != 2 {
		t.Errorf("records %d unreadable %d, want 6 record files and 2 unreadable (bad JSON; a name that is not its record)", res.Records, res.Unreadable)
	}
	left, _ := os.ReadDir(dir)
	if len(left) != 1 {
		t.Errorf("the working directory holds %d files after the read, want only the archive: the unpacked inner file is removed", len(left))
	}
	// The inner archive is unpacked to disk: its size is bounded.
	if _, err := CVEStatesFromArchive(context.Background(), path, dir, keep, 16); !errors.Is(err, ErrTooLarge) {
		t.Errorf("an inner archive over the bound: err = %v, want ErrTooLarge", err)
	}
	// A plain zip of records (no nesting) reads the same.
	plain := filepath.Join(dir, "plain.zip")
	if err := os.WriteFile(plain, inner, 0o600); err != nil {
		t.Fatal(err)
	}
	if res2, err := CVEStatesFromArchive(context.Background(), plain, dir, keep, 1<<20); err != nil || !reflect.DeepEqual(res2.States, want) {
		t.Errorf("plain archive: %+v, %v", res2, err)
	}
	// Not an archive, and an archive with no record at all, say nothing.
	junk := filepath.Join(dir, "junk.zip")
	if err := os.WriteFile(junk, []byte("<html>"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := CVEStatesFromArchive(context.Background(), junk, dir, keep, 1<<20); !errors.Is(err, ErrInconsistent) {
		t.Errorf("not a zip: err = %v, want ErrInconsistent", err)
	}
	empty := filepath.Join(dir, "empty.zip")
	if err := os.WriteFile(empty, zipOf(t, map[string]string{"readme.txt": "x"}), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := CVEStatesFromArchive(context.Background(), empty, dir, keep, 1<<20); !errors.Is(err, ErrInconsistent) {
		t.Errorf("no records: err = %v, want ErrInconsistent", err)
	}
}

// The score file is bounded by what it UNPACKS to (review round 1, A5):
// a small stream of a great many rows is refused as too large, at the
// bound and not after it, and a file just inside the bound is read.
func TestParseEPSSBoundsTheUnpackedSize(t *testing.T) {
	keep := func(string) bool { return false }
	var rows strings.Builder
	rows.WriteString("#model_version:v1,score_date:2026-11-28T12:00:21Z\ncve,epss,percentile\n")
	for i := 0; i < 5000; i++ {
		fmt.Fprintf(&rows, "CVE-2098-%05d,0.5,0.5\n", i)
	}
	body := rows.String()
	packed := gz(t, body)
	if len(packed)*4 > len(body) {
		t.Fatalf("fixture: %d bytes pack to %d, want a stream much smaller than what it unpacks to", len(body), len(packed))
	}
	if e, err := ParseEPSS(bytes.NewReader(packed), keep, int64(len(body))); err != nil || e.Rows != 5000 {
		t.Errorf("a file of exactly the bound: %d rows, %v; want it read", e.Rows, err)
	}
	for _, max := range []int64{int64(len(body)) - 1, int64(len(body)) / 2, 100} {
		if _, err := ParseEPSS(bytes.NewReader(packed), keep, max); !errors.Is(err, ErrTooLarge) {
			t.Errorf("a file of %d bytes under a bound of %d: %v, want ErrTooLarge", len(body), max, err)
		}
	}
}

// One identifier in two record files of the archive: the first in the
// archive's order is kept and the other counted (review round 1, A5).
func TestCVEStatesKeepTheFirstOfADuplicatedRecord(t *testing.T) {
	archive := zipOf(t, map[string]string{
		"a/CVE-2098-0001.json": `{"cveMetadata":{"cveId":"CVE-2098-0001","state":"PUBLISHED"}}`,
		"b/CVE-2098-0001.json": `{"cveMetadata":{"cveId":"CVE-2098-0001","state":"REJECTED"}}`,
		"b/CVE-2098-0002.json": `{"cveMetadata":{"cveId":"CVE-2098-0002","state":"REJECTED"}}`,
	})
	path := filepath.Join(t.TempDir(), "cves.zip")
	if err := os.WriteFile(path, archive, 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := CVEStatesFromArchive(context.Background(), path, t.TempDir(), func(string) bool { return true }, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.CVERecordState{{CVEID: "CVE-2098-0001", State: "PUBLISHED"}, {CVEID: "CVE-2098-0002", State: "REJECTED"}}
	if !reflect.DeepEqual(res.States, want) || res.Duplicates != 1 || res.Records != 3 {
		t.Errorf("states %+v, duplicates %d, records %d; want %+v, 1 and 3", res.States, res.Duplicates, res.Records, want)
	}
}
