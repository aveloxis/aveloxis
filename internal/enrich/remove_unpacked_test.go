// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package enrich

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A file the unpack wrote is removed; one already gone is not an error;
// one that cannot be removed is an error that names the path (0.29.263:
// the removals were unchecked, so a file of hundreds of megabytes could be
// left at every load with no word).
func TestRemoveUnpacked(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "cves-1.zip")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeUnpacked(file); err != nil {
		t.Fatalf("removing a file: %v", err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Error("the file is still there")
	}
	if err := removeUnpacked(file); err != nil {
		t.Errorf("a file already gone: %v, want no error", err)
	}
	// What os.Remove refuses on every platform and for every user: a
	// directory that is not empty.
	full := filepath.Join(dir, "not-empty")
	if err := os.MkdirAll(filepath.Join(full, "inner"), 0o700); err != nil {
		t.Fatal(err)
	}
	err := removeUnpacked(full)
	if err == nil || !strings.Contains(err.Error(), full) || !strings.Contains(err.Error(), "delete it by hand") {
		t.Errorf("a path that cannot be removed: %v; want an error that names the path and says what to do", err)
	}
}

// The removal failure reaches the CALLER of CVEStatesFromArchive (review
// round 1, A1): 0.29.263 joined it to a variable that shadowed the named
// return, so the function answered nil and left the file. The work
// directory loses its write permission while the archive is read, which is
// when a removal fails in the field.
func TestCVEStatesFromArchiveReportsAFileItCouldNotRemove(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permission bits do not keep a file from being removed")
	}
	inner := zipOf(t, map[string]string{"cves/2098/0xxx/CVE-2098-0001.json": `{"cveMetadata":{"cveId":"CVE-2098-0001","state":"PUBLISHED"}}`})
	outer := zipOf(t, map[string]string{"cves.zip": string(inner)})
	dir := t.TempDir()
	archive := filepath.Join(dir, "all.zip.zip")
	if err := os.WriteFile(archive, outer, 0o600); err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(dir, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(work, 0o700) })
	locked := false
	_, err := CVEStatesFromArchive(context.Background(), archive, work, func(string) bool {
		if !locked {
			locked = true
			if cerr := os.Chmod(work, 0o500); cerr != nil {
				t.Fatal(cerr)
			}
		}
		return true
	}, 1<<20)
	if !locked {
		t.Fatal("premise: no record was offered, so the directory was never locked")
	}
	left, _ := filepath.Glob(filepath.Join(work, "cves-*.zip"))
	if len(left) != 1 {
		t.Fatalf("premise: %d unpacked files are left; the removal was expected to fail and leave one", len(left))
	}
	if err == nil || !strings.Contains(err.Error(), left[0]) {
		t.Errorf("the function returned %v and left %s: a file it could not remove must be reported, by its path", err, left[0])
	}
}

// A stop ends the read and leaves nothing behind (review round 6): the
// context is checked between records, the error is the context's own, and
// the unpacked copy is removed on the way out.
func TestCVEStatesFromArchiveStopsWhenItsContextEnds(t *testing.T) {
	inner := zipOf(t, map[string]string{
		"cves/2098/0xxx/CVE-2098-0001.json": `{"cveMetadata":{"cveId":"CVE-2098-0001","state":"PUBLISHED"}}`,
		"cves/2098/0xxx/CVE-2098-0002.json": `{"cveMetadata":{"cveId":"CVE-2098-0002","state":"REJECTED"}}`,
	})
	outer := zipOf(t, map[string]string{"cves.zip": string(inner)})
	dir := t.TempDir()
	archive := filepath.Join(dir, "all.zip.zip")
	if err := os.WriteFile(archive, outer, 0o600); err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(dir, "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	unpackedLeft := func() []string {
		t.Helper()
		left, err := filepath.Glob(filepath.Join(work, "*"))
		if err != nil {
			t.Fatal(err)
		}
		return left
	}
	// The stop lands while the first record is read.
	ctx, cancel := context.WithCancel(context.Background())
	seen := 0
	_, err := CVEStatesFromArchive(ctx, archive, work, func(string) bool { seen++; cancel(); return true }, 1<<20)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a read stopped part-way answered %v, want the context's own error", err)
	}
	if seen != 1 {
		t.Errorf("%d records were read after the stop, want the read to end at the first", seen)
	}
	if left := unpackedLeft(); len(left) != 0 {
		t.Errorf("the stopped read left %v in the work directory", left)
	}
	// The stop lands before the unpack: nothing is read, nothing is left.
	seen = 0
	if _, err := CVEStatesFromArchive(ctx, archive, work, func(string) bool { seen++; return true }, 1<<20); !errors.Is(err, context.Canceled) || seen != 0 {
		t.Errorf("a read begun after the stop: %v, %d records; want the context's error and none", err, seen)
	}
	if left := unpackedLeft(); len(left) != 0 {
		t.Errorf("a read begun after the stop left %v in the work directory", left)
	}
}

// unpackTo holds its bound on what it WRITES, not on what the entry's
// header states (review round 6, R6-15: only the caller's header check was
// tested). The entry is handed to it directly, past that check.
//
// The refused case needs a header that lies (review round 1 of 0.29.297,
// C3): with an honest 1,000-byte entry, unpackTo without its io.LimitReader
// still copied the 1,000 bytes and refused them by the count, so the test
// passed on that mutant. Here the header claims 1 MiB over 2,000 bytes of
// content: the bound stops the copy at max+1 bytes and refuses it
// (ErrTooLarge); without the bound the copy reads to the end, where the
// archive reader's size check fails (a format error, not ErrTooLarge).
// Nothing is left in the directory. An honest 1,000-byte entry is written
// whole under a bound of exactly 1,000.
func TestUnpackToBoundsWhatItWrites(t *testing.T) {
	entryOf := func(body string) *zip.File {
		t.Helper()
		packed := zipOf(t, map[string]string{"cves.zip": body})
		r, err := zip.NewReader(bytes.NewReader(packed), int64(len(packed)))
		if err != nil {
			t.Fatal(err)
		}
		return r.File[0]
	}
	lying := entryOf(strings.Repeat("y", 2000))
	lying.UncompressedSize64 = 1 << 20 // the header claims 1 MiB
	for _, max := range []int64{999, 100} {
		dir := t.TempDir()
		if got, err := unpackTo(context.Background(), lying, dir, max); !errors.Is(err, ErrTooLarge) {
			t.Errorf("2,000 bytes under a header of 1 MiB and a bound of %d: %q, %v; want ErrTooLarge", max, got, err)
		}
		if left, _ := filepath.Glob(filepath.Join(dir, "*")); len(left) != 0 {
			t.Errorf("a refused unpack under a bound of %d left %v", max, left)
		}
	}
	body := strings.Repeat("x", 1000)
	entry := entryOf(body)
	dir := t.TempDir()
	got, err := unpackTo(context.Background(), entry, dir, 1000)
	if err != nil {
		t.Fatalf("1,000 bytes under a bound of exactly 1,000: %v, want it written", err)
	}
	if b, err := os.ReadFile(got); err != nil || string(b) != body {
		t.Errorf("the unpacked file holds %d bytes (%v), want the entry's 1,000", len(b), err)
	}
}
