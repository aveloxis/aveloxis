// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The name inventory counts the names its manifests declare. A manifest that
// could not be read or parsed contributes nothing to it. The pass that reads
// versions already warns for each file it cannot parse; what the inventory
// lacked was its own account, one line per repository saying how many files
// its counts leave out (0.29.336).
func TestTheNameWalkReportsManifestsItCouldNotRead(t *testing.T) {
	dir := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("good/package.json", `{"dependencies": {"left-pad": "1.0.0"}}`)
	write("bad/package.json", `{"dependencies": {"left-pad": `)
	write("worse/package.json", `not json at all`)
	write("README.md", "no manifest kind claims this file")

	names, skipped, err := readManifestNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(names); got == 0 {
		t.Fatalf("the readable manifest's names were lost: %v", names)
	}
	if skipped.unparsed != 2 {
		t.Errorf("unparsed = %d, want 2 (the two malformed package.json files; a file no kind claims is not one)", skipped.unparsed)
	}
	if !strings.HasSuffix(skipped.firstPath, "package.json") || skipped.firstErr == "" {
		t.Errorf("the first skipped file is not named with its error: %q, %q", skipped.firstPath, skipped.firstErr)
	}
	if !strings.HasPrefix(skipped.firstPath, dir) {
		t.Errorf("first path %q is not under the clone %q (the other manifest WARNs give the full path)", skipped.firstPath, dir)
	}

	// One WARN, with the counts; nothing when nothing was skipped.
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	skipped.log(logger)
	if n := strings.Count(logs.String(), "level=WARN"); n != 1 || !strings.Contains(logs.String(), "could_not_be_parsed=2") {
		t.Errorf("want one WARN carrying could_not_be_parsed=2, got:\n%s", logs.String())
	}
	logs.Reset()
	(manifestNamesSkipped{}).log(logger)
	if logs.Len() != 0 {
		t.Errorf("a walk that skipped nothing logged:\n%s", logs.String())
	}
}

// A hostile clone cannot make the record larger than a frame holds: the path
// and the error are cut at the bound every other text of a pass has.
func TestTheSkippedManifestLineIsBounded(t *testing.T) {
	var s manifestNamesSkipped
	s.note(strings.Repeat("d/", manifestItemLimit)+"package.json", strings.Repeat("e", 2*manifestItemLimit))
	if len(s.firstPath) > manifestItemLimit || len(s.firstErr) > manifestItemLimit {
		t.Errorf("first path %d bytes, first error %d bytes; the limit is %d", len(s.firstPath), len(s.firstErr), manifestItemLimit)
	}
}

// Through the child process, as the analysis runs it: the one line reaches
// the parent's logger (a mutant that dropped the call in serveNames passed
// every other test; review of 0.29.336).
func TestTheChildsNamePassSaysWhatItSkipped(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"dependencies": {`), 0o644); err != nil {
		t.Fatal(err)
	}
	log := &recorded{}
	if _, err := runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassNames}, Dir: dir}, testLimits(), nil, log.logger()); err != nil {
		t.Fatalf("names in the child: %v", err)
	}
	var hits int
	for _, line := range log.lines {
		if strings.Contains(line, "dependency name inventory: some manifests could not be read or parsed") {
			hits++
		}
	}
	if hits != 1 {
		t.Errorf("%d summary lines reached the parent, want 1:\n%s", hits, strings.Join(log.lines, "\n"))
	}
}

// An entry the walk cannot list is counted apart from a manifest that
// cannot be parsed (no test read `unreadable`: a mutant that stopped
// counting it passed; review of 0.29.336). A directory with no permissions
// drives it, which root can always enter.
func TestTheNameWalkCountsAnEntryItCannotList(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: a directory without permissions is still readable")
	}
	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	if err := os.MkdirAll(filepath.Join(locked, "inner"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })

	_, skipped, err := readManifestNames(dir)
	if err != nil {
		t.Fatalf("an unlistable directory below the root failed the walk: %v", err)
	}
	if skipped.unreadable != 1 || skipped.unparsed != 0 {
		t.Errorf("unreadable = %d, unparsed = %d; want 1 and 0 (the directory once, not once per child)", skipped.unreadable, skipped.unparsed)
	}
	var logs bytes.Buffer
	skipped.log(slog.New(slog.NewTextHandler(&logs, nil)))
	if !strings.Contains(logs.String(), "unreadable_entries=1") {
		t.Errorf("the line does not carry unreadable_entries=1:\n%s", logs.String())
	}
}
