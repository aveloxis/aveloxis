// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// modifiedList is n lines, newest first, one a minute going back from top.
func modifiedList(top time.Time, n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "%s,ADV-%05d\n", top.Add(-time.Duration(i)*time.Minute).Format(time.RFC3339Nano), i)
	}
	return b.String()
}

func TestReadModifiedSince(t *testing.T) {
	top := time.Date(2026, 11, 28, 21, 30, 4, 405393438, time.UTC)
	list := modifiedList(top, 1000)
	served := 0
	ignoreRange := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The RAW path (review round 7, R7-11): a decoded path reads the
		// same with the ecosystem escaped or not, and so held nothing.
		switch r.URL.EscapedPath() {
		case "/npm/modified_id.csv", "/GitHub%20Actions/modified_id.csv", "/Some%2FEcosystem/modified_id.csv":
			rec := httptest.NewRecorder()
			if ignoreRange {
				r.Header.Del("Range")
			}
			http.ServeContent(rec, r, "modified_id.csv", time.Time{}, strings.NewReader(list))
			served += rec.Body.Len()
			for k, v := range rec.Header() {
				w.Header()[k] = v
			}
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
		case "/Broken/modified_id.csv":
			_, _ = w.Write([]byte("2026-11-28T21:30:04Z,ADV-1\nnot a line\n"))
		default:
			http.Error(w, "<Error><Code>NoSuchKey</Code></Error>", http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &osvModifiedListBase, srv.URL)
	oldChunk := osvModifiedChunkBytes
	osvModifiedChunkBytes = 1000 // about 25 lines: a line is split across chunks on purpose
	t.Cleanup(func() { osvModifiedChunkBytes = oldChunk })
	ctx := context.Background()

	// The newest hour: 61 entries (the cutoff's own minute included),
	// newest first, and the file is not read to its end.
	entries, newest, found, err := ReadModifiedSince(ctx, "npm", top.Add(-time.Hour))
	if err != nil || !found {
		t.Fatalf("read: found %v, err %v", found, err)
	}
	if len(entries) != 61 || entries[0].ID != "ADV-00000" || entries[60].ID != "ADV-00060" || !newest.Equal(top) {
		t.Errorf("%d entries, first %v, last %v, newest %v; want the 61 of the last hour, newest first", len(entries), entries[0], entries[len(entries)-1], newest)
	}
	if !entries[0].Time.Equal(top) {
		t.Errorf("the first entry's time is %v, want %v to the nanosecond", entries[0].Time, top)
	}
	if served >= len(list)/4 {
		t.Errorf("%d of the list's %d bytes were served for one hour of entries: the read did not stop at the cutoff", served, len(list))
	}
	// A cutoff before the list's first entry reads it all.
	if entries, _, _, err = ReadModifiedSince(ctx, "npm", top.Add(-100*24*time.Hour)); err != nil || len(entries) != 1000 {
		t.Errorf("the whole list: %d entries, %v", len(entries), err)
	}
	// A cutoff after the newest entry: nothing, and the newest time still.
	if entries, newest, _, err = ReadModifiedSince(ctx, "npm", top.Add(time.Minute)); err != nil || len(entries) != 0 || !newest.Equal(top) {
		t.Errorf("a cutoff after the newest entry: %d entries, newest %v, %v", len(entries), newest, err)
	}
	// The ecosystem's name is escaped in the path.
	if entries, _, found, err = ReadModifiedSince(ctx, "GitHub Actions", top.Add(-time.Minute)); err != nil || !found || len(entries) != 2 {
		t.Errorf("an ecosystem with a space in its name: %d entries, found %v, %v", len(entries), found, err)
	}
	// A slash in the name is part of the name, not a path segment.
	if entries, _, found, err = ReadModifiedSince(ctx, "Some/Ecosystem", top.Add(-time.Minute)); err != nil || !found || len(entries) != 2 {
		t.Errorf("an ecosystem with a slash in its name: %d entries, found %v, %v", len(entries), found, err)
	}
	// No list for the ecosystem is not a failure.
	if _, _, found, err = ReadModifiedSince(ctx, "Bioconductor", top); err != nil || found {
		t.Errorf("an ecosystem with no list: found %v, err %v", found, err)
	}
	if _, _, _, err = ReadModifiedSince(ctx, "Broken", top.Add(-time.Hour)); err == nil {
		t.Error("a line that is not a time and an identifier was accepted")
	}
	// A server that ignores the range and sends megabytes is refused; one
	// whose whole list fits a chunk is read.
	ignoreRange = true
	if _, _, _, err = ReadModifiedSince(ctx, "npm", top.Add(-time.Hour)); err == nil {
		t.Error("a whole file sent in place of the range asked for was accepted")
	}
	osvModifiedChunkBytes = int64(len(list)) + 10
	if entries, _, _, err = ReadModifiedSince(ctx, "npm", top.Add(-time.Hour)); err != nil || len(entries) != 61 {
		t.Errorf("a small list sent whole: %d entries, %v", len(entries), err)
	}
}

// A line out of place does not hide the lines below it, and the latest
// time is the latest of the lines read, wherever it stands (review round
// 1, B7). The reader stopped at the first line older than the cutoff and
// took the first line's time as the list's newest.
func TestReadModifiedSinceToleratesALineOutOfOrder(t *testing.T) {
	top := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	line := func(at time.Time, id string) string { return at.Format(time.RFC3339Nano) + "," + id + "\n" }
	list := line(top.Add(-time.Minute), "ADV-1") +
		line(top.Add(-90*24*time.Hour), "ADV-OLD-OUT-OF-PLACE") + // far older than the cutoff, among newer lines
		line(top, "ADV-NEWEST-NOT-FIRST") +
		line(top.Add(-2*time.Minute), "ADV-2") +
		line(top.Add(-48*time.Hour), "ADV-PAST-THE-CUTOFF")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "modified_id.csv", time.Time{}, strings.NewReader(list))
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &osvModifiedListBase, srv.URL)
	entries, newest, found, err := ReadModifiedSince(context.Background(), "npm", top.Add(-time.Hour))
	if err != nil || !found {
		t.Fatal(err, found)
	}
	var ids []string
	for _, e := range entries {
		ids = append(ids, e.ID)
	}
	if want := []string{"ADV-1", "ADV-NEWEST-NOT-FIRST", "ADV-2"}; !reflect.DeepEqual(ids, want) {
		t.Errorf("entries %v, want %v: the lines below the one out of place are read, and nothing older than the cutoff is returned", ids, want)
	}
	if !newest.Equal(top) {
		t.Errorf("newest %v, want %v: the latest time among the lines read, not the first line's", newest, top)
	}
}
