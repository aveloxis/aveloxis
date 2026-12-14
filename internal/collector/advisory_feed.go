// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// The reader of OSV's modified lists (0.29.246; summary/70, 5.5). OSV
// publishes, per ecosystem, a file of every advisory with the time it was
// last modified, newest first: one line "time,identifier" (confirmed live,
// 2026-11-28: fourteen of the fifteen ecosystems the package identities map
// have one; the lists are ordered by time; npm's is 8.8 MB and the others
// are smaller; about 350 entries a day in all). The feed reads only the top
// of each file, down to a time, with ranged requests.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// osvModifiedListBase is OSV's storage bucket: a var so a test points it at
// its own server. Its host is trusted by name (enrichmentHosts).
var osvModifiedListBase = "https://osv-vulnerabilities.storage.googleapis.com"

// The reader's sizes. A chunk holds some 4,000 lines (a line is about 60
// bytes), more than ten days of the busiest list, so an ordinary read is
// one request. The whole-read bound refuses a list far beyond today's
// largest (8.8 MB), which would mean it is not the list.
var (
	osvModifiedChunkBytes int64 = 256 << 10
	osvModifiedMaxBytes   int64 = 512 << 20
)

// ModifiedEntry is one line of a modified list.
type ModifiedEntry struct {
	Time time.Time
	ID   string
}

// errNoModifiedList: OSV has no list for the ecosystem (it holds no
// advisory in it). Not a failure.
var errNoModifiedList = errors.New("OSV publishes no modified list for this ecosystem")

// ReadModifiedSince returns the entries of an ecosystem's modified list
// whose time is not before cutoff, in the list's order (newest first), and
// the latest time among the lines it read. found is false when OSV
// publishes no list for the ecosystem.
//
// The list is trusted to be roughly, not exactly, in order (review round
// 1, B7): every line of a chunk already downloaded is read, and reading
// stops after a chunk whose LAST line is older than the cutoff. Stopping
// at the first older line let one line out of place hide every newer one
// below it, and taking the first line's time as the newest let a line out
// of place at the top stand for the list.
func ReadModifiedSince(ctx context.Context, ecosystem string, cutoff time.Time) (entries []ModifiedEntry, newest time.Time, found bool, err error) {
	listURL := osvModifiedListBase + "/" + url.PathEscape(ecosystem) + "/modified_id.csv"
	var carry []byte
	older := false
	for start := int64(0); start < osvModifiedMaxBytes; start += osvModifiedChunkBytes {
		chunk, last, cerr := readModifiedChunk(ctx, listURL, start)
		if errors.Is(cerr, errNoModifiedList) {
			return nil, time.Time{}, false, nil
		}
		if cerr != nil {
			return nil, time.Time{}, true, cerr
		}
		data := append(carry, chunk...)
		// Only whole lines are parsed; the tail waits for the next chunk.
		cut := bytes.LastIndexByte(data, '\n')
		if last {
			cut = len(data)
		}
		if cut < 0 {
			carry = data
			continue
		}
		whole, rest := data[:cut], data[min(cut+1, len(data)):]
		carry = append([]byte(nil), rest...)
		for _, line := range strings.Split(string(whole), "\n") {
			if line = strings.TrimSpace(line); line == "" {
				continue
			}
			ts, id, ok := strings.Cut(line, ",")
			at, perr := time.Parse(time.RFC3339Nano, ts)
			if !ok || perr != nil || strings.TrimSpace(id) == "" {
				return nil, time.Time{}, true, fmt.Errorf("the modified list of %s holds a line that is not \"time,identifier\": %q", ecosystem, truncateStr(line, 80))
			}
			if at.After(newest) {
				newest = at
			}
			if older = at.Before(cutoff); !older {
				entries = append(entries, ModifiedEntry{Time: at, ID: strings.TrimSpace(id)})
			}
		}
		// older: the chunk's last whole line is past the cutoff.
		if last || older {
			return entries, newest, true, nil
		}
	}
	return nil, time.Time{}, true, fmt.Errorf("%w: the modified list of %s is longer than %d bytes", errRegistryBodyTooLarge, ecosystem, osvModifiedMaxBytes)
}

// readModifiedChunk reads one chunk of the list from start. last is true
// when the file ends within or before the chunk.
func readModifiedChunk(ctx context.Context, listURL string, start int64) (chunk []byte, last bool, err error) {
	rng := fmt.Sprintf("Range: bytes=%d-%d", start, start+osvModifiedChunkBytes-1)
	resp, err := doRegistryRequest(withRegistryBodyLimit(ctx, osvModifiedChunkBytes), http.MethodGet, listURL, rng)
	if err != nil {
		var status *registryStatusError
		switch {
		case errors.Is(err, errRegistryNotFound):
			return nil, false, errNoModifiedList
		case errors.As(err, &status) && status.status == http.StatusRequestedRangeNotSatisfiable:
			return nil, true, nil // the file ended exactly at the previous chunk
		}
		return nil, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, osvModifiedChunkBytes+1))
	if err != nil {
		return nil, false, fmt.Errorf("reading %s: %w", platform.RedactURLUserinfo(listURL), err)
	}
	// A server that ignores the range sends the whole file with 200: taken
	// as the whole list when it fits a chunk, refused otherwise (reading
	// megabytes on every tick is what the range is for).
	if resp.StatusCode != http.StatusPartialContent {
		if int64(len(body)) > osvModifiedChunkBytes || start > 0 {
			return nil, false, fmt.Errorf("%s did not honour a ranged read (HTTP %d)", platform.RedactURLUserinfo(listURL), resp.StatusCode)
		}
		return body, true, nil
	}
	return body, int64(len(body)) < osvModifiedChunkBytes, nil
}
