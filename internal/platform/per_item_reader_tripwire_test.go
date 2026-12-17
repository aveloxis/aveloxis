// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform_test

import (
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// emptyIterator is the one body form that cannot make a request: an empty
// iterator and nothing else. The test holds every reader listed in
// readsNothing to it, and that list to its reviewed size.
var emptyIterator = regexp.MustCompile(`^func \(c \*Client\) \w+\([^)]*\) iter\.Seq2\[[\w.]+, error\] \{ return func\(func\([\w.]+, error\) bool\) \{\} \}$`)

const readsNothingReviewed = 1

// readsNothing lists the per-item readers that make no request at all, each
// with its reason.
var readsNothing = map[string]string{
	"internal/platform/gitlab/client.go ListPRReviews": "GitLab has no review object; its approvals are read by ListPRApprovals (0.29.337)",
}

// Pass 31 (v0.28.18): every per-item child listing on both forges —
// `List<X>(ctx, owner, repo, <n> int)` — reads a truth set on refresh
// and gap fill; its pages are ascending with no since, so a new child on
// the LAST page hides behind a byte-stable, cached page 1 (304 ends the
// walk). Each such reader bypasses the ETag cache as its first statement.
func TestPerItemChildReadersBypassTheETagCache(t *testing.T) {
	seenReadsNothing := map[string]bool{}
	sig := regexp.MustCompile(`func \(c \*Client\) (List\w+)\(ctx context\.Context, owner, repo string, \w+ int\)`)
	total := 0
	for _, file := range []string{"internal/platform/github/client.go", "internal/platform/gitlab/client.go"} {
		src := srctest.StripGoComments(srctest.Read(t, file))
		for _, m := range sig.FindAllStringSubmatchIndex(src, -1) {
			total++
			name := src[m[2]:m[3]]
			body := srctest.NormalizeWS(srctest.FuncBody(t, src, "func (c *Client) "+name+"("))
			if reason, ok := readsNothing[file+" "+name]; ok {
				// Reviewed: this reader makes no request, so there is no
				// cached page to bypass. Proven here, not trusted: any use
				// of the client in its body ends the exemption.
				seenReadsNothing[file+" "+name] = true
				if reason == "" || !emptyIterator.MatchString(strings.TrimSpace(body)) {
					t.Errorf("%s: %s is listed as reading nothing, but its body is not exactly an empty iterator (or the entry has no reason): remove the entry and bypass the ETag cache. Body: %s", file, name, body)
				}
				continue
			}
			guard := strings.Index(body, "ctx = platform.WithoutETag(ctx)")
			firstUse := -1
			for _, anchor := range []string{"platform.Paginate", "c.http", "c.List", "c.fetch"} {
				if j := strings.Index(body, anchor); j >= 0 && (firstUse < 0 || j < firstUse) {
					firstUse = j
				}
			}
			if guard < 0 || firstUse < 0 || guard > firstUse {
				t.Errorf("%s: %s is a per-item child reader and must bypass the ETag cache before its first client use (guard=%d firstUse=%d)", file, name, guard, firstUse)
			}
		}
	}
	if len(readsNothing) > readsNothingReviewed {
		t.Errorf("readsNothing has %d entries, the reviewed size is %d: the list only shrinks", len(readsNothing), readsNothingReviewed)
	}
	for key := range readsNothing {
		if !seenReadsNothing[key] {
			t.Errorf("readsNothing names %s, which is no longer a per-item reader: remove the entry", key)
		}
	}
	if total < 20 {
		t.Fatalf("found only %d per-item readers across both clients — the signature regex broke (v0.28.18 tree has 22)", total)
	}
}
