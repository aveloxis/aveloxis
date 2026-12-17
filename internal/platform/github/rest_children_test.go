// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"errors"
	"iter"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

func seqOf(items []int, err error) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for _, v := range items {
			if !yield(v, nil) {
				return
			}
		}
		if err != nil {
			yield(0, err)
		}
	}
}

// restChildren says whether a per-item REST listing completed: the size-1
// REST rescue stages labels, assignees and reviewers only from a complete
// one (0.29.335; the store replaces those sets, so a prefix deleted rows).
func TestRestChildrenReportsAnIncompleteListing(t *testing.T) {
	if out, ok := restChildren(seqOf([]int{1, 2}, nil)); !ok || len(out) != 2 {
		t.Errorf("complete: %v, %v", out, ok)
	}
	if out, ok := restChildren(seqOf(nil, nil)); !ok || len(out) != 0 {
		t.Errorf("complete and empty must stay complete: %v, %v", out, ok)
	}
	if out, ok := restChildren(seqOf([]int{1}, errors.New("page 2"))); ok || len(out) != 1 {
		t.Errorf("errored part-way: %v, complete %v; want the prefix and false", out, ok)
	}
}

// The class in this package: no per-item child listing of a pull request is
// drained by a hand-written loop that breaks on its error, whatever the
// error variable is called (the 0.29.334 pin read only the collector, and
// only a variable named err). The three replaced kinds are staged in the
// guarded form. Counts what it examined.
func TestNoRESTChildListingIsDrainedByHand(t *testing.T) {
	code := srctest.StripGoComments(srctest.PackageSource(t, "internal/platform/github", 10))
	bare := regexp.MustCompile(`(?s)for \w+, \w+ := range c\.List(?:PR(?:Labels|Assignees|Reviewers|Reviews|Commits|Files)|CommentsForPR)\([^)]*\) \{\s*if \w+ != nil \{\s*break\s*\}`)
	if m := bare.FindString(code); m != "" {
		t.Errorf("a pull request child listing breaks on its error by hand:\n%s", m)
	}
	guarded := regexp.MustCompile(`if (\w+), ok := restChildren\(c\.ListPR(?:Labels|Assignees|Reviewers)\([^)]*\)\); ok \{\s*envelope\.(?:Labels|Assignees|Reviewers) = (\w+)`)
	if n := len(guarded.FindAllString(code, -1)); n != 3 {
		t.Errorf("%d replaced kinds staged only when complete, the reviewed count is 3", n)
	}
	if n := strings.Count(code, "restChildren(c.List"); n != 7 {
		t.Errorf("%d restChildren calls, the reviewed count is 7 (six child kinds and the conversation comments)", n)
	}
	// The two single fetches of the rescue say when they fail too.
	rescue := srctest.StripGoComments(srctest.PackageFunc(t, "internal/platform/github", "func (c *Client) fetchPRBatchOneREST("))
	for _, part := range []string{`"branch data"`, `"head and base repositories"`, `"comments"`} {
		if !strings.Contains(rescue, "incomplete = append(incomplete, "+part+")") {
			t.Errorf("the rescue does not report an unread %s", part)
		}
	}
}
