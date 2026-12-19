// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"sort"
	"strings"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// childListingFailures counts the per-item child listings of one repository
// that did not complete, for one WARN at the end of the pass (a line per
// item and kind would be the v0.27.91 flood on a forge outage).
type childListingFailures struct {
	count int
	kinds map[string]int
	first error
}

// drainChildren reads one per-item child listing (an issue's labels, a pull
// request's reviewers) to its end. complete is false when the listing
// errored part-way; out then holds the prefix read before the error.
//
// What the caller does with an incomplete listing depends on how the store
// writes the kind. Labels, assignees and reviewers are REPLACED from the
// staged set (the upsert deletes the rows it was not given), so a prefix
// deletes real rows: their callers stage the set only when complete, and an
// item staged without one keeps the rows it has. Reviews, commits and files
// are only added to, so their prefix is kept (0.20.9). Before 0.29.334 every
// one of these loops was `if err != nil { break }`: no log, and the prefix
// staged either way.
//
// A shutdown is not counted (it is not a failure), and still reads as
// incomplete.
func drainChildren[T any](ctx context.Context, fails *childListingFailures, kind string, seq iter.Seq2[T, error]) (out []T, complete bool) {
	for item, err := range seq {
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return out, false
			}
			if isOptionalEndpointSkip(err) {
				// The forge's definitive answer (a 404 or 403 on this
				// listing), not a failure: not counted, as the old loops
				// were silent on it. Still incomplete.
				return out, false
			}
			fails.add(kind, err)
			return out, false
		}
		out = append(out, item)
	}
	return out, true
}

// add counts one child listing of kind that failed with err: the one place
// a failure is recorded, for the listings drainChildren walks and for the
// approvals read (readPRApprovals).
func (f *childListingFailures) add(kind string, err error) {
	f.count++
	if f.kinds == nil {
		f.kinds = map[string]int{}
	}
	f.kinds[kind]++
	if f.first == nil {
		f.first = err
	}
}

// report logs the pass's incomplete child listings as one WARN, and nothing
// when there were none or the pass is shutting down.
func (f *childListingFailures) report(ctx context.Context, logger *slog.Logger, owner, repo string) {
	if f.count == 0 || ctx.Err() != nil {
		return
	}
	kinds := make([]string, 0, len(f.kinds))
	for k := range f.kinds {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	logger.Warn("per-item child listings did not complete: labels, assignees, reviewers and approvals of those items were left as stored (a partial set would delete rows), reviews, commits and files keep what was read; the next collection of the item lists them again",
		"owner", owner, "repo", repo, "count", f.count, "kinds", strings.Join(kinds, ","),
		"first_kind", platform.ClassifyError(f.first).String(), "first_error", f.first)
}
