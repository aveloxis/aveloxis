// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"sort"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// topDigestPlan is what one run does about the digest's top section.
type topDigestPlan struct {
	// mail: one item per key to be mailed now.
	mail []db.TopDigestFinding
	// commit: the record's new rows and deletes, the baseline and the
	// source marks. The caller adds the last-sent time when the send
	// succeeded, and commits only Delete when it did not.
	commit db.DigestCommit
	// deferred: keys that would be mailed and are left for the next
	// digest, because this one names no more than its limit.
	deferred int
	// waiting: those keys (0.29.277). The run names their findings first
	// in the ordinary section, where they are new in its window.
	waiting []db.DigestKey
	// heldForFirstLoad: keys recorded without mailing in this run because
	// every fact that admits them is from a source with no recorded load.
	heldForFirstLoad int
}

// planTopSection decides the top section from one read of the admitted
// findings, the record and the marks (summary/70, 5.4). No clock is
// involved.
//
// A key (repository, advisory, package) with a row in the record is not
// mailed again. A row whose key has no admitted finding left is deleted,
// so a finding admitted again later is mailed again: a fact cleared and
// set, a reinstated advisory, a reopened finding. A key with no row is
// mailed, except in three cases, where it is recorded without mailing:
//
//   - the baseline has not been taken: this run is the baseline run,
//     whenever it occurs, and records the whole backlog;
//   - none of its findings is mailable (the repository is gone or out of
//     the queue), so a repository that returns is not mailed old findings;
//   - every fact that admits it is the assertion of a source whose
//     first-load period no run has yet seen over. The sources are taken
//     together: two catalogues in first load that list the same advisory
//     must not let its finding through because neither is its only source.
//
// A source whose first load is complete and has no mark gets its mark in
// this run's commit, after this run recorded under "unmarked", so a load
// that starts and completes between two runs is covered.
//
// limit is how many findings one mail names (0: no limit). A key past it
// is neither mailed nor recorded: the next digest names it. Recording it
// as mailed (which every release up to 0.29.265 did) meant a finding the
// mail only counted, in "and N more", was never named in any mail
// (review round 2).
func planTopSection(st db.DigestTopState, limit int) topDigestPlan {
	var plan topDigestPlan
	// A mark is trusted: db.SeedDigestState removes, at every serve
	// start, the mark of a source with no recorded load (releases
	// 0.29.248 to 0.29.265 wrote such marks; review round 3).
	marked := map[string]bool{}
	for _, s := range st.MarkedSources {
		marked[s] = true
	}
	for _, s := range st.SourcesOver {
		if !marked[s] {
			plan.commit.MarkSources = append(plan.commit.MarkSources, s)
		}
	}
	plan.commit.Baseline = !st.BaselineTaken

	type group struct {
		mailable *db.TopDigestFinding
		// byMarked: some admitting fact does not depend on an unmarked
		// source (the advisory is malicious, or a marked source lists it).
		byMarked bool
		// oldest: the earliest first detection among the key's findings.
		// A key can have several (one per locked version); taking the
		// first row's date let a newly locked version send a waiting key
		// to the back (review round 4).
		oldest time.Time
	}
	groups := map[db.DigestKey]*group{}
	var order []db.DigestKey
	for i := range st.Admitted {
		f := st.Admitted[i]
		g, seen := groups[f.Key]
		if !seen {
			g = &group{oldest: f.FirstDetectedAt}
			groups[f.Key] = g
			order = append(order, f.Key)
		}
		if f.FirstDetectedAt.Before(g.oldest) {
			g.oldest = f.FirstDetectedAt
		}
		if f.Mailable && g.mailable == nil {
			g.mailable = &st.Admitted[i]
		}
		if f.Malicious {
			g.byMarked = true
		}
		if f.Exploited {
			// An exploited fact with no source named cannot be tied to a
			// first load; it is not held back.
			if len(f.ExploitedSources) == 0 {
				g.byMarked = true
			}
			for _, s := range f.ExploitedSources {
				if marked[s] {
					g.byMarked = true
				}
			}
		}
	}
	var toMail []db.DigestKey
	for _, key := range order {
		if st.Sent[key] {
			continue
		}
		g := groups[key]
		switch {
		case !st.BaselineTaken, g.mailable == nil:
			plan.commit.Recorded = append(plan.commit.Recorded, key)
		case !g.byMarked:
			plan.commit.Recorded = append(plan.commit.Recorded, key)
			plan.heldForFirstLoad++
		default:
			toMail = append(toMail, key)
		}
	}
	// Past the limit, the longest-detected findings are named first, so a
	// finding that sorts late by repository is not kept waiting by newer
	// ones for ever. The mail keeps its own order.
	named := map[db.DigestKey]bool{}
	if limit > 0 && len(toMail) > limit {
		oldest := append([]db.DigestKey(nil), toMail...)
		sort.SliceStable(oldest, func(i, j int) bool {
			return groups[oldest[i]].oldest.Before(groups[oldest[j]].oldest)
		})
		for _, key := range oldest[:limit] {
			named[key] = true
		}
		plan.deferred = len(toMail) - limit
	}
	for _, key := range toMail {
		if plan.deferred > 0 && !named[key] {
			plan.waiting = append(plan.waiting, key)
			continue
		}
		plan.mail = append(plan.mail, *groups[key].mailable)
		plan.commit.Mailed = append(plan.commit.Mailed, key)
	}
	for key := range st.Sent {
		if _, admitted := groups[key]; !admitted {
			plan.commit.Delete = append(plan.commit.Delete, key)
		}
	}
	sort.Slice(plan.commit.Delete, func(i, j int) bool {
		a, b := plan.commit.Delete[i], plan.commit.Delete[j]
		if a.RepoID != b.RepoID {
			return a.RepoID < b.RepoID
		}
		if a.VulnID != b.VulnID {
			return a.VulnID < b.VulnID
		}
		return a.PackageKey < b.PackageKey
	})
	return plan
}

// topSectionItems is every finding of the keys a run mails in its top
// section, by digestItemKey. A key is mailed as ONE line, its first
// finding, and can hold several (a package locked at two versions); all of
// them are kept out of the ordinary section, or the same advisory and
// package appeared in both (review round 5).
func topSectionItems(admitted []db.TopDigestFinding, mailed []db.DigestKey) map[string]bool {
	keys := make(map[db.DigestKey]bool, len(mailed))
	for _, k := range mailed {
		keys[k] = true
	}
	in := map[string]bool{}
	for _, f := range admitted {
		if keys[f.Key] {
			in[digestItemKey(f.VulnDigestItem)] = true
		}
	}
	return in
}

// waitingFirst is the ordinary section with the findings of waiting keys
// (by digestItemKey) ahead of the rest, the order inside each part kept
// (0.29.277; the operator's decision of 2026-11-29). The ordinary section
// names no more than the mailer's limit, most severe first, and a
// malicious-package record has no severity: left in place, a waiting
// finding was the last to be named there, and one whose flag cleared
// before its turn in the top section was named by no mail. The slice
// handed in is not changed.
func waitingFirst(items []db.VulnDigestItem, waiting map[string]bool) []db.VulnDigestItem {
	out := make([]db.VulnDigestItem, 0, len(items))
	for _, it := range items {
		if waiting[digestItemKey(it)] {
			out = append(out, it)
		}
	}
	for _, it := range items {
		if !waiting[digestItemKey(it)] {
			out = append(out, it)
		}
	}
	return out
}
