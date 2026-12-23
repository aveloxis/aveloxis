// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import (
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Time to close (summary/70, 8.3): the median and mean over closures with
// no reason of findings that were exposure while open, by severity, with
// everything that is not such a closure counted beside the measure and
// never inside it.
func TestTimeToClose(t *testing.T) {
	day := 24 * time.Hour
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	closed := func(sev string, opened time.Time, days float64, mut func(*model.VulnerabilityRow)) *model.VulnerabilityRow {
		end := opened.Add(time.Duration(days * float64(day)))
		v := &model.VulnerabilityRow{Severity: sev, FirstDetectedAt: opened, ResolvedAt: &end, DependencyKind: "direct", VersionResolution: "locked"}
		if mut != nil {
			mut(v)
		}
		return v
	}
	firstScan := t0.Add(2 * day)
	rows := []*model.VulnerabilityRow{
		// HIGH: closed after 2, 4 and 12 days. The first was detected at
		// the first scan (at or before it), so its true start is not known.
		closed("HIGH", t0.Add(2*day), 2, nil), // detected exactly at the first scan: marked
		closed("HIGH", t0.Add(3*day), 4, nil),
		closed("high", t0.Add(3*day), 12, nil), // the label's case does not matter
		// MODERATE is Medium.
		closed("MODERATE", t0.Add(5*day), 10, nil),
		// A malicious package carries no severity: Unrated.
		closed("UNKNOWN", t0.Add(5*day), 1, func(v *model.VulnerabilityRow) { v.Malicious = true }),
		// Not in the measure, each counted where it belongs:
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.ClosedReason = "version_changed" }),
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.ClosedReason = "unsendable" }),
		// A dependency left out as the repository's own package: nothing was
		// fixed, so its 100 days are not a time to close.
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.ClosedReason = "excluded_as_own" }),
		closed("LOW", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.ClosedReason = "excluded_as_own" }),
		// A finding about the repository's own package is in no count here,
		// whatever its reason.
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.DependencyKind, v.ClosedReason = "self", "no_longer_own" }),
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.ClosedBeforeReasons = true }),
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { w := t0.Add(6 * day); v.WithdrawnAt = &w }),
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.DependencyKind = "self" }),
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) { v.VersionResolution, v.Ecosystem = "unpinned", "npm" }),
		// A reasoned closure of a versionless finding labels nothing here.
		closed("HIGH", t0.Add(5*day), 100, func(v *model.VulnerabilityRow) {
			v.VersionResolution, v.Ecosystem, v.ClosedReason = "unpinned", "npm", "superseded"
		}),
		// Current findings are not closures.
		{Severity: "CRITICAL", FirstDetectedAt: t0.Add(5 * day), DependencyKind: "direct", VersionResolution: "locked"},
	}
	got := TimeToClose(rows, &firstScan)

	high := got.BySeverity["high"]
	if high.Closures != 3 || high.DetectedAtFirstScan != 1 || high.MedianDays == nil || *high.MedianDays != 4 || high.MeanDays == nil || *high.MeanDays != 6 {
		t.Errorf("high: %+v (median %v, mean %v); want 3 closures, 1 at the first scan, median 4, mean 6", high, deref(high.MedianDays), deref(high.MeanDays))
	}
	if m := got.BySeverity["medium"]; m.Closures != 1 || *m.MedianDays != 10 {
		t.Errorf("medium: %+v", m)
	}
	if u := got.BySeverity["unrated"]; u.Closures != 1 || *u.MedianDays != 1 {
		t.Errorf("unrated (a malicious package's closure falls here): %+v", u)
	}
	// Every severity is present, with nulls where there is no closure.
	for _, sev := range []string{"critical", "high", "medium", "low", "unrated"} {
		b, ok := got.BySeverity[sev]
		if !ok {
			t.Errorf("no %s entry: every severity is always present", sev)
		}
		if b.Closures == 0 && (b.MedianDays != nil || b.MeanDays != nil) {
			t.Errorf("%s has no closure and a median or mean: %+v (unknown is never 0)", sev, b)
		}
	}
	if got.ClosedBeforeReasons != 1 || got.Withdrawn != 1 {
		t.Errorf("closed before reasons %d, withdrawn %d; want 1 and 1", got.ClosedBeforeReasons, got.Withdrawn)
	}
	// Every reason, over the measure's own population: the two that label
	// only versionless closures are always 0, and so is the one that labels
	// only findings about the repository's own package.
	if len(got.ByReason) != len(ClosedReasons) || got.ByReason["version_changed"] != 1 || got.ByReason["unsendable"] != 1 || got.ByReason["superseded"] != 0 {
		t.Errorf("by reason: %v", got.ByReason)
	}
	if n, present := got.ByReason["excluded_as_own"]; !present || n != 2 {
		t.Errorf("by reason, excluded_as_own = %d (present %v), want 2: %v", n, present, got.ByReason)
	}
	if n, present := got.ByReason["no_longer_own"]; !present || n != 0 {
		t.Errorf("by reason, no_longer_own = %d (present %v), want 0 and present: %v", n, present, got.ByReason)
	}
	if low := got.BySeverity["low"]; low.Closures != 0 {
		t.Errorf("low: %+v; a closure labelled excluded_as_own is not in the measure", low)
	}
	if got.Start != TimeToCloseStart || got.FirstScanIsProxy {
		t.Errorf("start %q, proxy %v", got.Start, got.FirstScanIsProxy)
	}

	// A repository scanned before the first-scan time was stored: its
	// earliest detection stands in, and the answer says so.
	proxy := TimeToClose(rows, nil)
	if !proxy.FirstScanIsProxy || proxy.BySeverity["high"].DetectedAtFirstScan != 1 {
		t.Errorf("with no stored first scan: proxy %v, high %+v; want the earliest detection used and stated", proxy.FirstScanIsProxy, proxy.BySeverity["high"])
	}
	// Two closures: the median is the mean of the two.
	two := TimeToClose([]*model.VulnerabilityRow{closed("LOW", t0, 1, nil), closed("LOW", t0, 4, nil)}, &firstScan)
	if l := two.BySeverity["low"]; *l.MedianDays != 2.5 || *l.MeanDays != 2.5 {
		t.Errorf("two closures: median %v mean %v, want 2.5", *l.MedianDays, *l.MeanDays)
	}
	if empty := TimeToClose(nil, nil); len(empty.BySeverity) != 5 || empty.ClosedBeforeReasons != 0 {
		t.Errorf("no findings: %+v", empty)
	}
}

func deref(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

// Each severity label lands in its own entry (review round 6: the main
// fixture's only CRITICAL row was a current finding and its only medium
// one was labelled MODERATE, so a broken CRITICAL or MEDIUM arm drew
// those closures under "unrated" and no test saw it).
func TestTimeToCloseSeverityLabels(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var rows []*model.VulnerabilityRow
	labels := map[string]string{"CRITICAL": "critical", "HIGH": "high", "MEDIUM": "medium", "MODERATE": "medium", "LOW": "low", "": "unrated", "NONE": "unrated"}
	want := map[string]int{}
	for label, entry := range labels {
		end := t0.Add(72 * time.Hour)
		rows = append(rows, &model.VulnerabilityRow{Severity: label, FirstDetectedAt: t0, ResolvedAt: &end, DependencyKind: "direct", VersionResolution: "locked"})
		want[entry]++
	}
	got := TimeToClose(rows, nil)
	for entry, n := range want {
		if got.BySeverity[entry].Closures != n {
			t.Errorf("%s holds %d closures, want %d (labels %v)", entry, got.BySeverity[entry].Closures, n, labels)
		}
	}
}
