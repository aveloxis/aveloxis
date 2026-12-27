// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import (
	"sort"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// TimeToCloseStart names where the clock starts: when the finding was first
// detected in this repository, which is not when the advisory was
// published.
const TimeToCloseStart = "first_detected_here"

// The severities time to close is split by. A malicious package's closure
// falls under unrated, since its record carries no severity.
var timeToCloseSeverities = []string{"critical", "high", "medium", "low", "unrated"}

// TimeToCloseBucket is one severity's part of the measure.
type TimeToCloseBucket struct {
	// MedianDays and MeanDays are nil when there is no closure: unknown is
	// never 0.
	MedianDays *float64 `json:"median_days"`
	MeanDays   *float64 `json:"mean_days"`
	Closures   int      `json:"closures"`
	// DetectedAtFirstScan: closures of findings first detected at the
	// repository's first scan, whose true start is therefore not known.
	DetectedAtFirstScan int `json:"detected_at_first_scan"`
}

// TimeToCloseView is the time-to-close object (summary/70, 8.3). It is
// "time to close", not "time to resolve": the measure is over closures
// with no reason, of findings that were exposure while open. Everything
// else that ends a finding is counted beside the measure, never inside it.
type TimeToCloseView struct {
	Start      string                       `json:"start"`
	BySeverity map[string]TimeToCloseBucket `json:"by_severity"`
	// ClosedBeforeReasons: closures made before reasons were recorded,
	// which therefore cannot be told from reasoned ones. Reported apart.
	ClosedBeforeReasons int `json:"closed_before_reasons"`
	// ByReason counts the closures with each reason, over the measure's
	// own population. The three reasons that hand the clock to a successor
	// are informational; none is in the measure. A reason that labels only
	// findings outside that population is always 0: no_longer_own labels
	// findings about the repository's own package.
	ByReason map[string]int `json:"by_reason"`
	// Withdrawn: findings whose advisory was withdrawn.
	Withdrawn int `json:"withdrawn"`
	// FirstScanIsProxy: the repository's first-scan time was not stored
	// (it was scanned before that was recorded), and its earliest
	// detection stands in for it.
	FirstScanIsProxy bool `json:"first_scan_is_proxy"`
}

// TimeToClose computes the object over a repository's (or a scope's)
// findings. firstScanAt is the repository's stored first-scan time, nil
// when it has none.
func TimeToClose(rows []*model.VulnerabilityRow, firstScanAt *time.Time) TimeToCloseView {
	proxy := firstScanAt == nil
	if proxy {
		for _, v := range rows {
			if firstScanAt == nil || v.FirstDetectedAt.Before(*firstScanAt) {
				at := v.FirstDetectedAt
				firstScanAt = &at
			}
		}
	}
	return timeToClose(rows, func(_ int, v *model.VulnerabilityRow) bool {
		return firstScanAt != nil && !v.FirstDetectedAt.After(*firstScanAt)
	}, proxy)
}

// TimeToCloseAcross is TimeToClose over findings of several repositories
// (a package's findings in a scope): each row comes with whether it was
// first detected at its own repository's first scan, which only the
// reader of the rows can know, and anyProxy says that for at least one
// repository the earliest detection stood in for a first-scan time that
// was not stored.
func TimeToCloseAcross(rows []*model.VulnerabilityRow, atFirstScan []bool, anyProxy bool) TimeToCloseView {
	return timeToClose(rows, func(i int, _ *model.VulnerabilityRow) bool { return i < len(atFirstScan) && atFirstScan[i] }, anyProxy)
}

func timeToClose(rows []*model.VulnerabilityRow, detectedAtFirstScan func(int, *model.VulnerabilityRow) bool, proxy bool) TimeToCloseView {
	view := TimeToCloseView{Start: TimeToCloseStart, BySeverity: map[string]TimeToCloseBucket{}, ByReason: map[string]int{}, FirstScanIsProxy: proxy}
	for _, r := range ClosedReasons {
		view.ByReason[r] = 0
	}
	days := map[string][]float64{}
	atFirst := map[string]int{}
	for i, v := range rows {
		// "Exposure while open" is read from the row's own columns: the
		// class of a closed finding says only closed.
		if v.DependencyKind == model.DependencyKindSelf || IsVersionNotDetermined(v) {
			continue
		}
		switch Of(v) {
		case Withdrawn:
			view.Withdrawn++
			continue
		case Closed:
		default:
			continue
		}
		switch {
		case v.ClosedReason != "":
			if _, known := view.ByReason[v.ClosedReason]; known {
				view.ByReason[v.ClosedReason]++
			}
			continue
		case v.ClosedBeforeReasons:
			view.ClosedBeforeReasons++
			continue
		}
		sev := timeToCloseSeverity(v.Severity)
		days[sev] = append(days[sev], v.ResolvedAt.Sub(v.FirstDetectedAt).Hours()/24)
		if detectedAtFirstScan(i, v) {
			atFirst[sev]++
		}
	}
	for _, sev := range timeToCloseSeverities {
		b := TimeToCloseBucket{Closures: len(days[sev]), DetectedAtFirstScan: atFirst[sev]}
		if d := days[sev]; len(d) > 0 {
			sort.Float64s(d)
			median := d[len(d)/2]
			if len(d)%2 == 0 {
				median = (d[len(d)/2-1] + d[len(d)/2]) / 2
			}
			sum := 0.0
			for _, x := range d {
				sum += x
			}
			mean := sum / float64(len(d))
			b.MedianDays, b.MeanDays = &median, &mean
		}
		view.BySeverity[sev] = b
	}
	return view
}

func timeToCloseSeverity(s string) string {
	switch strings.ToUpper(s) {
	case "CRITICAL":
		return "critical"
	case "HIGH":
		return "high"
	case "MEDIUM", "MODERATE":
		return "medium"
	case "LOW":
		return "low"
	}
	return "unrated"
}
