// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// The two own-package reasons, as a client reads them in the vulnerabilities
// answer: on the finding, in the counts and in the time-to-close object. A
// closure with either is in "resolved" and is not in "resolved_unlabelled".
func TestTheOwnPackageReasonsInTheAnswer(t *testing.T) {
	opened := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	at := opened.Add(10 * 24 * time.Hour)
	closed := func(id, kind, reason string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackagePurl: "pkg:maven/g/" + id + "@1.0", Ecosystem: "maven", Severity: "HIGH",
			VersionResolution: "exact", DependencyKind: kind, FirstDetectedAt: opened, ResolvedAt: &at, ClosedReason: reason}
	}
	rows := []*model.VulnerabilityRow{
		closed("left-out", "direct", model.ClosedExcludedAsOwn),
		closed("left-out-transitive", "transitive", model.ClosedExcludedAsOwn),
		closed("was-own", "self", model.ClosedNoLongerOwn),
		closed("fixed", "direct", ""),
	}
	findings := make([]vulnJSON, 0, len(rows))
	for _, v := range rows {
		findings = append(findings, vulnJSONOf(v))
	}
	raw, err := json.Marshal(map[string]any{"vulnerabilities": findings, "counts": vulnCounts(rows),
		"time_to_close": vulnclass.TimeToClose(rows, &opened)})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Vulnerabilities []struct {
			VulnID       string `json:"vuln_id"`
			Class        string `json:"class"`
			ClosedReason string `json:"closed_reason"`
		} `json:"vulnerabilities"`
		Counts      map[string]int `json:"counts"`
		TimeToClose struct {
			ByReason   map[string]int `json:"by_reason"`
			BySeverity map[string]struct {
				Closures int `json:"closures"`
			} `json:"by_severity"`
		} `json:"time_to_close"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	reasons := map[string]string{}
	for _, v := range got.Vulnerabilities {
		if v.Class != "closed" {
			t.Errorf("%s: class %q, want closed", v.VulnID, v.Class)
		}
		reasons[v.VulnID] = v.ClosedReason
	}
	if want := map[string]string{"left-out": "excluded_as_own", "left-out-transitive": "excluded_as_own", "was-own": "no_longer_own", "fixed": ""}; !mapsEqual(reasons, want) {
		t.Errorf("closed_reason by finding = %v, want %v", reasons, want)
	}
	for key, want := range map[string]int{
		"resolved": 4, "resolved_excluded_as_own": 2, "resolved_no_longer_own": 1, "resolved_unlabelled": 1,
		"resolved_other_reason": 0, "current": 0, "self": 0,
	} {
		if n, present := got.Counts[key]; !present || n != want {
			t.Errorf("counts.%s = %d (present %v), want %d", key, n, present, want)
		}
	}
	sum := 0
	for k, n := range got.Counts {
		if strings.HasPrefix(k, "resolved_") {
			sum += n
		}
	}
	if sum != got.Counts["resolved"] {
		t.Errorf("the resolved_ keys sum to %d, and resolved is %d", sum, got.Counts["resolved"])
	}
	// Time to close measures fixes of exposure. The two dependencies left
	// out as own are counted beside it; the own-package finding is in none
	// of its counts.
	if n, present := got.TimeToClose.ByReason["excluded_as_own"]; !present || n != 2 {
		t.Errorf("time_to_close.by_reason.excluded_as_own = %d (present %v), want 2", n, present)
	}
	if n, present := got.TimeToClose.ByReason["no_longer_own"]; !present || n != 0 {
		t.Errorf("time_to_close.by_reason.no_longer_own = %d (present %v), want 0 and present", n, present)
	}
	if n := got.TimeToClose.BySeverity["high"].Closures; n != 1 {
		t.Errorf("time_to_close.by_severity.high.closures = %d, want 1: only the fix is a closure the measure counts", n)
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// A repository with no finding has every reason's key, at 0: a client reads
// a number, not an absence.
func TestEveryClosedReasonHasItsCountKeyOnAnEmptyRepository(t *testing.T) {
	raw, err := json.Marshal(vulnCounts(nil))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]int
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	for _, r := range vulnclass.ClosedReasons {
		if n, present := got["resolved_"+r]; !present || n != 0 {
			t.Errorf("counts.resolved_%s = %d (present %v), want 0 and present", r, n, present)
		}
	}
	for _, r := range []string{model.ClosedExcludedAsOwn, model.ClosedNoLongerOwn} {
		if _, present := got["resolved_"+r]; !present {
			t.Errorf("counts has no resolved_%s", r)
		}
	}
}

// Every reason is in the API reference and the two pages that explain it,
// under the names the answer uses, and the reference names no reason the
// program does not have. A reason added to the program and not to these
// fails here.
func TestEveryClosedReasonIsDocumented(t *testing.T) {
	const route = "GET /api/v1/repos/{repoID}/vulnerabilities"
	doc := openAPIDocument(t)
	schema := specJSONSchema(t, route, 200)
	props, _ := schema["properties"].(map[string]any)
	counts, _ := props["counts"].(map[string]any)
	countKeys, _ := counts["properties"].(map[string]any)
	if len(countKeys) < 10 {
		t.Fatalf("the reference's counts object of %s was not found (%d keys): the route or its schema moved", route, len(countKeys))
	}
	finding := resolveRef(doc, map[string]any{"$ref": "#/components/schemas/Vulnerability"})
	findingProps, _ := finding["properties"].(map[string]any)
	reasonField, _ := findingProps["closed_reason"].(map[string]any)
	reasonText, _ := reasonField["description"].(string)
	if reasonText == "" {
		t.Fatal("the reference's Vulnerability.closed_reason has no description: the field or its schema moved")
	}
	timeToClose := resolveRef(doc, map[string]any{"$ref": "#/components/schemas/TimeToClose"})
	ttcProps, _ := timeToClose["properties"].(map[string]any)
	byReason, _ := ttcProps["by_reason"].(map[string]any)
	byReasonText, _ := byReason["description"].(string)
	if byReasonText == "" {
		t.Fatal("the reference's TimeToClose.by_reason has no description: the field or its schema moved")
	}

	lifecycle := mustReadFile(t, "../../docs/architecture/vulnerability-and-sbom.md")
	guide := mustReadFile(t, "../../docs/guide/api.md")
	listed := map[string]bool{}
	for _, r := range vulnclass.ClosedReasons {
		listed[r] = true
		if _, ok := countKeys["resolved_"+r]; !ok {
			t.Errorf("docs/api/openapi.yaml: the counts of %s have no resolved_%s", route, r)
		}
		if !strings.Contains(reasonText, "`"+r+"`") {
			t.Errorf("docs/api/openapi.yaml: the description of closed_reason does not name `%s`", r)
		}
		if !strings.Contains(lifecycle, "| `"+r+"` |") {
			t.Errorf("docs/architecture/vulnerability-and-sbom.md: the table of closing reasons has no row for `%s`", r)
		}
		if !strings.Contains(guide, "`resolved_"+r+"`") {
			t.Errorf("docs/guide/api.md does not name the count key `resolved_%s`", r)
		}
	}
	// The other way: a resolved_ key or a table row for a reason the
	// program does not have is a stale one.
	var stale []string
	for k := range countKeys {
		if r, isPart := strings.CutPrefix(k, "resolved_"); isPart && !listed[r] && k != vulnclass.ResolvedUnlabelledKey && k != vulnclass.ResolvedOtherReasonKey {
			stale = append(stale, "openapi counts."+k)
		}
	}
	table := lifecycle[strings.Index(lifecycle, "| `closed_reason` | What happened |"):]
	if end := strings.Index(table, "\n\n"); end > 0 {
		table = table[:end]
	}
	rows := 0
	for _, m := range regexp.MustCompile("(?m)^\\| `([a-z_]+)` \\|").FindAllStringSubmatch(table, -1) {
		if m[1] == "closed_reason" {
			continue // the heading row
		}
		rows++
		if !listed[m[1]] {
			stale = append(stale, "table row "+m[1])
		}
	}
	if rows != len(vulnclass.ClosedReasons) {
		t.Errorf("the table of closing reasons was read as %d rows; want one for each of the %d reasons", rows, len(vulnclass.ClosedReasons))
	}
	sort.Strings(stale)
	if len(stale) > 0 {
		t.Errorf("the docs name closing reasons the program does not have: %v", stale)
	}
	for _, k := range []string{vulnclass.ResolvedUnlabelledKey, vulnclass.ResolvedOtherReasonKey} {
		if _, ok := countKeys[k]; !ok {
			t.Errorf("docs/api/openapi.yaml: the counts of %s have no %s", route, k)
		}
	}
	// by_reason is keyed by reason: the reference says which is always 0
	// there, since a client would otherwise wait for it.
	if !strings.Contains(byReasonText, "`"+model.ClosedNoLongerOwn+"`") {
		t.Errorf("docs/api/openapi.yaml: the description of time_to_close.by_reason does not say what it does with `%s`", model.ClosedNoLongerOwn)
	}
}
