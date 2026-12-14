// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

// 0.29.241 (summary/70, 8.2 and 5.4): the withdrawn class, the tier and the
// stored facts in the vulnerability payload, and the counts that name
// flagged findings wherever they are.

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

func tierRows() []*model.VulnerabilityRow {
	closed := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	before, after := closed.Add(-time.Hour), closed.Add(time.Hour)
	r := func(id string, mut func(*model.VulnerabilityRow)) *model.VulnerabilityRow {
		v := &model.VulnerabilityRow{VulnID: id, PackageName: "p", PackagePurl: "pkg:npm/p@1.0.0", Ecosystem: "npm",
			Severity: "HIGH", Source: "osv.dev", VersionResolution: "locked", DependencyKind: "direct"}
		mut(v)
		return v
	}
	versionless := func(v *model.VulnerabilityRow) { v.VersionResolution = "unpinned" }
	return []*model.VulnerabilityRow{
		r("mal", func(v *model.VulnerabilityRow) { v.Malicious = true; v.Severity = "UNKNOWN" }),
		r("mal-and-exploited", func(v *model.VulnerabilityRow) { v.Malicious, v.Exploited = true, true }),
		r("exploited", func(v *model.VulnerabilityRow) { v.Exploited = true; v.ExploitedSources = []string{"kev"} }),
		r("exploited-likely", func(v *model.VulnerabilityRow) { v.Exploited, v.Likely = true, true }),
		r("likely", func(v *model.VulnerabilityRow) { v.Likely = true; v.FixedVersion = "2.0.0" }),
		r("fix", func(v *model.VulnerabilityRow) { v.FixedVersion = "2.0.0" }),
		r("nofix", func(v *model.VulnerabilityRow) {}),
		r("nofix-critical", func(v *model.VulnerabilityRow) { v.Severity = "CRITICAL" }),
		r("versionless-mal", func(v *model.VulnerabilityRow) { versionless(v); v.Malicious = true }),
		r("versionless-exploited", func(v *model.VulnerabilityRow) { versionless(v); v.Exploited = true }),
		r("versionless-plain", versionless),
		r("self-mal-exploited", func(v *model.VulnerabilityRow) { v.DependencyKind = "self"; v.Malicious, v.Exploited = true, true }),
		r("self-plain", func(v *model.VulnerabilityRow) { v.DependencyKind = "self" }),
		r("withdrawn-current", func(v *model.VulnerabilityRow) { v.WithdrawnAt = &before; v.Exploited = true; v.Severity = "CRITICAL" }),
		r("withdrawn-self", func(v *model.VulnerabilityRow) { v.DependencyKind = "self"; v.WithdrawnAt = &before }),
		r("withdrawn-versionless", func(v *model.VulnerabilityRow) { versionless(v); v.WithdrawnAt = &before }),
		r("withdrawn-then-closed", func(v *model.VulnerabilityRow) { v.WithdrawnAt, v.ResolvedAt = &before, &closed }),
		r("closed-then-withdrawn", func(v *model.VulnerabilityRow) { v.WithdrawnAt, v.ResolvedAt = &after, &closed; v.Exploited = true }),
		r("closed", func(v *model.VulnerabilityRow) { v.ResolvedAt = &closed; v.ClosedReason = "superseded" }),
	}
}

func TestVulnCountsNameTiersAndFlaggedFindings(t *testing.T) {
	got := vulnCounts(tierRows())
	want := map[string]int{
		"current": 8, "critical": 1, "withdrawn": 4, "resolved": 2, "self": 2, "unknown_version": 3,
		"tier_malware": 2, "tier_exploited": 2, "tier_likely": 1, "tier_fix_published": 1, "tier_no_fix_published": 2,
		"exploited_current": 3, "malicious_unknown_version": 1, "exploited_unknown_version": 1,
		"malicious_self": 1, "exploited_self": 1,
		"malicious_anywhere": 3, "exploited_anywhere": 4,
	}
	for k, w := range want {
		if n, ok := got[k]; !ok || n != w {
			t.Errorf("counts[%q] = %d (present %v), want %d", k, n, ok, w)
		}
	}
	// The pins of 8.2.
	sum := 0
	for _, tier := range vulnclass.Tiers {
		sum += got[vulnclass.TierCountKey(tier)]
	}
	if sum != got["current"] {
		t.Errorf("the tier counts sum to %d, current is %d", sum, got["current"])
	}
	if got["malicious_anywhere"] != got["tier_malware"]+got["malicious_unknown_version"] {
		t.Errorf("malicious_anywhere %d is not tier_malware %d + malicious_unknown_version %d",
			got["malicious_anywhere"], got["tier_malware"], got["malicious_unknown_version"])
	}
	if got["exploited_anywhere"] != got["exploited_current"]+got["exploited_unknown_version"] {
		t.Errorf("exploited_anywhere %d is not exploited_current %d + exploited_unknown_version %d",
			got["exploited_anywhere"], got["exploited_current"], got["exploited_unknown_version"])
	}
	if got["exploited_current"] < got["tier_exploited"] {
		t.Errorf("exploited_current %d is below tier_exploited %d", got["exploited_current"], got["tier_exploited"])
	}
	parts := got[vulnclass.ResolvedUnlabelledKey] + got[vulnclass.ResolvedOtherReasonKey]
	for _, reason := range vulnclass.ClosedReasons {
		parts += got[vulnclass.ResolvedCountKey(reason)]
	}
	if parts != got["resolved"] {
		t.Errorf("the resolved parts sum to %d, resolved is %d", parts, got["resolved"])
	}
	// Every key is present on an empty repository too: a client reads 0, not absence.
	empty := vulnCounts(nil)
	for k := range want {
		if _, ok := empty[k]; !ok {
			t.Errorf("counts of a repository with no findings lack %q", k)
		}
	}
}

func TestVulnRowCarriesTheAdvisoryFacts(t *testing.T) {
	byID := map[string]map[string]any{}
	for _, v := range tierRows() {
		raw, err := json.Marshal(vulnJSONOf(v))
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		byID[v.VulnID] = m
	}
	// The three facts and cve_rejected are on every row, whatever its class.
	for id, m := range byID {
		for _, k := range []string{"malicious", "exploited", "likely", "cve_rejected"} {
			if _, ok := m[k].(bool); !ok {
				t.Errorf("%s: %q is %v, want a boolean on every row", id, k, m[k])
			}
		}
	}
	if got := byID["exploited"]["tier"]; got != "exploited" {
		t.Errorf("tier of an exploited exposure finding = %v", got)
	}
	if got := byID["exploited"]["exploited_sources"]; len(got.([]any)) != 1 || got.([]any)[0] != "kev" {
		t.Errorf("exploited_sources = %v", got)
	}
	if _, ok := byID["versionless-mal"]["tier"]; ok {
		t.Errorf("a version-not-determined finding carries a tier: %v", byID["versionless-mal"]["tier"])
	}
	if byID["versionless-mal"]["malicious"] != true {
		t.Error("a malicious version-not-determined finding does not say malicious")
	}
	if got := byID["withdrawn-current"]["class"]; got != "withdrawn" {
		t.Errorf("class of a current finding of a withdrawn advisory = %v", got)
	}
	if _, ok := byID["withdrawn-current"]["withdrawn_at"].(string); !ok {
		t.Error("a withdrawn finding carries no withdrawn_at")
	}
	// Closed first, withdrawn later: a closure that shows both dates.
	late := byID["closed-then-withdrawn"]
	if late["class"] != "closed" {
		t.Errorf("class of a finding closed before the withdrawal = %v", late["class"])
	}
	if _, ok := late["withdrawn_at"].(string); !ok {
		t.Error("a finding closed first and withdrawn later does not show the withdrawal date")
	}
	if _, ok := late["resolved_at"].(string); !ok {
		t.Error("a finding closed first and withdrawn later does not show the close date")
	}
	if _, ok := byID["nofix"]["withdrawn_at"]; ok {
		t.Error("a finding whose advisory stands carries withdrawn_at")
	}
}

// source_values is what makes each source's own statement reachable from
// the row (summary/70, 8.6): the severity with its score and vector by its
// source, and, when there are any, who says exploited and which CVE record
// is rejected, each with the time the statement began.
func TestVulnRowCarriesSourceValues(t *testing.T) {
	since := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	v := &model.VulnerabilityRow{VulnID: "GHSA-x", PackageName: "p", PackagePurl: "pkg:npm/p@1.0.0", Ecosystem: "npm",
		Severity: "HIGH", CVSSScore: 7.5, CVSSVector: "CVSS:3.1/AV:N", Source: "osv.dev", Exploited: true, CVERejected: true,
		ExploitedBy: []model.SourceStatement{{Source: "kev", SourceID: "CVE-2026-0001", Since: since}},
		RejectedBy:  []model.SourceStatement{{Source: "cve", SourceID: "CVE-2026-0002", Since: since}}}
	raw, err := json.Marshal(vulnJSONOf(v))
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		SourceValues struct {
			Severity []struct {
				Source, Severity, CVSSVector string
				CVSSScore                    float64 `json:"cvss_score"`
			} `json:"severity"`
			Exploited []struct {
				Source string    `json:"source"`
				ID     string    `json:"id"`
				Since  time.Time `json:"since"`
			} `json:"exploited"`
			CVERejected []struct {
				Source string `json:"source"`
				ID     string `json:"id"`
			} `json:"cve_rejected"`
		} `json:"source_values"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	sv := got.SourceValues
	if len(sv.Severity) != 1 || sv.Severity[0].Source != "osv.dev" || sv.Severity[0].Severity != "HIGH" || sv.Severity[0].CVSSScore != 7.5 {
		t.Errorf("severity by source: %+v", sv.Severity)
	}
	if len(sv.Exploited) != 1 || sv.Exploited[0].Source != "kev" || sv.Exploited[0].ID != "CVE-2026-0001" || !sv.Exploited[0].Since.Equal(since) {
		t.Errorf("exploited by source: %+v", sv.Exploited)
	}
	if len(sv.CVERejected) != 1 || sv.CVERejected[0].ID != "CVE-2026-0002" {
		t.Errorf("rejected by source: %+v", sv.CVERejected)
	}
	// A row with nothing to say by source still names where its severity
	// comes from, and sends no empty lists.
	plain, _ := json.Marshal(vulnJSONOf(&model.VulnerabilityRow{VulnID: "GHSA-y", Severity: "LOW", Source: "osv.dev"}))
	if s := string(plain); !strings.Contains(s, `"source_values":{"severity":[{"source":"osv.dev","severity":"LOW"`) || strings.Contains(s, `"exploited":[`) {
		t.Errorf("a plain row's source_values: %s", s)
	}
}
