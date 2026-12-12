// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// The fixtures of summary/70, 5.8 and 8.8: what an export says about an
// advisory in each state the store can hold it in, a malicious package, an
// exploited advisory, a withdrawn one, and a rating with no score. Every
// one is on the seed's flask component, so no reference dangles.
func sbomEnrichmentVulns() []*model.VulnerabilityRow {
	withdrawn := time.Unix(1_700_000_000, 0)
	on := func(v model.VulnerabilityRow) *model.VulnerabilityRow {
		v.PackageName, v.PackagePurl, v.Ecosystem = "flask", "pkg:pypi/flask@2.0.0", "PyPI"
		v.VersionResolution, v.DependencyKind, v.DependencyScope = "locked", "direct", "runtime"
		return &v
	}
	return []*model.VulnerabilityRow{
		// A stub: the store knows the identifier and nothing else.
		on(model.VulnerabilityRow{VulnID: "GHSA-stub-0001"}),
		// Seeded from the findings: a severity and a number, no vector.
		on(model.VulnerabilityRow{VulnID: "GHSA-seed-0001", Severity: "HIGH", CVSSScore: 7.1, Summary: "seeded", Source: "osv.dev"}),
		// Full: a version 3.1 vector and its score.
		on(model.VulnerabilityRow{VulnID: "GHSA-full-0001", Severity: "CRITICAL", CVSSScore: 9.8, CVSSVector: "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H", Summary: "full", Source: "osv.dev", FixedVersion: "2.2.5"}),
		// A vector that scores 0.0 is a score, not "no score".
		on(model.VulnerabilityRow{VulnID: "GHSA-zero-0001", Severity: "LOW", CVSSVector: "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:N/I:N/A:N", Source: "osv.dev"}),
		// A version 4 vector: stored and named, not scored by this server.
		on(model.VulnerabilityRow{VulnID: "GHSA-four-0001", Severity: "HIGH", CVSSVector: "CVSS:4.0/AV:N/AC:L/AT:N/PR:N/UI:N/VC:H/VI:H/VA:H/SC:N/SI:N/SA:N", Source: "osv.dev"}),
		// A version 4 vector beside a STORED score that came from an
		// earlier vector (a seeded row can hold both): the vector is
		// named and no score is given.
		on(model.VulnerabilityRow{VulnID: "GHSA-mixd-0001", Severity: "CRITICAL", CVSSScore: 9.8, CVSSVector: "CVSS:4.0/AV:N/AC:L/AT:N/PR:N/UI:N/VC:H/VI:H/VA:H/SC:N/SI:N/SA:N", Source: "osv.dev"}),
		// A scorable vector beside a stored score that is not its own: the
		// vector's score is written.
		on(model.VulnerabilityRow{VulnID: "GHSA-recm-0001", Severity: "HIGH", CVSSScore: 1.0, CVSSVector: "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H", Source: "osv.dev"}),
		// Malware: no severity, no vector.
		on(model.VulnerabilityRow{VulnID: "MAL-2026-0001", Severity: "UNKNOWN", Summary: "malicious code in flask", Source: "osv.dev", Malicious: true}),
		// Exploited, by two catalogues.
		on(model.VulnerabilityRow{VulnID: "GHSA-expl-0001", Severity: "HIGH", Source: "osv.dev", Exploited: true, ExploitedSources: []string{"kev", "euvd"}}),
		// Withdrawn: in neither document.
		on(model.VulnerabilityRow{VulnID: "GHSA-with-0001", Severity: "CRITICAL", CVSSScore: 9.8, Source: "osv.dev", WithdrawnAt: &withdrawn, Malicious: true}),
	}
}

func cdxProps(entry map[string]any) map[string]string {
	out := map[string]string{}
	list, _ := entry["properties"].([]any)
	for _, p := range list {
		pm := p.(map[string]any)
		out[pm["name"].(string)] = pm["value"].(string)
	}
	return out
}

func TestCycloneDXEnrichmentAndRatings(t *testing.T) {
	schema := loadSchema(t, "bom-1.7.schema.json")
	repo, deps, scan, _ := sbomVulnSeed()
	bare, err := generateCycloneDX(repo, deps, scan, sbomSeedGraph())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := AnnotateCycloneDXWithVulns(bare, sbomEnrichmentVulns())
	if err != nil {
		t.Fatal(err)
	}
	doc := assertCycloneDXSchemaConstraints(t, schema, raw)
	severities := schemaEnum(t, schema, "definitions", "severity", "enum")
	methods := schemaEnum(t, schema, "definitions", "scoreMethod", "enum")
	// What the schema says about a rating and a vulnerability's
	// properties, read from the pinned file and not assumed.
	if req, _ := dig(schema, "definitions", "rating", "required").([]any); len(req) != 0 {
		t.Fatalf("the pinned schema requires %v of a rating: a rating with no score would be invalid", req)
	}
	if dig(schema, "definitions", "vulnerability", "properties", "properties") == nil {
		t.Fatal("the pinned schema's vulnerability object has no properties field")
	}

	byID := map[string]map[string]any{}
	for _, e := range doc["vulnerabilities"].([]any) {
		em := e.(map[string]any)
		byID[em["id"].(string)] = em
		for _, r := range em["ratings"].([]any) {
			rm := r.(map[string]any)
			if s, _ := rm["severity"].(string); !severities[s] {
				t.Errorf("%s: severity %q is not in the schema's enum", em["id"], s)
			}
			if m, has := rm["method"]; has && !methods[m.(string)] {
				t.Errorf("%s: method %v is not in the schema's enum", em["id"], m)
			}
		}
	}
	if _, has := byID["GHSA-with-0001"]; has {
		t.Error("a withdrawn advisory is in the document")
	}
	if len(byID) != 9 {
		t.Fatalf("%d findings annotated, want the nine that are not withdrawn", len(byID))
	}
	if r := byID["GHSA-mixd-0001"]["ratings"].([]any)[0].(map[string]any); r["score"] != nil || r["method"] != "CVSSv4" {
		t.Errorf("a version 4 vector beside a stored 9.8: %v; want the vector named and NO score (the number is another vector's)", r)
	}
	if r := byID["GHSA-recm-0001"]["ratings"].([]any)[0].(map[string]any); r["score"] != 9.8 {
		t.Errorf("a 3.1 vector that scores 9.8 beside a stored 1.0: %v; want the vector's own score", r)
	}
	rating := func(id string) map[string]any { return byID[id]["ratings"].([]any)[0].(map[string]any) }
	has := func(m map[string]any, k string) bool { _, ok := m[k]; return ok }

	// No vector: no score, no vector, no method. The severity stays.
	for _, id := range []string{"GHSA-stub-0001", "MAL-2026-0001", "GHSA-expl-0001"} {
		r := rating(id)
		if has(r, "score") || has(r, "vector") || has(r, "method") {
			t.Errorf("%s has no vector and its rating is %v: a missing score must be absent, never 0", id, r)
		}
	}
	if r := rating("GHSA-stub-0001"); r["severity"] != "unknown" {
		t.Errorf("a stub's severity is %v, want unknown", r["severity"])
	}
	// A stored number with no vector is still a number.
	if r := rating("GHSA-seed-0001"); r["score"] != 7.1 || has(r, "vector") || has(r, "method") {
		t.Errorf("a seeded advisory's rating is %v, want its score and no vector or method", r)
	}
	if r := rating("GHSA-full-0001"); r["score"] != 9.8 || r["method"] != "CVSSv31" || !has(r, "vector") {
		t.Errorf("a full advisory's rating is %v", r)
	}
	// 0.0 from a vector the server scores is a score.
	if r := rating("GHSA-zero-0001"); !has(r, "score") || r["score"] != 0.0 || r["method"] != "CVSSv31" {
		t.Errorf("a vector that scores 0.0: %v, want score 0 present", r)
	}
	// Version 4: named, not scored.
	if r := rating("GHSA-four-0001"); has(r, "score") || r["method"] != "CVSSv4" || !strings.HasPrefix(r["vector"].(string), "CVSS:4.0/") {
		t.Errorf("a version 4 vector: %v, want the vector and method and no score", r)
	}

	if p := cdxProps(byID["MAL-2026-0001"]); len(p) != 1 || p["aveloxis:malicious"] != "true" {
		t.Errorf("the malicious package's properties: %v", p)
	}
	if p := cdxProps(byID["GHSA-expl-0001"]); len(p) != 2 || p["aveloxis:exploited"] != "true" || p["aveloxis:exploited_sources"] != "euvd,kev" {
		t.Errorf("the exploited advisory's properties: %v (sources sorted, joined by a comma)", p)
	}
	if _, has := byID["GHSA-full-0001"]["properties"]; has {
		t.Error("an advisory with no mark carries properties")
	}
	// The recommendation states the fact; it gives no instruction.
	if got := byID["GHSA-full-0001"]["recommendation"]; got != "Fix published in 2.2.5" {
		t.Errorf("recommendation = %v", got)
	}
}

// SPDX 2.3 has one comment string per advisory reference: malicious,
// exploited and version-not-determined go there, in that order.
func TestSPDXCommentCarriesTheMarksInAFixedOrder(t *testing.T) {
	schema := loadSchema(t, "spdx-2.3.schema.json")
	repo, deps, scan, _ := sbomVulnSeed()
	bare, err := generateSPDX(repo, deps, scan, sbomSeedGraph())
	if err != nil {
		t.Fatal(err)
	}
	vulns := sbomEnrichmentVulns()
	// One finding that is all three at once, on the seed's versionless
	// dependency.
	vulns = append(vulns, &model.VulnerabilityRow{VulnID: "MAL-2026-0002", PackageName: "loose", PackagePurl: "pkg:pypi/loose", Ecosystem: "PyPI",
		Severity: "UNKNOWN", VersionResolution: "unpinned", DependencyKind: "direct", DependencyScope: "runtime",
		Malicious: true, Exploited: true, ExploitedSources: []string{"kev"}})
	raw, err := AnnotateSPDXWithVulns(bare, vulns)
	if err != nil {
		t.Fatal(err)
	}
	doc := assertSPDXSchemaConstraints(t, schema, raw)
	comments := map[string]any{}
	for _, p := range doc["packages"].([]any) {
		refs, _ := p.(map[string]any)["externalRefs"].([]any)
		for _, r := range refs {
			rm := r.(map[string]any)
			if rm["referenceType"] == "advisory" {
				comments[strings.TrimPrefix(rm["referenceLocator"].(string), "https://osv.dev/vulnerability/")] = rm["comment"]
			}
		}
	}
	if _, has := comments["GHSA-with-0001"]; has {
		t.Error("a withdrawn advisory is in the document")
	}
	if len(comments) != 10 {
		t.Fatalf("%d advisory references, want ten (%v)", len(comments), comments)
	}
	want := SPDXMaliciousComment + " " + SPDXExploitedCommentPrefix + "kev. " + vulnclass.VersionNotDeterminedDetail
	if comments["MAL-2026-0002"] != want {
		t.Errorf("all three at once:\n got %q\nwant %q", comments["MAL-2026-0002"], want)
	}
	if comments["MAL-2026-0001"] != SPDXMaliciousComment {
		t.Errorf("malicious alone: %q", comments["MAL-2026-0001"])
	}
	if comments["GHSA-expl-0001"] != SPDXExploitedCommentPrefix+"euvd, kev." {
		t.Errorf("exploited alone: %q", comments["GHSA-expl-0001"])
	}
	if c, has := comments["GHSA-full-0001"]; has && c != nil {
		t.Errorf("an advisory with no mark carries a comment: %v", c)
	}
}
