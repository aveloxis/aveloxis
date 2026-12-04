// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package showcase renders the PUBLIC, SEO-indexable collection
// showcase pages (growth plan phase 4, 2026-08-02). The pages are
// generated as static HTML by `aveloxis generate-showcase` into the
// nginx docroot — full meta/OG/JSON-LD per page with ZERO auth-surface
// change (the api publicPaths allowlist is untouched; there is no
// live endpoint behind these pages).
//
// PRIVACY CONTRACT: the data types below are the ONLY thing templates
// can render. They deliberately carry no user names, no star state,
// and no group names other than admin-curated collection metadata —
// the generator queries with userID=0 and the types make leaking
// personal data structurally impossible.
package showcase

import (
	"fmt"
	"html/template"
	"io"
	"math"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// CollectionCard is one collection on the showcase index.
type CollectionCard struct {
	Slug        string
	Name        string
	Description string
	Groups      int
	Repos       int
}

// IndexData drives the showcase index page.
type IndexData struct {
	BaseURL     string // e.g. https://aveloxis.io — no trailing slash
	GeneratedAt time.Time
	Collections []CollectionCard
	// HasCompare links the static comparison demo (v0.27.80) when the
	// generator produced one.
	HasCompare bool
}

// RepoRow is one repository line on a collection page.
type RepoRow struct {
	Owner        string
	Name         string
	ForgeURL     string
	Issues       int64
	PRs          int64
	Commits      int64
	LastActivity string // YYYY-MM-DD or ""
	// PageSlug, when non-empty, links the repo name to its public
	// snapshot page at /showcase/repos/{PageSlug}.html (the top-N
	// repos of each collection get one). Empty = name links to the
	// forge as before.
	PageSlug string
}

// RepoLink names a showcase collection that features a repository.
type RepoLink struct {
	Slug string
	Name string
}

// RepoScorecardRow is one OpenSSF Scorecard check on a repo snapshot
// page. Score is 0–10; -1 means not applicable / inconclusive.
type RepoScorecardRow struct {
	Name  string
	Score float64
}

// RepoPageData drives one public repository snapshot page. Same
// privacy contract as the collection pages: repo-level facts only —
// there is structurally nowhere to put user names, stars, or group
// ownership.
type RepoPageData struct {
	BaseURL         string
	Slug            string
	Owner           string
	Name            string
	ForgeURL        string
	Description     string
	PrimaryLanguage string
	Archived        bool
	Issues          int64
	PRs             int64
	Commits         int64
	// Meta* are the FORGE's own totals from the latest repo_info
	// snapshot (v0.28.2, PDF items 1c+4): the tiles pair "gathered"
	// with "metadata N" sub-lines exactly like the authenticated repo
	// page, so the two surfaces show the same six-tile top line.
	// HasMetadata (v0.28.6, Copilot round 2) is the PRESENCE signal —
	// a snapshot can legitimately report 0 issues or PRs, so gating
	// each sub-line on its own count conflated "zero" with "no
	// snapshot" and dropped real zeros the authenticated page shows.
	HasMetadata   bool
	MetaIssues    int
	MetaPRs       int
	MetaCommits   int
	LastCollected string // YYYY-MM-DD or ""
	LastActivity  string // YYYY-MM-DD or ""
	GeneratedAt   time.Time
	Collections   []RepoLink // showcase collections featuring this repo

	// OpenSSF Scorecard latest snapshot. Nil overall + empty checks =
	// never scanned (rendered honestly, never as a zero score).
	ScorecardOverall *float64
	ScorecardAsOf    string // YYYY-MM-DD or ""
	ScorecardChecks  []RepoScorecardRow

	// Vulnerability posture (0.29.200; summary/70, 4.8). The counts are the
	// store's; what is said about them is decided by vulnclass.Coverage, the
	// function the API and the signed-in page use, through SetVulnCoverage.
	// The page never works out for itself whether a scan ran: its earlier
	// rule counted neither closed nor own-package findings and disagreed
	// with the other surfaces.
	VulnTotal    int
	VulnCritical int
	// VulnUnknownVersion (v0.29.70) counts the advisories of dependencies
	// that declare no version: not in VulnTotal (the version is not
	// determined), and said on the page so a repository never reads as
	// clean when it is merely not known.
	VulnUnknownVersion int
	// VulnAlert (0.29.257): the worded alert for current findings on a
	// malicious package or a known-exploited advisory, "" for none. The
	// one wording of the signed-in tile (vulnclass.FlaggedAlert). Shown
	// before the critical count: a malicious package carries no severity,
	// so a page that led with critical counts would read clean for it.
	VulnAlert string
	// VulnCountBlank: the tile shows a dash, because a 0 would claim a
	// check that did not happen. VulnClean: "no open vulnerabilities" may
	// be said. VulnState is the coverage line under the count,
	// VulnSecondLine what is beside it ("" for none), VulnAbsence what the
	// posture sentence says where it cannot say "no open vulnerabilities".
	// All five are set by SetVulnCoverage, which the generator always
	// calls; with no view it sets "coverage not known".
	VulnCountBlank bool
	VulnClean      bool
	VulnState      string
	VulnSecondLine string
	VulnAbsence    string
	// VulnLockfileCaution (0.29.214) is the caution under the posture
	// sentence when the repository's lockfiles went unread at the last
	// analysis; "" otherwise. Set by SetVulnCoverage with the others.
	VulnLockfileCaution string

	// ActivityChart is the static weekly-activity SVG (v0.27.80,
	// trailing 12 months) in the signed-in grammar: commits + issues +
	// PRs-opened STACKED, PRs-merged as a line overlay. Nil = no
	// collected activity in the window; the template renders the
	// honest empty state.
	ActivityChart *RepoChart

	// MetricCharts mirrors the signed-in repo page's per-metric
	// sections (2026-08-02 operator ask: "show all of the line graphs
	// a user will see when logged in"): one static chart per temporal
	// catalog metric, in catalog order. All-zero windows render flat —
	// honest data, not an omission.
	MetricCharts []RepoChart

	// HasCycloneDX/HasSPDX (v0.28.2, item 1b): a static SBOM file of
	// that format sits beside this page in repos/ ({slug}.cyclonedx
	// .json / {slug}.spdx.json). False = generation failed this run —
	// the button is omitted rather than 404ing.
	HasCycloneDX bool
	HasSPDX      bool

	// Contributors is the REDACTED top-contributors section (v0.28.2,
	// item 1e — operator decision 2026-08-23): the public pages show
	// real per-kind counts, activity classes, and cross-repo activity,
	// but NEVER forge identities. Server-side redaction, not CSS: the
	// generator emits a fake Placeholder name (blur-styled in the
	// template) and this struct DELIBERATELY has no Login / FullName /
	// email field — the structural absence IS the privacy guarantee,
	// pinned by TestShowcaseContributorTypeCarriesNoIdentity.
	Contributors []ShowcaseContributor
}

// ShowcaseContributor is one redacted contributor row. See the
// Contributors field doc — never add identity fields here.
type ShowcaseContributor struct {
	Placeholder    string // deterministic FAKE name, blur-rendered
	ActivityClass  string // v0.27.57 class; "" = unchecked
	Commits        int
	Issues         int
	PRs            int
	Reviews        int
	Comments       int
	Total          int
	ElsewhereRepos []string // other repos they're active in (names only; operator-accepted)
	// HistoryPending — the cross-repo history backfill hasn't reached
	// this contributor (gh_history_backfilled_at IS NULL) or the
	// elsewhere lookup was unavailable this run. THE HONESTY RULE
	// (v0.27.58): an empty elsewhere list must render as "history
	// pending", never as "active nowhere else". Boolean only — it
	// carries no identity.
	HistoryPending bool
}

// CollectionData drives one public collection page.
type CollectionData struct {
	BaseURL     string
	Slug        string
	Name        string
	Description string
	Groups      int
	TotalRepos  int
	GeneratedAt time.Time
	Repos       []RepoRow // top-N by collected issues; len may be < TotalRepos
	// CTARowAfter is the row index after which the sign-in reminder
	// renders as its own visually differentiated table row (2026-08-02
	// operator ask) — normally the index of the last featured row.
	// -1 = no CTA row.
	CTARowAfter int
}

// LegendItem is one entry in a chart's HTML legend.
type LegendItem struct {
	Label string
	Color string
}

// RepoChart is one static chart on a showcase page: the SVG is
// produced ONLY by RenderLineChartSVG (numbers and formatted dates —
// nothing attacker-influenced), which is the sole justification for
// the template.HTML type. Never assign forge-sourced strings to SVG.
type RepoChart struct {
	Title   string
	Caption string
	// Chip is the trend headline next to the title — trend.js's
	// chipHTML wording ("↑ +1.24/week · R² 0.42" or "no meaningful
	// trend · R² 0.03"). Empty = no fit / no trend on this chart.
	Chip   string
	Legend []LegendItem
	SVG    template.HTML
}

// CompareRepoRef is one repository on the static compare demo page.
type CompareRepoRef struct {
	Label string // owner/name
	Slug  string // snapshot-page slug
	Color string // series color, from ChartPalette
}

// ComparePageData drives the static 4-repo comparison demo page.
type ComparePageData struct {
	BaseURL     string
	GeneratedAt time.Time
	WindowLabel string
	Repos       []CompareRepoRef
	Charts      []RepoChart
}

// CompareCandidate is a featured repo considered for the compare demo.
type CompareCandidate struct {
	Slug     string
	Label    string
	Activity int64 // cached issue count — the comparability signal
}

// PickSimilarActivity chooses the n candidates with the most
// comparable activity levels (2026-08-02 operator ask: "repositories
// with approximately the same activity levels"): sort by activity
// descending, slide a window of n, and keep the window with the
// smallest (max+1)/(min+1) ratio — ties go to the higher-activity
// window. Fewer than n candidates come back unchanged.
func PickSimilarActivity(cands []CompareCandidate, n int) []CompareCandidate {
	if len(cands) <= n {
		return cands
	}
	sorted := append([]CompareCandidate(nil), cands...)
	// Stable: equal-activity ties keep the caller's (deterministic) order.
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Activity > sorted[j].Activity })
	best := 0
	bestRatio := math.MaxFloat64
	for i := 0; i+n <= len(sorted); i++ {
		ratio := float64(sorted[i].Activity+1) / float64(sorted[i+n-1].Activity+1)
		if ratio < bestRatio {
			bestRatio = ratio
			best = i
		}
	}
	return sorted[best : best+n]
}

var slugStrip = regexp.MustCompile(`[^a-z0-9]+`)

// SafeForgeURL returns raw when it is an absolute http/https URL with
// a host, and "" otherwise. v0.27.87 (Copilot round, PR #173):
// html/template escapes markup but NOT URL schemes, so a javascript:
// value reaching a template href on the public unauthenticated
// showcase would be an XSS vector. repo_git is validated at add time,
// making this defense-in-depth — but the showcase is exactly where a
// belt belongs. Templates render forge links only when ForgeURL is
// non-empty.
func SafeForgeURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return ""
	}
	return raw
}

// Slugify turns a collection name into a URL slug: lowercase,
// non-alphanumerics collapse to single hyphens, trimmed. Callers
// handle collisions (Slugify is pure); an empty result falls back to
// "collection".
func Slugify(name string) string {
	s := slugStrip.ReplaceAllString(strings.ToLower(name), "-")
	s = strings.Trim(s, "-")
	if s == "" {
		return "collection"
	}
	return s
}

// RepoSlug turns owner/name into the snapshot-page slug under
// /showcase/repos/. Callers handle collisions (rare — case variants
// are impossible for GitHub/GitLab rows post-v0.25.32, but e.g.
// "a-b/c" vs "a/b-c" can collide).
func RepoSlug(owner, name string) string {
	return Slugify(owner + " " + name)
}

// comma groups digits ("1234567" → "1,234,567") for the templates.
func comma(s string) string {
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	lead := len(s) % 3
	if lead > 0 {
		b.WriteString(s[:lead])
	}
	for i := lead; i < len(s); i += 3 {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}

var funcs = template.FuncMap{
	"comma":    func(n int64) string { return comma(fmt.Sprintf("%d", n)) },
	"commaInt": func(n int) string { return comma(fmt.Sprintf("%d", n)) },
	// sentence starts a wording as a sentence: its first letter upper
	// case. The wordings are lower case because they are also labels.
	"sentence": func(s string) string {
		if s == "" {
			return s
		}
		return strings.ToUpper(s[:1]) + s[1:]
	},
	// scoreClass maps an OpenSSF Scorecard score to its color chip
	// class — the same thresholds the GUI uses (v0.27.4 operator
	// decision): >=6 green, >=2.5 yellow, <2.5 red, negative = N/A.
	"scoreClass": func(s float64) string {
		switch {
		case s < 0:
			return "sc-na"
		case s >= 6:
			return "sc-good"
		case s >= 2.5:
			return "sc-mid"
		default:
			return "sc-bad"
		}
	},
	"score1": func(s float64) string {
		if s < 0 {
			return "N/A"
		}
		return strings.TrimSuffix(strings.TrimSuffix(fmt.Sprintf("%.1f", s), "0"), ".")
	},
	"deref": func(p *float64) float64 {
		if p == nil {
			return -1
		}
		return *p
	},
}

var tmpl = template.Must(template.New("showcase").Funcs(funcs).Parse(allTemplates))

// RenderIndex writes the showcase index page.
func RenderIndex(w io.Writer, d IndexData) error {
	return tmpl.ExecuteTemplate(w, "index", d)
}

// RenderCollection writes one public collection page.
func RenderCollection(w io.Writer, d CollectionData) error {
	return tmpl.ExecuteTemplate(w, "collection", d)
}

// RenderRepo writes one public repository snapshot page.
func RenderRepo(w io.Writer, d RepoPageData) error {
	return tmpl.ExecuteTemplate(w, "repo", d)
}

// RenderComparePage writes the static 4-repo comparison demo page.
func RenderComparePage(w io.Writer, d ComparePageData) error {
	return tmpl.ExecuteTemplate(w, "compare-demo", d)
}

// BuildSitemap emits sitemap.xml for the whole site: the static core
// pages, blog posts (relative paths like "blog/2026-08-intro.html"),
// the generated showcase pages, and the repo snapshot pages under
// /showcase/repos/. The GENERATOR is the single writer of sitemap.xml
// once deployed (the hand-written fallback in aveloxis-gui is
// replaced on the first run).
func BuildSitemap(baseURL string, staticPages, blogPages, slugs, repoSlugs []string, now time.Time) []byte {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">` + "\n")
	day := now.UTC().Format("2006-01-02")
	add := func(loc string) {
		b.WriteString("  <url><loc>" + template.HTMLEscapeString(loc) + "</loc><lastmod>" + day + "</lastmod></url>\n")
	}
	add(baseURL + "/")
	for _, p := range staticPages {
		add(baseURL + "/" + p)
	}
	sorted := append([]string(nil), blogPages...)
	sort.Strings(sorted)
	for _, p := range sorted {
		add(baseURL + "/" + p)
	}
	add(baseURL + "/showcase/index.html")
	slugsSorted := append([]string(nil), slugs...)
	sort.Strings(slugsSorted)
	for _, s := range slugsSorted {
		add(baseURL + "/showcase/" + s + ".html")
	}
	repoSorted := append([]string(nil), repoSlugs...)
	sort.Strings(repoSorted)
	for _, s := range repoSorted {
		add(baseURL + "/showcase/repos/" + s + ".html")
	}
	b.WriteString("</urlset>\n")
	return []byte(b.String())
}

// SetVulnCoverage fills the page's coverage fields from the one decision. A
// nil view (the coverage could not be decided) reads as not known: a count
// of zero is blank and a count that is not stays.
func (d *RepoPageData) SetVulnCoverage(v *vulnclass.CoverageView) {
	d.VulnState = vulnclass.CoverageLine(v)
	d.VulnSecondLine = vulnclass.CoverageSecondLineText(v)
	d.VulnAbsence = vulnclass.CoverageAbsenceClause(v)
	d.VulnLockfileCaution = vulnclass.CoverageLockfileCaution(v)
	if v == nil {
		d.VulnCountBlank, d.VulnClean = d.VulnTotal == 0, false
		return
	}
	d.VulnCountBlank, d.VulnClean = v.CountBlank, v.CleanResult
}
