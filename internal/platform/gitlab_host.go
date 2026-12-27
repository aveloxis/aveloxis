// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// PublicGitLabWebBase is gitlab.com's web base: the default of
// web.gitlab_base_url (the instance people sign in through) and the
// instance recorded on a GitLab account when none was configured. The
// one spelling (0.29.101; five sites each had their own).
const PublicGitLabWebBase = "https://gitlab.com"

// PublicGitLabAPIBase is gitlab.com's API base: the default of
// gitlab.base_url.
const PublicGitLabAPIBase = PublicGitLabWebBase + GitLabAPISuffix

// GitLabAPISuffix is the path every GitLab REST API base ends in. The
// GitLab client appends nothing to its base, so a gitlab.base_url without
// it would send every REST call to the wrong path (GraphQL alone would be
// right: its endpoint is derived by removing the suffix); GitLabWebBaseForAPI
// therefore names no instance without it (0.29.101, deferred from the
// 0.29.100 round 5).
const GitLabAPISuffix = "/api/v4"

// GitLabHints is the GitLab web-base hint list every URL classifier takes
// on 0.29 (stage 1 of summary/59): the configured instance's web base, or
// none. The forge-instances release's `gitlab.instances` replaces the derivation; the callers
// keep the []string shape.
func GitLabHints(configuredAPIBase string) []string {
	base, _ := GitLabWebBaseForAPI(configuredAPIBase)
	return GitLabWebHints(base)
}

// GitLabWebHints is the hint list for one configured instance's web base
// (GitLabWebBaseForAPI's form; "" without an instance → nil): the one
// spelling every classifier takes — ParseRepoURLWithHints,
// ParseAnyRepoURLWithHints and ParseOrgRef (round-3 review of 0.29.100).
func GitLabWebHints(webBase string) []string {
	if webBase == "" {
		return nil
	}
	return []string{webBase}
}

// GitLabWebBaseForAPI derives the configured GitLab instance's web base
// URL (model.NormalizeInstanceWebBase's form) from gitlab.base_url — the API
// URL with its /api/v4 suffix removed — and true; ("", false) when no
// instance is configured or the URL does not name one: no scheme or host,
// a query, a fragment, a user name, or no GitLabAPISuffix (exact, lower
// case: GitLab's API path; a value without it is a web URL, and the REST
// client would append to it). The trim is the client's — ONE trailing
// slash (NewHTTPClient's) — so a value the gate admits is the value the
// wire sees: "…/api/v4//" is refused, not sent as "…/api/v4//projects"
// (round 2 of 0.29.101). On this release it is the ONE hint
// ParseRepoURLWithHints and ParseOrgRef take (stage 1 of summary/59), and
// the rule config.Load refuses gitlab.base_url by; the forge-instances release replaces it with
// the instances registry.
func GitLabWebBaseForAPI(configuredAPIBase string) (string, bool) {
	trimmed := strings.TrimSuffix(strings.TrimSpace(configuredAPIBase), "/")
	webPart, hasSuffix := strings.CutSuffix(trimmed, GitLabAPISuffix)
	if trimmed == "" || !hasSuffix {
		return "", false
	}
	base, err := model.NormalizeInstanceWebBase(webPart)
	if err != nil {
		return "", false
	}
	return base, true
}

// GitLabAPIBaseForURL is the API base GitLab keys may be sent to for a URL:
// the configured instance's (gitlab.base_url) when the URL is on that
// instance by the ONE host rule every GitLab gate applies (OnGitLabInstance).
// A URL elsewhere, no configuration or an unusable base: ok false, and no
// keyed client is built (v0.29.11; round-2 review of 0.29.100: the scan's
// gate admitted www.gitlab.com while this compared the host byte for byte,
// and the admitted row looped unstamped).
func GitLabAPIBaseForURL(configuredAPIBase, rawURL string) (string, bool) {
	webBase, ok := GitLabWebBaseForAPI(configuredAPIBase)
	if !ok || !OnGitLabInstance(rawURL, webBase) {
		return "", false
	}
	// The gate's trim (one slash), so the scan's base is the client's base.
	return strings.TrimSuffix(strings.TrimSpace(configuredAPIBase), "/"), true
}

// OnGitLabInstance reports whether rawURL is on the GitLab instance whose
// web base is webBase (GitLabWebBaseForAPI's form): the one host rule
// (SR-17) behind the scan gate (db.OrgScanEligible), the never-scanned
// probe and the keyed client (GitLabAPIBaseForURL). The match is
// model.MatchInstanceWebBase's: host case, a www. prefix, a trailing dot
// and the scheme's default port name one host, and the base's path prefix
// must match. A URL without a path names no group or project: false.
func OnGitLabInstance(rawURL, webBase string) bool {
	ref, err := ParseOrgRef(rawURL, []string{webBase})
	return err == nil && ref.WebBase == webBase
}

// ErrGitLabHostNotConfigured is the host guard's refusal (summary/77 §1,
// item 1): a repository the URL parser calls GitLab whose host is not the
// configured GitLab instance. Its users are numbered by ANOTHER server, so
// it is never stored or collected as platform 2 (the configured server's
// numbers) and never reaches that server's API client: it is generic git
// at add time and git-only at collection, as the forge-instances design decided for a GitLab
// URL under no registered instance.
var ErrGitLabHostNotConfigured = errors.New("repository is on a GitLab host that is not the configured GitLab instance")

// onConfiguredGitLab reports whether rawURL is on one of the configured
// GitLab instances (gitlabWebBases, GitLabHints' form) by the one host rule,
// OnGitLabInstance: no second spelling of the host comparison.
func onConfiguredGitLab(rawURL string, gitlabWebBases []string) bool {
	for _, base := range gitlabWebBases {
		if OnGitLabInstance(rawURL, base) {
			return true
		}
	}
	return false
}

// RepoPlatformOnDeployment is the platform_id a repository the parser gave
// platform p is stored and collected under on this deployment, whose GitLab
// instance's web base is gitlabWebBases (GitLabHints of gitlab.base_url;
// nil when no instance is configured): a GitLab repository (p.IsGitLab())
// off the configured instance is generic git (3); everything else keeps p.
// The ONE rule of the host guard (SR-17): the store's UpsertRepo, the
// scheduler's job and the one-shot collection all decide by it.
//
// GitHub is not guarded here: the parser accepts only github.com as GitHub
// (detectPlatform), and github.base_url's other values are refused at key
// lending (IsPublicGitHubBase) until GitHub Enterprise is built, in the
// forge-instances release.
func RepoPlatformOnDeployment(p model.Platform, rawURL string, gitlabWebBases []string) model.Platform {
	if p.IsGitLab() && !onConfiguredGitLab(rawURL, gitlabWebBases) {
		return model.PlatformGenericGit
	}
	return p
}

// GitLabRepoHostCheck is RepoPlatformOnDeployment as a refusal: nil when the
// repository keeps platform p, otherwise ErrGitLabHostNotConfigured wrapped
// with the repository's host, the configured instance and the fix, and
// nothing else: what happens to the repository is each caller's to say (the
// job runs its git-only phases, `aveloxis collect` collects nothing, the
// backfills and heal-collection-gaps skip it; review round 1 of 0.29.296,
// B5). A job's last_error begins with the sentinel's text, which the docs
// quote.
func GitLabRepoHostCheck(p model.Platform, rawURL string, gitlabWebBases []string) error {
	if RepoPlatformOnDeployment(p, rawURL, gitlabWebBases) == p {
		return nil
	}
	host := RedactURLUserinfo(rawURL)
	if u, err := url.Parse(WithDefaultScheme(strings.TrimSpace(rawURL))); err == nil && u.Host != "" {
		host = strings.ToLower(u.Host)
	}
	configured := "no GitLab instance is configured (gitlab.base_url is empty)"
	if len(gitlabWebBases) > 0 {
		configured = "the configured GitLab instance is " + strings.Join(gitlabWebBases, ", ")
	}
	return fmt.Errorf("%w: its host is %s and %s. To collect it over the API, point gitlab.base_url at that server's API URL (one GitLab server per deployment; a later release adds gitlab.instances), or remove the repository and add it again once that server is configured",
		ErrGitLabHostNotConfigured, host, configured)
}
