// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package model defines the platform-agnostic data model for Aveloxis.
// All types here are shared between GitHub and GitLab collectors.
package model

import (
	"time"

	"github.com/google/uuid"
)

// DataSourceGitHubREST is the data_source of a repo_info snapshot the
// GitHub REST fallback wrote (the GraphQL repository-info query failed). One
// spelling for the writer (github.fetchRepoInfoREST) and for the migrate
// step that finds the fallback's rows by it (db.ClearStarCountWatchers).
const DataSourceGitHubREST = "GitHub REST"

// Platform identifies the source forge.
type Platform int

const (
	PlatformGitHub     Platform = 1
	PlatformGitLab     Platform = 2
	PlatformGenericGit Platform = 3 // Generic git host — git-only collection (facade, analysis, scorecard)
)

// GitLab instances other than the historical one (PlatformGitLab) each get
// their own platform_id in this range (the forge-instances release, multi-instance GitLab), so
// every identity key that includes platform_id — contributor_identities,
// messages, contributor_login_history, the db.PlatformUUID byte — is
// instance-scoped without rewriting existing rows. The range fits the
// one-byte platform namespace of db.PlatformUUID.
//
// Ported unchanged from feat/gitlab-multitenancy in chunk 2's storage step
// (summary/77 §1, item 3): the contributor rules read "the same forge" as
// the same platform_id through these. No code on this release registers or
// collects an instance in the range; the forge-instances release does.
const (
	GitLabInstanceIDMin Platform = 100
	GitLabInstanceIDMax Platform = 199
)

func (p Platform) String() string {
	switch {
	case p == PlatformGitHub:
		return "GitHub"
	case p.IsGitLab():
		return "GitLab"
	case p == PlatformGenericGit:
		return "Git"
	default:
		return "Unknown"
	}
}

// IsGitLab reports whether p is any GitLab instance: the historical
// PlatformGitLab or an id in [GitLabInstanceIDMin, GitLabInstanceIDMax].
// Code that means "GitLab" asks this, never p == PlatformGitLab; only
// routing and registry code cares which instance.
func (p Platform) IsGitLab() bool {
	return p == PlatformGitLab || (p >= GitLabInstanceIDMin && p <= GitLabInstanceIDMax)
}

// IsForge reports whether p is a forge with an API identity namespace
// (GitHub or any GitLab instance) — the platforms whose owner/repo paths are
// case-insensitive and whose repos carry platform_repo_id.
func (p Platform) IsForge() bool {
	return p == PlatformGitHub || p.IsGitLab()
}

// IsGitOnly returns true if this platform only supports git-based collection
// (no forge API for issues/PRs/events/messages).
func (p Platform) IsGitOnly() bool {
	return p == PlatformGenericGit
}

// Repo represents a single repository, independent of platform.
type Repo struct {
	ID              int64
	GroupID         int64
	Platform        Platform
	GitURL          string // canonical clone URL
	Name            string
	Owner           string // org/user or GitLab group path
	Path            string // local clone path
	Description     string
	PrimaryLanguage string
	ForkedFrom      string
	Archived        bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
	PlatformID      string // platform-specific numeric/string ID
}

// DataOrigin tracks provenance of collected data.
type DataOrigin struct {
	ToolSource         string
	ToolVersion        string
	DataSource         string
	DataCollectionDate time.Time
}

// ContributorIdentity holds platform-specific identity fields.
// A single Contributor can have multiple identities across platforms.
type ContributorIdentity struct {
	Platform  Platform
	UserID    int64
	Login     string
	Name      string
	Email     string
	AvatarURL string
	URL       string // profile URL on the platform
	NodeID    string // GraphQL node ID (GitHub) or empty
	Type      string // "User", "Bot", "Organization"
	IsAdmin   bool
	State     string // GitLab account state ("active", "blocked", "banned", "deactivated") — empty for GitHub. v0.20.3.

	// GitHub-specific URL fields for denormalized gh_* columns on contributors.
	GravatarID        string
	FollowersURL      string
	FollowingURL      string
	GistsURL          string
	StarredURL        string
	SubscriptionsURL  string
	OrganizationsURL  string
	ReposURL          string
	EventsURL         string
	ReceivedEventsURL string
}

// Contributor is a person or bot that interacts with repositories.
type Contributor struct {
	ID         uuid.UUID
	Login      string // primary login across platforms
	Email      string
	FullName   string
	Company    string
	Location   string
	Canonical  string // canonical email for dedup
	CreatedAt  time.Time
	Identities []ContributorIdentity
}
