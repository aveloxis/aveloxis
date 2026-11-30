// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ContributorResolver resolves platform user references to contributor UUIDs.
// It caches lookups to avoid repeated DB queries during a collection run.
type ContributorResolver struct {
	store *PostgresStore
	cache map[contributorKey]string // platform+userID -> cntrb_id UUID string
	// What the alias step did over this resolver's life
	// (contributor_observed.go), reported as its problems double.
	observed observedTally
}

type contributorKey struct {
	platformID int16
	userID     int64
	// login participates in the key ONLY for userID == 0 refs
	// (v0.27.106, ultrareview/Copilot PR #184): login-only refs (GitLab
	// group owners, GraphQL Bot actors whose fragments carry no
	// databaseId) all shared the key {plat, 0}, so after the first one
	// resolved, EVERY subsequent login-only ref returned the FIRST
	// ref's cntrb_id from cache — collapsing distinct identities onto
	// one contributor. For userID > 0 the login stays out of the key so
	// renames keep hitting the same cache entry.
	login string
}

// resolverCacheKey builds the cache key per the rule above.
func resolverCacheKey(platformID int16, userID int64, login string) contributorKey {
	if userID > 0 {
		return contributorKey{platformID: platformID, userID: userID}
	}
	return contributorKey{platformID: platformID, login: login}
}

// NewContributorResolver creates a resolver backed by the given store.
func NewContributorResolver(store *PostgresStore) *ContributorResolver {
	return &ContributorResolver{
		store: store,
		cache: make(map[contributorKey]string),
	}
}

// Resolve looks up or creates a contributor for the given platform user,
// returning the cntrb_id UUID as a string. Results are cached for the
// lifetime of the resolver.
func (r *ContributorResolver) Resolve(ctx context.Context, platformID int16, userID int64, login, name, email, avatarURL, profileURL, nodeID, userType string) (string, error) {
	key := resolverCacheKey(platformID, userID, login)

	// 1. Check in-memory cache.
	if id, ok := r.cache[key]; ok {
		return id, nil
	}

	// 2. Look up in contributor_identities — ONLY for real platform ids.
	// A (platform, 0) probe would match whatever identity row happens
	// to carry platform_user_id = 0 and collapse every login-only ref
	// onto it (the DB-side twin of the cache-key bug above); login-only
	// refs resolve by login in step 2.5 instead.
	var cntrbID string
	if userID > 0 {
		// v0.27.112 (wrongly-suppressed Copilot finding): the v0.27.103
		// node_id/user_type heal lived only in the ON CONFLICT clauses —
		// UNREACHABLE for the rows it targets, because an existing
		// identity returns right here and never reaches those inserts.
		// Read the fields alongside cntrb_id (free) and heal in place
		// when the row is empty and the caller has values; the cache
		// makes this a once-per-run check per identity.
		//
		// The same read also reports the contributor's stored address and
		// who holds the observed one as an alias (R5), so that
		// an address already kept costs this path nothing: the alias step
		// below is sent only for an address that is new for the
		// contributor. The contributors row is joined LEFT so that the
		// lookup answers exactly as it did.
		var haveNodeID, haveType string
		obs := observation{platform: platformID, userID: userID, login: login, address: email}
		var rep observedReport
		err := r.store.pool.QueryRow(ctx, `
			WITH obs AS (SELECT $1::smallint AS platform_id, $2::bigint AS user_id, $3::text AS address,
			                    $4::uuid AS det_id)
			SELECT ident.cntrb_id::text, COALESCE(node_id, ''), COALESCE(user_type, ''),`+observedAddressReportSQL+`
			FROM aveloxis_data.contributor_identities ident
			LEFT JOIN aveloxis_data.contributors ON contributors.cntrb_id = ident.cntrb_id
			WHERE platform_id = $1 AND platform_user_id = $2`,
			platformID, userID, obs.usableAddress(), obs.deterministicID(),
		).Scan(append([]any{&cntrbID, &haveNodeID, &haveType}, rep.addressDest()...)...)
		rep.known = err == nil

		if err == nil {
			if (haveNodeID == "" && nodeID != "") || (haveType == "" && userType != "") {
				if _, herr := r.store.pool.Exec(ctx, `
					UPDATE aveloxis_data.contributor_identities
					SET node_id = COALESCE(NULLIF(node_id, ''), $3),
					    user_type = COALESCE(NULLIF(user_type, ''), $4)
					WHERE platform_id = $1 AND platform_user_id = $2`,
					platformID, userID, nodeID, userType); herr != nil {
					// Best-effort — resolution itself succeeded — but
					// never silent (v0.25.36), and v0.27.117 (Copilot
					// round 11, suppressed): do NOT cache on a failed
					// heal. A cached identity exits at the step-1
					// cache lookup on every later observation, so the
					// "next observation retries" promise would be
					// false for the process lifetime and the fields
					// would stay dark until restart. Uncached, the
					// next observation re-runs this branch (indexed
					// point read) and retries the heal.
					// Round-8 ratchet burn-down: Resolve runs once per
					// staged row, so a shutdown here logged one WARN
					// per issue / PR / comment / event still to
					// process. Shutdown leaves the cache cold exactly
					// like any other failed heal — the next cycle
					// retries — it just does not announce itself as a
					// defect N thousand times.
					if !errors.Is(herr, context.Canceled) {
						r.store.logger.Warn("identity node_id/user_type heal failed",
							"platform_id", platformID, "platform_user_id", userID, "error", herr)
					}
					return cntrbID, nil
				}
			}
			r.keepObservedAddress(ctx, cntrbID, obs, &rep)
			r.cache[key] = cntrbID
			return cntrbID, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", err
		}
	}

	// 2.5. Not found by (platform, user_id), but the login may already
	// exist in contributors from a prior lazy resolution. Look up by
	// cntrb_login before generating a new UUID — without this step,
	// every UserRef whose login already lives in the table creates a
	// fresh row that races the existing one on idx_contributors_login.
	// The race is what produced the "duplicate key value violates
	// unique constraint idx_contributors_login" floods in production
	// logs from 2026-05-02. Skipped when login is empty (matches the
	// partial unique index's WHERE clause and avoids a meaningless
	// query).
	//
	// DELIBERATELY GLOBAL (not platform-scoped) — v0.27.119, review
	// finding DECLINED: a contributors row is a PERSON, not a
	// per-platform account. The schema carries gh_* AND gl_* columns
	// on ONE row, cntrb_login is globally unique by Augur-heritage
	// design, and a same-login cross-platform ref merging into the
	// existing person row is the intended model (the identities table
	// holds the per-platform accounts pointing at it). The UNSAFE
	// subset of this heuristic — GitLab GROUP namespaces, which are
	// orgs, not people — was removed at the source in v0.27.109;
	// same-login false merges between real users remain the documented
	// v0.26.5-class accepted risk. Making login uniqueness
	// platform-aware would be a schema redesign (splitting person
	// rows), not a lookup tweak.
	if login != "" {
		var existingID string
		err := r.store.pool.QueryRow(ctx, `
			SELECT cntrb_id::text
			FROM aveloxis_data.contributors
			WHERE cntrb_login = $1
			  AND COALESCE(cntrb_deleted, 0) = 0`, login).Scan(&existingID)
		if err == nil {
			// Reuse the existing row. If we have a real platform_user_id,
			// backfill the contributor_identities row so future lookups
			// by (platform_id, platform_user_id) hit the cache directly
			// instead of falling through to login lookup again.
			if userID > 0 {
				if _, herr := r.store.pool.Exec(ctx, `
					INSERT INTO aveloxis_data.contributor_identities
						(cntrb_id, platform_id, platform_user_id, login, name, email,
						 avatar_url, profile_url, node_id, user_type, is_admin)
					VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, FALSE)
					ON CONFLICT (platform_id, platform_user_id) DO UPDATE SET
						login = EXCLUDED.login,
						name = EXCLUDED.name,
						email = COALESCE(NULLIF(EXCLUDED.email,''), contributor_identities.email),
						-- v0.27.103: pre-fix GraphQL-rail rows carry empty
						-- node_id/user_type; refresh prefer-nonempty so they
						-- heal on re-observation (empty never clobbers).
						node_id = COALESCE(NULLIF(EXCLUDED.node_id, ''), contributor_identities.node_id),
						user_type = COALESCE(NULLIF(EXCLUDED.user_type, ''), contributor_identities.user_type)`,
					existingID, platformID, userID, login, name, email,
					avatarURL, profileURL, nodeID, userType); herr != nil {
					// v0.27.125 (Copilot round 16, suppressed): a FAILED
					// identity backfill must not cache — caching exits at
					// the step-1 cache check on every later observation,
					// so the missing identities row (and its node_id /
					// user_type heal) would never retry for the process
					// lifetime (the v0.27.117 failed-heal rule, on the
					// login-hit branch this time). Resolution itself
					// still succeeds; the next observation retries the
					// (indexed) login lookup + this backfill.
					// Round-8 ratchet burn-down: same per-row flood as
					// the heal arm above. The cache-cold contract is
					// unchanged for a shutdown — it just is not a WARN.
					if !errors.Is(herr, context.Canceled) {
						r.store.logger.Warn("contributor identity backfill failed — leaving resolver cache cold so the next observation retries",
							"cntrb_id", existingID, "login", login, "error", herr)
					}
					return existingID, nil
				}
			}
			r.cache[key] = existingID
			return existingID, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", err
		}
	}

	// 3. Not found — create contributor + identity in a transaction.
	//
	// The cntrb_id UUID is deterministic per (platform_id, userID) via
	// PlatformUUID. This is what CLAUDE.md promises and what verification
	// tooling (shadow-diff equivalence tests, periodic re-collection
	// cross-checks) assumes: two independent collections of the same
	// GitHub user produce the same UUID on both sides, so joined tables
	// referencing cntrb_id match across databases without content drift.
	//
	// For userID == 0 — email-only contributors created when a commit
	// author has no linked GitHub/GitLab user — there is no platform ID
	// to derive from. Fall back to a random UUID; this is the one case
	// where cntrb_id is inherently non-deterministic, and it's small
	// enough (usually <1% of contributors) that the drift is tolerable.
	var newID string
	if userID > 0 {
		newID = PlatformUUID(int(platformID), userID).String()
	} else {
		newID = uuid.New().String()
	}
	err := r.store.withRetry(ctx, func(ctx context.Context) error {
		tx, err := r.store.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)

		// Two upsert SQL flavors depending on whether the contributor has
		// a numeric platform user ID (deterministic cntrb_id) or not
		// (random UUID). Postgres has no multi-target ON CONFLICT, so
		// we branch.
		//
		// userID > 0: cntrb_id is PlatformUUID(platformID, userID),
		// deterministic per platform user. The natural unique key here
		// is cntrb_id — concurrent inserts of the same numeric user
		// under different login strings (historical login drift across
		// repos, GitHub renames, two workers seeing the same hot user
		// at once) all collide on cntrb_id, so ON CONFLICT (cntrb_id)
		// routes them all to DO UPDATE. The DO UPDATE clause fills an
		// EMPTY cntrb_login only (the NOTE below) — a rename does NOT
		// land here; it lands on gh_login via the full upsert paths
		// (R2, 2026-09-11 F4).
		//
		// At v0.18.28 this used ON CONFLICT (cntrb_login) — which
		// failed to match when login strings differed across observers,
		// letting INSERT proceed and trip contributors_pkey, raising
		// thousands of WARNs/day on a 40K-repo fleet.
		//
		// userID == 0: cntrb_id is a random UUID per call (email-only
		// contributor, no platform user). Two observations of the
		// same person generate different cntrb_ids but the same login,
		// so ON CONFLICT (cntrb_login) WHERE cntrb_login != '' is the
		// right target.
		// NOTE the argument order on cntrb_login below: STORED first,
		// EXCLUDED second — fill-empty-only, not prefer-incoming. It is
		// the opposite of the sibling columns on purpose. cntrb_login is
		// the login as FIRST observed (R2) and is the only one of these
		// columns under a unique index, so re-writing it both breaks the
		// audit trail and collides with whatever row already holds the
		// new login. This arm fires only when a concurrent worker raced
		// us to the same deterministic cntrb_id, where the two logins are
		// normally identical anyway; when they are not, the stored one
		// wins (2026-09-11, F4).
		//
		// cntrb_email is STORED first too, in both arms (0.29.216;
		// operator, 2026-11-21; SR-11 fill-only): the address on the row
		// is the first one observed, and a later one never replaces it.
		// Both arms preferred the incoming one before. The incoming one is
		// not kept elsewhere by this insert: a contributor this resolution
		// makes keeps no alias from it (R5): the next observation of the
		// forge user finds the identity row at step 2, which keeps a new
		// address for the row at the forge user's deterministic id, as
		// this one is. A row that step 2.5 linked by its login is not, and
		// keeps none then either.
		if userID > 0 {
			err = tx.QueryRow(ctx, `
				INSERT INTO aveloxis_data.contributors
					(cntrb_id, cntrb_login, cntrb_email, cntrb_full_name, cntrb_created_at)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (cntrb_id) DO UPDATE SET
					cntrb_login = COALESCE(NULLIF(contributors.cntrb_login,''), EXCLUDED.cntrb_login),
					cntrb_email = COALESCE(NULLIF(contributors.cntrb_email,''), EXCLUDED.cntrb_email),
					cntrb_full_name = COALESCE(NULLIF(EXCLUDED.cntrb_full_name,''), contributors.cntrb_full_name),
					data_collection_date = NOW()
				RETURNING cntrb_id::text`,
				newID, login, email, name, time.Now(),
			).Scan(&cntrbID)
		} else {
			err = tx.QueryRow(ctx, `
				INSERT INTO aveloxis_data.contributors
					(cntrb_id, cntrb_login, cntrb_email, cntrb_full_name, cntrb_created_at)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (cntrb_login) WHERE cntrb_login != ''
				DO UPDATE SET
					cntrb_email = COALESCE(NULLIF(contributors.cntrb_email,''), EXCLUDED.cntrb_email),
					cntrb_full_name = COALESCE(NULLIF(EXCLUDED.cntrb_full_name,''), contributors.cntrb_full_name),
					data_collection_date = NOW()
				RETURNING cntrb_id::text`,
				newID, login, email, name, time.Now(),
			).Scan(&cntrbID)
		}
		if err != nil {
			return err
		}

		// v0.27.108 (Copilot PR #184 round 3): identity rows are keyed by
		// (platform_id, platform_user_id) — a userID==0 ref has no such
		// identity, and inserting one funnels EVERY login-only ref into
		// the single (platform, 0) row: each new login overwrites its
		// metadata while cntrb_id stays pinned to the first contributor
		// (production carried exactly one such poisoned row — the
		// codecov Bot actor). Login-only contributors get NO identity
		// row; they resolve by login (step 2.5) every time.
		if userID > 0 {
			_, err = tx.Exec(ctx, `
			INSERT INTO aveloxis_data.contributor_identities
				(cntrb_id, platform_id, platform_user_id, login, name, email,
				 avatar_url, profile_url, node_id, user_type, is_admin)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
			ON CONFLICT (platform_id, platform_user_id) DO UPDATE SET
				login = EXCLUDED.login,
				name = EXCLUDED.name,
				email = COALESCE(NULLIF(EXCLUDED.email,''), contributor_identities.email),
				avatar_url = EXCLUDED.avatar_url,
				profile_url = EXCLUDED.profile_url,
				-- v0.27.103: heal empty node_id/user_type on re-observation.
				node_id = COALESCE(NULLIF(EXCLUDED.node_id, ''), contributor_identities.node_id),
				user_type = COALESCE(NULLIF(EXCLUDED.user_type, ''), contributor_identities.user_type)`,
				cntrbID, platformID, userID, login, name, email,
				avatarURL, profileURL, nodeID, userType, false,
			)
			if err != nil {
				return err
			}
		}

		return tx.Commit(ctx)
	})
	if err != nil {
		return "", err
	}

	r.cache[key] = cntrbID
	return cntrbID, nil
}

// keepObservedAddress is the alias step of a resolution that found the
// contributor by a forge user id it already had (step 2): an address that
// is new for the contributor is kept as its alias (R5). It never changes
// the resolution: a step that fails or cannot have its lock is counted and
// reported, and the caller caches the contributor either way, so that one
// address is tried once in a resolver's life and again on the next
// collection.
//
// The resolutions that find the contributor by its login (step 2.5) or
// make it (step 3) do not call this, and for a contributor that step 2.5
// once linked to the forge user by its login the report and the statements
// refuse: it is not the row at that forge user's deterministic id.
func (r *ContributorResolver) keepObservedAddress(ctx context.Context, cntrbID string, obs observation, rep *observedReport) {
	before := r.observed.problems()
	r.store.keepObservedAddressOnPool(ctx, cntrbID, obs, rep, &r.observed)
	r.observed.reportAtDoublings(r.store.logger, "contributor resolver", before)
}

// EnrichmentCooldown is the minimum interval between enrichment attempts for
// the same contributor. Users with genuinely empty GitHub profiles (no company,
// no location) would otherwise be re-enriched on every collection pass, wasting
// API tokens. 30 days balances freshness with token efficiency.
const EnrichmentCooldown = "30 days"

// GetThinContributorLogins returns logins of contributors that lack enrichment
// data (empty company AND location) and haven't been enriched recently.
// Contributors discovered via issue/PR/message UserRefs start with only basic
// data; this query finds those needing full profile data from GET /users/{login}.
// The cntrb_last_enriched_at filter prevents re-enriching users with genuinely
// empty GitHub profiles on every pass — they are retried after 30 days in case
// the user updates their profile.
//
// The logins are for a lookup on GITHUB (the enrichment's GitHub half), and
// a login is offered only with GitHub evidence FOR THAT LOGIN (0.29.283;
// the operator's decision of 2026-11-29, "require GitHub evidence"; SR-6):
// gh_login, or a GitHub identity row with a forge user id, carries it
// (compared without case). Nothing on a row says which forge it was first
// seen on, and a GitLab project's git contributors are stored with the git
// author's NAME as the login and no other evidence, so a row with no
// evidence is not GitHub's to look up: the same-named GitHub account is
// another person, whose profile and GitHub identity the enrichment wrote
// onto the row (0.29.278 left out only rows with GitLab evidence, which
// those have none of). A login-only contributor gets its GitHub identity
// from the commit resolver and the address search, not from here. A GitLab
// member is looked up on GitLab by its id (GetThinGitLabContributors).
//
// A row with an EMPTY cntrb_login is not offered, even a numbered GitHub user
// with its login in gh_login. The caller writes GitHub's answer back BY
// LOGIN (UpsertContributorBatch's arbiter is cntrb_login, and
// MarkContributorEnriched stamps WHERE cntrb_login = the login), and neither
// statement can reach such a row: the answer lands on whichever row holds
// the login in cntrb_login (another person), or makes a second row for the
// same person, and the row asked about is never stamped. It becomes eligible
// when the answer is written back by the row's id and user number;
// TestANumberedRowWithAnEmptyCntrbLoginIsNotOfferedForGitHubEnrichment holds
// it out until then.
func (r *ContributorResolver) GetThinContributorLogins(ctx context.Context, limit int) ([]string, error) {
	rows, err := r.store.pool.Query(ctx, `
		SELECT c.cntrb_login FROM aveloxis_data.contributors c
		WHERE `+thinContributorSQL+`
			AND c.cntrb_login != ''
			AND `+gitHubEvidenceForLoginSQL+`
		ORDER BY c.data_collection_date DESC NULLS LAST
		LIMIT $1`, limit, int16(model.PlatformGitHub))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var logins []string
	for rows.Next() {
		var login string
		if err := rows.Scan(&login); err != nil {
			return nil, err
		}
		if login != "" {
			logins = append(logins, login)
		}
	}
	return logins, rows.Err()
}

// thinContributorSQL is "a live contributor the enrichment has something
// to ask about", over c: no company and no location, and not asked within
// the cooldown. One spelling for the GitHub and the GitLab half.
const thinContributorSQL = `COALESCE(c.cntrb_deleted, 0) = 0
			AND (c.cntrb_company = '' OR c.cntrb_company IS NULL)
			AND (c.cntrb_location = '' OR c.cntrb_location IS NULL)
			AND (c.cntrb_last_enriched_at IS NULL
			     OR c.cntrb_last_enriched_at < NOW() - INTERVAL '` + EnrichmentCooldown + `')`

// gitHubEvidenceForLoginSQL is "the stored login is a GitHub login", over
// c, with the GitHub platform id as $2. An identity row with no forge user
// id is evidence of nothing (releases before 0.29.278 wrote such rows).
// It is two-valued, so that NOT of it is its opposite: a NULL gh_login is
// no evidence and not "unknown", and a row with no login has none (two
// empty logins are not a match; review round 10).
const gitHubEvidenceForLoginSQL = `(COALESCE(c.cntrb_login, '') <> '' AND (
			     LOWER(COALESCE(c.gh_login, '')) = LOWER(c.cntrb_login)
			     OR EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
			                 WHERE i.cntrb_id = c.cntrb_id AND i.platform_id = $2
			                   AND i.platform_user_id > 0
			                   AND LOWER(i.login) = LOWER(c.cntrb_login))))`

// ErrNoGitLabInstance is ClaimGitLabEnrichmentInstance's refusal of a blank
// instance.
var ErrNoGitLabInstance = errors.New("no GitLab instance to record")

// gitLabEnrichmentInstanceMarker is the program_markers row that holds the
// GitLab instance the GitLab half of the enrichment asks.
const gitLabEnrichmentInstanceMarker = "gitlab-enrichment-instance"

// ClaimGitLabEnrichmentInstance records base as the GitLab instance the
// enrichment's GitLab half asks, when none is recorded, and returns the
// one that is recorded: base itself the first time, and whatever the first
// call recorded ever after.
//
// A gl_id is a number of ONE GitLab instance, and nothing on a contributor
// row says which. The half asks the configured instance for the ids the
// rows carry, so after gitlab.base_url is pointed at another instance the
// same numbers are other people there, and their answers pass every check
// the lookup has (review round 10). The caller runs the half only while
// the configured instance is the recorded one.
func (s *PostgresStore) ClaimGitLabEnrichmentInstance(ctx context.Context, base string) (string, error) {
	if strings.TrimSpace(base) == "" {
		// The owning layer refuses it (SR-18): a blank instance recorded
		// here would refuse every real one for good.
		return "", ErrNoGitLabInstance
	}
	var recorded string
	err := s.pool.QueryRow(ctx, `
		INSERT INTO aveloxis_ops.program_markers (marker, cursor_text) VALUES ($1, $2)
		ON CONFLICT (marker) DO UPDATE SET updated_at = NOW()
		RETURNING cursor_text`, gitLabEnrichmentInstanceMarker, base).Scan(&recorded)
	return recorded, err
}

// ThinGitLabContributor is a contributor offered for the GitLab profile
// lookup: its row, and the GitLab user id the lookup is made by.
type ThinGitLabContributor struct {
	CntrbID  string
	GitLabID int64
}

// GetThinGitLabContributors returns the thin contributors to look up on
// GitLab (0.29.283; worklist item 62): those with a GitLab user id and no
// GitHub evidence for their login (the GitHub half has those). The lookup
// is by the numeric id, which is exact; a row with a GitLab username and no
// id is not offered, and neither is a git author's name.
func (s *PostgresStore) GetThinGitLabContributors(ctx context.Context, limit int) ([]ThinGitLabContributor, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT c.cntrb_id::text, c.gl_id FROM aveloxis_data.contributors c
		WHERE `+thinContributorSQL+`
			AND c.gl_id IS NOT NULL AND c.gl_id > 0
			AND NOT `+gitHubEvidenceForLoginSQL+`
		ORDER BY c.data_collection_date DESC NULLS LAST, c.cntrb_id
		LIMIT $1`, limit, int16(model.PlatformGitHub))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ThinGitLabContributor
	for rows.Next() {
		var c ThinGitLabContributor
		if err := rows.Scan(&c.CntrbID, &c.GitLabID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// RecordGitLabProfile writes what GitLab answered for a contributor's
// GitLab user id and stamps the enrichment cooldown, in one statement. The
// statement itself requires the row to carry that id (SR-18: no caller can
// write a profile onto a row that is not that GitLab user's), fills only a
// company or location that is empty, and leaves a deleted row alone. Empty
// values stamp the cooldown and fill nothing: the lookup's "no such user",
// or a profile with neither field; a stored empty value stays as it is,
// the empty string or NULL (review round 10: the first form turned the
// empty string into NULL). It
// returns the rows written (0 or 1).
func (s *PostgresStore) RecordGitLabProfile(ctx context.Context, cntrbID string, gitLabID int64, company, location string) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE aveloxis_data.contributors
		   SET cntrb_company = CASE WHEN COALESCE(cntrb_company, '') = '' AND $3 <> '' THEN $3 ELSE cntrb_company END,
		       cntrb_location = CASE WHEN COALESCE(cntrb_location, '') = '' AND $4 <> '' THEN $4 ELSE cntrb_location END,
		       cntrb_last_enriched_at = NOW()
		 WHERE cntrb_id = $1::uuid AND gl_id = $2 AND COALESCE(cntrb_deleted, 0) = 0`,
		cntrbID, gitLabID, company, location)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// MarkContributorEnriched sets cntrb_last_enriched_at to NOW() for the given
// login, recording that enrichment was attempted. This prevents wasteful
// re-enrichment of users with genuinely empty GitHub/GitLab profiles.
func (r *ContributorResolver) MarkContributorEnriched(ctx context.Context, login string) error {
	return r.store.MarkContributorEnriched(ctx, login)
}
