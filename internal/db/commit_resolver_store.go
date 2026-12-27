// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// UnresolvedCommit is a commit needing author resolution.
type UnresolvedCommit struct {
	Hash  string
	Email string // cmt_author_raw_email
}

// GetUnresolvedCommits returns distinct (hash, email) pairs for commits where
// cmt_author_platform_username is NULL in the given repo.
func (s *PostgresStore) GetUnresolvedCommits(ctx context.Context, repoID int64) ([]UnresolvedCommit, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT cmt_commit_hash, cmt_author_raw_email
		FROM aveloxis_data.commits
		WHERE repo_id = $1
		  AND (cmt_author_platform_username IS NULL OR cmt_author_platform_username = '')
		ORDER BY cmt_commit_hash`, repoID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []UnresolvedCommit
	for rows.Next() {
		var c UnresolvedCommit
		if err := rows.Scan(&c.Hash, &c.Email); err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

// SetCommitAuthorLogin sets cmt_author_platform_username on all commit rows
// matching the given repo + hash, and cmt_ght_author_id when cntrbID names
// the contributor the commit's author was resolved to.
//
// cntrbID is the row the resolver FOUND for the author (review 17, R17-3):
// the row the commit's address names, or the row the account's upsert wrote.
// Given here, the commit is attributed to that row at once. Left to the
// backfill (BackfillCommitAuthorIDs), it was attributed by its login, which
// joins a commit to a row only when exactly one live row carries the login:
// a commit whose address named a row was left unattributed when the login
// was on two. "" sets the login alone, as before. Both columns are filled
// only: a commit that has a login or an author keeps it.
func (s *PostgresStore) SetCommitAuthorLogin(ctx context.Context, repoID int64, hash, login, cntrbID string) error {
	var author any
	if cntrbID != "" {
		author = cntrbID
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE aveloxis_data.commits
		SET cmt_author_platform_username = COALESCE(NULLIF(cmt_author_platform_username, ''), $3),
		    cmt_ght_author_id = COALESCE(cmt_ght_author_id, $4::uuid)
		WHERE repo_id = $1
		  AND cmt_commit_hash = $2
		  AND (cmt_author_platform_username IS NULL OR cmt_author_platform_username = ''
		       OR ($4::uuid IS NOT NULL AND cmt_ght_author_id IS NULL))`,
		repoID, hash, login, author)
	return err
}

// EmailContributor is the contributor a commit address names: its row,
// its GitHub login and its GitHub user number (0 when the row has none).
type EmailContributor struct {
	CntrbID  string
	Login    string
	GHUserID int64
}

// FindLoginByEmail looks up a GitHub login from a commit email: the login
// of the row FindContributorByEmail finds, "" when it finds none.
func (s *PostgresStore) FindLoginByEmail(ctx context.Context, email string) (string, error) {
	found, err := s.FindContributorByEmail(ctx, email)
	return found.Login, err
}

// FindContributorByEmail finds the live contributor, with a GitHub login,
// that a commit address names: by its cntrb_email or cntrb_canonical, else
// by an alias row. Only "no row" is "not in the DB": any other error is
// returned (SR-5; worklist item 17, review round 1: both lookups collapsed
// every error into "", nil, so the callers' error arms could never fire and
// a DB blip still sent an email the store knew to the API).
//
// It returns the ROW, not only its login (review 17, R17-3): the caller
// attributes the commit to that row, and a login is not an identity (two
// live rows may carry one gh_login). And it answers deterministically:
// before, each lookup took whichever matching row it met first (LIMIT 1,
// no order). When two live rows hold the address as their own, the alias
// row of the address decides when it names one of them (an alias names
// exactly one row, R5); otherwise the answer is none, and the API
// strategies are asked instead.
func (s *PostgresStore) FindContributorByEmail(ctx context.Context, email string) (EmailContributor, error) {
	// Live rows that hold the address as their own, with a GitHub login:
	// two are enough to tell one from several, in the order of their ids.
	// Served by idx_contributors_email_lookup and
	// idx_contributors_canonical_lookup, as the lookup it replaces was.
	rows, err := s.pool.Query(ctx, `
		SELECT cntrb_id::text, gh_login, GREATEST(COALESCE(gh_user_id, 0), 0)
		FROM aveloxis_data.contributors
		WHERE (cntrb_email = $1 OR cntrb_canonical = $1)
		  AND (gh_login IS NOT NULL AND gh_login != '')
		  AND COALESCE(cntrb_deleted, 0) = 0
		ORDER BY cntrb_id
		LIMIT 2`, email)
	if err != nil {
		return EmailContributor{}, fmt.Errorf("find login by email: %w", err)
	}
	var held []EmailContributor
	for rows.Next() {
		var c EmailContributor
		if err := rows.Scan(&c.CntrbID, &c.Login, &c.GHUserID); err != nil {
			rows.Close()
			return EmailContributor{}, fmt.Errorf("find login by email: %w", err)
		}
		held = append(held, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return EmailContributor{}, fmt.Errorf("find login by email: %w", err)
	}
	if len(held) == 1 {
		return held[0], nil
	}

	// Check aliases. Per R5, an alias_email maps to one cntrb_id;
	// after a v0.20.2 rename merge, that cntrb_id is the winner.
	// Filter on c.cntrb_deleted = 0 defensively in case an alias row
	// somehow points at a since-soft-deleted row.
	var c EmailContributor
	err = s.pool.QueryRow(ctx, `
		SELECT c.cntrb_id::text, c.gh_login, GREATEST(COALESCE(c.gh_user_id, 0), 0)
		FROM aveloxis_data.contributors_aliases a
		JOIN aveloxis_data.contributors c ON c.cntrb_id = a.cntrb_id
		WHERE a.alias_email = $1
		  AND (c.gh_login IS NOT NULL AND c.gh_login != '')
		  AND COALESCE(c.cntrb_deleted, 0) = 0`, email).Scan(&c.CntrbID, &c.Login, &c.GHUserID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return EmailContributor{}, fmt.Errorf("find login by alias email: %w", err)
	}
	if err == nil && len(held) == 0 {
		return c, nil
	}
	// Two rows hold the address as their own: the alias decides only when it
	// names one of THEM (review 18, I1). An alias of a third row may come
	// from a merge made before the login rules, and does not say which of
	// the two holders the address is; then none.
	if err == nil {
		for _, h := range held {
			if h.CntrbID == c.CntrbID {
				return c, nil
			}
		}
	}
	// Several rows hold the address and no alias says which: none.
	return EmailContributor{}, nil
}

// upsertFullAdoptSQL writes the commit resolver's observation to the row
// $1 that holds its login, when the observation in obs may be written to
// it, and to no row otherwise. "May" is the whole order of forge_user.go
// (takesObservationSQL), not the two login rules alone: the account's
// identity row on another live row, or a row at its derived id, makes the
// row that holds the login another account's. The statement is sent with
// the row locked (UpsertContributorFull), so it sees whatever another
// session gave the account while this one waited for the lock (review 17:
// with the two rules alone the account ended on two live rows).
const upsertFullAdoptSQL = `
		WITH obs AS (SELECT $5::smallint AS platform_id, $6::bigint AS user_id, $7::text AS address,
		                    $8::text AS login, $9::smallint AS github, $10::smallint AS gitlab,
		                    $11::uuid AS det_id)
		UPDATE aveloxis_data.contributors
		SET gh_user_id = COALESCE(gh_user_id, $2),
		    gh_login = $3,
		    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical,''), $4),
		    data_collection_date = NOW()
		WHERE cntrb_id = $1::uuid
		  AND ` + takesObservationSQL + `
		RETURNING cntrb_id::text`

// fullIdentityInsertSQL is the commit resolver's identity row for the
// account of $3 on row $1, the one statement of the three places it writes
// one (the row it makes, the row it adopts, a row it updates that has none).
// An identity row already there is never moved (the conflict arm keeps its
// contributor) and the statement answers with the contributor it belongs to,
// which the caller compares with the row it wrote.
const fullIdentityInsertSQL = `
		INSERT INTO aveloxis_data.contributor_identities
			(cntrb_id, platform_id, platform_user_id, login)
		VALUES ($1::uuid, $2, $3, $4)
		ON CONFLICT (platform_id, platform_user_id) DO UPDATE SET
			login = EXCLUDED.login
		RETURNING cntrb_id::text`

// upsertFullHomeSQL reads, in one statement, the two rows the commit
// resolver's account can live on: the row at $1, the id the caller derived
// for it, and the contributor of the account's identity row with whether it
// is live. One row always comes back, with NULLs for what is not there.
// UpsertContributorFull picks the home from them in the order of the batch
// upsert and the resolver (forge_user.go), so that the three writers agree
// on where an account lives: the identity's contributor when it is live,
// else the row at the derived id. Before, this path looked at the derived
// id alone, and for an account whose identity row was on another row it
// made a second row.
//
// Probes by unique keys and none of the rules ("The lean guards",
// forge_user.go): it is sent for every commit author the resolver links.
// The identity's contributor is read only when it is another row than the
// one at $1 (in the common case it is that row, which is read already), and
// the last column says that it was read and is live.
const upsertFullHomeSQL = `
		SELECT at_id.cntrb_id::text, at_id.cntrb_login,
		       oi.cntrb_id::text, owner.cntrb_login,
		       owner.cntrb_id IS NOT NULL AND COALESCE(owner.cntrb_deleted, 0) = 0
		FROM (SELECT $1::uuid AS det_id, $2::smallint AS platform_id, $3::bigint AS user_id) q
		LEFT JOIN aveloxis_data.contributors at_id ON at_id.cntrb_id = q.det_id
		LEFT JOIN aveloxis_data.contributor_identities oi
		       ON oi.platform_id = q.platform_id AND oi.platform_user_id = q.user_id AND oi.platform_user_id > 0
		LEFT JOIN aveloxis_data.contributors owner ON owner.cntrb_id = oi.cntrb_id AND oi.cntrb_id <> q.det_id`

// upsertFullOwnRowSQL is the commit resolver's write to a row that is the
// account's by its ID (the row at the derived id of the number in hand),
// and its write for a call with no number (a login alone relabels, as
// before). For such a row the rule of the mirror
// (mirrorIsOfObservedForgeUserSQL) comes down to the mirror number itself:
// empty, or this number. So the statement carries that one comparison (the
// lean guard, forge_user.go) and none of the rules: a mirror that holds
// another number keeps its login. The number is $2.
const upsertFullOwnRowSQL = `
		UPDATE aveloxis_data.contributors
		SET gh_login = CASE WHEN $2::bigint IS NULL OR ` + gitHubMirrorEmptyOrOfArg2SQL + ` THEN $3 ELSE gh_login END,
		    gh_user_id = COALESCE(gh_user_id, $2),
		    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical,''), $4),
		    data_collection_date = NOW()
		WHERE cntrb_id = $1::uuid`

// ErrAccountOnADeletedRow says the account's identity row is on a
// soft-deleted row and no row is at its derived id (review 18, M2). Nothing
// was written, and no row is the account's to attribute anything to: a
// soft-deleted row is a merge's loser and is never an attribution target.
// The returned id is the soft-deleted row, for the caller's log only.
var ErrAccountOnADeletedRow = errors.New("the account's identity row is on a soft-deleted row")

// ErrAccountOnTwoLiveRows says the commit resolver wrote the account's row and
// then found the account's identity row on ANOTHER live row (another
// session wrote it there meanwhile; review 18, L4). The account is on two
// live rows. It is reported, and nothing more is written for it in that
// call: no profile copy, no alias, no attribution.
var ErrAccountOnTwoLiveRows = errors.New("the account's identity row is on another live row")

// ErrContributorIDNotTheAccounts says UpsertContributorFull was given a
// GitHub account's number and a contributor id that is not the one derived
// from it (0.29.309, review round 1, IS-3). Nothing was written.
var ErrContributorIDNotTheAccounts = errors.New("the contributor id is not the one derived from the GitHub account's number")

// UpsertContributorFull creates or updates a contributor with the deterministic
// GithubUUID and sets gh_login. Returns true if a new row was created.
//
// With a number (ghUserID > 0), cntrbID must be the account's derived id
// (gitHubUser(ghUserID).contributorID(), the one derivation; compared as
// ids, so its spelling does not matter); any other id is refused with
// ErrContributorIDNotTheAccounts before anything is read or written (SR-18:
// a caller that names another row cannot put the account on it, nor make a
// row at an id that is not the account's). Both callers derive it already.
// With no number, cntrbID is the row the caller found by login, as before.
func (s *PostgresStore) UpsertContributorFull(ctx context.Context, cntrbID, login string, ghUserID int64, commitEmail string) (bool, string, error) {
	if ghUserID > 0 {
		own, err := gitHubUser(ghUserID).contributorID()
		if err != nil {
			return false, "", err
		}
		given, perr := uuid.Parse(cntrbID)
		if perr != nil || given.String() != own {
			return false, "", fmt.Errorf("%w: id %q, GitHub account %d's is %s", ErrContributorIDNotTheAccounts, cntrbID, ghUserID, own)
		}
		cntrbID = own
	}
	var created bool
	actualID := cntrbID
	// The forge's numeric ID as every arm below sends it: NULL when the
	// caller has none. gh_user_id is fill-only and NULL is its one empty
	// value (SR-11), so a 0 sent to COALESCE(gh_user_id, $n) was stored,
	// and nothing could fill the column after it (review round 9: the
	// mailing-list link by login alone sends 0). Enforced here, where the
	// statements are, so that no caller can write it (SR-18).
	var ghID any
	if ghUserID > 0 {
		ghID = ghUserID
	}
	once := func(ctx context.Context) error {
		// Check by cntrb_id first. The probe fetches cntrb_login rather
		// than a bare 1 so the row-exists branch below can REPORT a
		// rename without a second read — same one-row index lookup,
		// zero extra cost.
		var storedLogin string
		// The observation: the GitHub account in hand and, for rule 2, the
		// commit address (an address that is no mailbox counts as none).
		obs := observation{platform: int16(model.PlatformGitHub), userID: ghUserID, login: login, address: commitEmail}
		homeID, writable := cntrbID, true
		var atID, atIDLogin, ownerID, ownerLogin *string
		var ownerLive *bool
		var userID any
		if obs.identified() {
			userID = obs.userID
		}
		err := s.pool.QueryRow(ctx, upsertFullHomeSQL, cntrbID, obs.platform, userID).Scan(&atID, &atIDLogin, &ownerID, &ownerLogin, &ownerLive)
		if err != nil {
			// A lookup ERROR is not "no such row" (SR-5): before the login rules
			// any error here went on to the login probe and the insert.
			return fmt.Errorf("probe contributor by id: %w", err)
		}
		// The home, in the order of forge_user.go: the identity's live
		// contributor; else the row at the derived id; else the identity's
		// soft-deleted contributor, which is not written. (An identity row
		// on the row at the derived id itself is that row either way: the
		// probe reads no second row for it and the first arm is not taken.)
		switch {
		case ownerID != nil && ownerLive != nil && *ownerLive:
			homeID = *ownerID
			if ownerLogin != nil {
				storedLogin = *ownerLogin
			}
		case atID != nil:
			homeID = *atID
			if atIDLogin != nil {
				storedLogin = *atIDLogin
			}
		case ownerID != nil:
			homeID, writable = *ownerID, false
		default:
			err = pgx.ErrNoRows // neither is there
		}

		if err == nil && !writable {
			// The account's identity row is on a soft-deleted row and no
			// row is at its derived id. No row is made and none is written;
			// the caller gets the row the account resolves to.
			s.logger.Debug("commit resolver: the account's identity row is on a soft-deleted row; nothing written",
				"cntrb_id", homeID, "login", login, "gh_user_id", ghUserID)
			actualID = homeID
			created = false
			return fmt.Errorf("%w (%s)", ErrAccountOnADeletedRow, homeID)
		}

		if err != nil {
			// Not found by ID. A row may hold the login under another id.
			//
			// A LOGIN IS NOT AN IDENTITY (forge_user.go). Before the login rules
			// the row that held the login was updated whoever it was: its
			// gh_login overwritten, an empty gh_user_id filled with this
			// number, and the commit address then made its alias. It is
			// updated now only when the observation may be its
			// (adoptableByLoginSQL: with no number in hand, as before; with
			// one, only a live row that carries no OTHER GitHub number, in
			// its mirror, in an identity row or as its own id). The UPDATE
			// itself carries the condition and is the one place that
			// decides: a row it does not write is another account's.
			//
			// The probe names the condition of the partial index on
			// cntrb_login, so that the server can keep one plan for it
			// (it planned the lookup at every call before). An empty login
			// holds nothing: it found whichever row had none.
			var existingID string
			loginErr := s.pool.QueryRow(ctx,
				`SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login = $1 AND cntrb_login <> ''`,
				login).Scan(&existingID)
			if loginErr != nil && !errors.Is(loginErr, pgx.ErrNoRows) {
				return fmt.Errorf("probe contributor by login: %w", loginErr)
			}
			loginTaken := loginErr == nil
			if loginTaken {
				// One transaction: the row is LOCKED first and the
				// conditional UPDATE (upsertFullAdoptSQL) is a later
				// statement, so its snapshot is taken with the lock held and
				// sees whatever another session attached to the row before
				// releasing it. The UPDATE alone would decide from a
				// snapshot older than its wait for the row (a review of
				// 2026-11-30 raced it against the resolver: both accounts on
				// the row in 24 runs of 30).
				adopt := func() (bool, error) {
					tx, err := s.pool.Begin(ctx)
					if err != nil {
						return false, err
					}
					defer func() { _ = tx.Rollback(ctx) }()
					if _, err := tx.Exec(ctx, lockContributorRowSQL, existingID); err != nil {
						return false, err
					}
					var adoptedID string
					err = tx.QueryRow(ctx, upsertFullAdoptSQL,
						append([]any{existingID, ghID, login, commitEmail}, obs.obsArgs()...)...).Scan(&adoptedID)
					if errors.Is(err, pgx.ErrNoRows) {
						return false, nil // another account's row: nothing written
					}
					if err != nil {
						return false, err
					}
					// The adoption writes the account's identity row on the
					// row, in this transaction (review 17, R17-1): the batch
					// and the resolver find an account by its identity row, and
					// without one they made a second row for an account this
					// path had put here. When the identity row turns out to be
					// on another row (a soft-deleted one, or one another session
					// wrote since the UPDATE's snapshot), the account has a row:
					// nothing is adopted and the transaction is rolled back.
					if obs.identified() {
						owner := adoptedID
						if err := tx.QueryRow(ctx, fullIdentityInsertSQL, adoptedID, obs.platform, obs.userID, login).Scan(&owner); err != nil {
							return false, err
						}
						if owner != adoptedID {
							return false, nil
						}
					}
					if err := tx.Commit(ctx); err != nil {
						return false, err
					}
					return true, nil
				}
				adopted, updErr := adopt()
				if updErr != nil {
					return updErr
				}
				if adopted {
					actualID = existingID
					created = false
					return nil
				}
				// The row is another account's (or soft-deleted): it was
				// not written. Go on to this account's own row.
			}

			// This account's own row at the id the caller derived. Its
			// cntrb_login is the login, or EMPTY when another row holds the
			// login (the unique index is on the non-empty ones); gh_login
			// carries the login either way.
			//
			// NOTE the argument order on cntrb_login in the conflict
			// clause: STORED first, EXCLUDED second: fill-empty-only,
			// the opposite of its siblings on purpose. cntrb_login is
			// the login as FIRST observed (R2) and the only one of
			// these columns under a unique index, so re-writing it both
			// breaks the audit trail and collides with whatever row
			// holds the new login. This arm fires only on a race to the
			// same deterministic cntrb_id, where the logins are normally
			// identical; when they differ, the stored one wins
			// (2026-09-11, F4).
			//
			// gh_user_id is the same way since 0.29.215: STORED first. It
			// is the forge's numeric ID, the identity cntrb_id is computed
			// from; every other writer filled it only when empty, this arm
			// alone let an incoming value replace an established one, and
			// the column had no write policy to say so (review round 8).
			// On the race this arm exists for the two values are equal.
			//
			// The row is made WITH the account's identity row, in one
			// transaction. Made without one (as it was), the row was the
			// account's by its id and by nothing else: the resolver and the
			// batch found it at the derived id, but the readers that go by
			// identity rows did not, and in a login collision two live rows
			// then carried one gh_login with nothing but the mirror number
			// to tell them apart. The identity INSERT answers with the
			// contributor the identity row belongs to: this row for a row it
			// makes, and whoever had it when another session attached the
			// account first. In that case the row just made would be a
			// second live row of one account: the transaction is rolled
			// back (errIdentityOwnerAppeared) and the upsert runs again, its
			// probe then finding the account's row. A call with no number
			// names no forge user and writes no identity row.
			insert := func(rowLogin string) error {
				tx, err := s.pool.Begin(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = tx.Rollback(ctx) }()
				var madeNow bool
				if err := tx.QueryRow(ctx, `
				INSERT INTO aveloxis_data.contributors
					(cntrb_id, cntrb_login, gh_login, gh_user_id, cntrb_canonical,
					 tool_source, data_source, data_collection_date)
				VALUES ($1::uuid, $5, $2, $3, $4,
					'aveloxis-commit-resolver', 'GitHub API', NOW())
				ON CONFLICT (cntrb_id) DO UPDATE SET
					gh_login = COALESCE(NULLIF(EXCLUDED.gh_login,''), contributors.gh_login),
					cntrb_login = COALESCE(NULLIF(contributors.cntrb_login,''), EXCLUDED.cntrb_login),
					gh_user_id = COALESCE(contributors.gh_user_id, EXCLUDED.gh_user_id)
				RETURNING (xmax = 0)`,
					cntrbID, login, ghID, commitEmail, rowLogin).Scan(&madeNow); err != nil {
					return err
				}
				if obs.identified() {
					owner := cntrbID
					if err := tx.QueryRow(ctx, fullIdentityInsertSQL, cntrbID, obs.platform, obs.userID, login).Scan(&owner); err != nil {
						return err
					}
					if owner != cntrbID && madeNow {
						return errIdentityOwnerAppeared
					}
				}
				return tx.Commit(ctx)
			}
			rowLogin := login
			if loginTaken {
				rowLogin = ""
			}
			insertErr := insert(rowLogin)
			if rowLogin != "" && isLoginTakenError(insertErr) {
				// Another session made a row with this login between the
				// probe and the insert. Before the login rules this arm ADOPTED
				// that row by its login, whoever it was. It does not: the
				// account's own row is made with no cntrb_login. Observable,
				// since the F4 of the 2026-09-11 log analysis.
				s.logger.Debug("commit resolver: the login was taken during the insert; the account's own row is made without a cntrb_login",
					"login", login, "cntrb_id", cntrbID, "insert_error", insertErr)
				insertErr = insert("")
			}
			if insertErr != nil {
				return insertErr
			}
			actualID = cntrbID
			created = true
			return nil
		}

		// Row exists by ID — the deterministic UUID makes this the same
		// person by construction. Update gh_login (the current
		// display-name mirror) and backfill gh_user_id / canonical.
		//
		// cntrb_login is deliberately NOT written. R2
		// (docs/architecture/contributor-resolution.md): cntrb_login is
		// the durable audit trail of the login as FIRST observed, and
		// the other three rename paths already obey it — the v0.22.13
		// batch recovery has a hard NEGATIVE pin against the write,
		// v0.22.12's RenameContributorGhLogin documents leaving it
		// alone, and the login-exists-under-a-different-id branch above
		// touches only gh_login. This branch was the sole dissenter.
		//
		// It was also the sole source of ALL 555 idx_contributors_login
		// unique violations in the 2026-09-06..09-11 production log
		// (measured: 555 of 555; the ON CONFLICT arm above contributed
		// zero). Writing cntrb_login collides whenever another row
		// already holds the new login — routine after a rename, because
		// a lazy-resolver row stamps the post-rename login under its
		// own random UUID. Worse than the noise: the 23505 fallback
		// that recovered those collisions omitted gh_login TOO, so for
		// every one of those 555 events the rename was lost entirely
		// and the display-name mirror stayed stale. Not writing
		// cntrb_login means gh_login now lands on the first attempt.
		//
		// With cntrb_login out of the SET list this statement can no
		// longer raise 23505 at all: contributors carries exactly two
		// unique indexes — contributors_pkey (cntrb_id, not written
		// here) and idx_contributors_login (cntrb_login) — and
		// gh_login / gh_user_id / cntrb_canonical are indexed
		// non-uniquely. So the v0.19.2 recovery branch that used to sit
		// here is GONE rather than kept for a case it can no longer
		// reach; a 23505 from this statement would be a genuine new
		// defect and must surface instead of being silently absorbed.
		//
		// The row is the one the account LIVES on (homeID): the live
		// contributor of its identity row, else the row at the derived id.
		// The login and the number go into the mirror only when the mirror
		// is that account's to write (mirrorIsOfObservedForgeUserSQL,
		// forge_user.go): a row that carries a second account's identity
		// row keeps the login and the number of the account it belongs to.
		// A call with no number (a login alone, the mailing-list link)
		// relabels as before.
		//
		// For the row at the account's own derived id, and for a call with
		// no number, that rule is one comparison on the row
		// (upsertFullOwnRowSQL), and that is what is sent: the common
		// case. The rules are asked for a home that is NOT at the derived
		// id (the identity row is on a row with another id, which may
		// carry another account beside this one).
		if ownID := obs.deterministicID(); !obs.identified() || ownID == homeID {
			_, err = s.pool.Exec(ctx, upsertFullOwnRowSQL, homeID, ghID, login, commitEmail)
		} else {
			_, err = s.pool.Exec(ctx, `
			WITH obs AS (SELECT $5::smallint AS platform_id, $6::bigint AS user_id, $7::text AS address,
			                    $8::text AS login, $9::smallint AS github, $10::smallint AS gitlab,
			                    $11::uuid AS det_id)
			UPDATE aveloxis_data.contributors
			SET gh_login = CASE WHEN (SELECT obs.user_id IS NULL FROM obs) OR `+mirrorIsOfObservedForgeUserSQL+` THEN $2 ELSE gh_login END,
			    gh_user_id = COALESCE(gh_user_id, CASE WHEN `+mirrorIsOfObservedForgeUserSQL+` THEN $3::bigint END),
			    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical,''), $4),
			    data_collection_date = NOW()
			WHERE cntrb_id = $1::uuid`,
				append([]any{homeID, login, ghID, commitEmail}, obs.obsArgs()...)...)
		}
		// R4 (every numbered observation has an identity row; review 17,
		// R17-4): the row the account lives on gets its identity row when the
		// probe found none anywhere: a row at the account's derived id that
		// an earlier writer made without one (this path, before it wrote
		// one, among them). Only then: an identity row the probe found is
		// where it is, on this row or on another (a soft-deleted merge
		// loser's, for one), and is never moved. Sent only in that case, so
		// a known account costs no statement more.
		if err == nil && obs.identified() && ownerID == nil {
			var owner string
			err = s.pool.QueryRow(ctx, fullIdentityInsertSQL, homeID, obs.platform, obs.userID, login).Scan(&owner)
			if err == nil && owner != homeID {
				// Another session wrote the account's identity row on another
				// row since the probe. The row this call updated is the row at
				// the derived id and stays; the identity row stays where it is.
				// On a LIVE row that is the account on two live rows (review
				// 18, L4): reported at WARN with both ids, and nothing more is
				// written for the account in this call.
				var ownerLive bool
				if lerr := s.pool.QueryRow(ctx, `SELECT COALESCE(cntrb_deleted, 0) = 0 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, owner).Scan(&ownerLive); lerr != nil {
					return fmt.Errorf("read the identity owner: %w", lerr)
				}
				if ownerLive {
					s.logger.Warn("commit resolver: the account is on two live rows (its identity row was written on another row meanwhile); nothing more written for it",
						"cntrb_id", homeID, "identity_cntrb_id", owner, "gh_user_id", ghUserID)
					actualID = homeID
					created = false
					return fmt.Errorf("%w (%s and %s)", ErrAccountOnTwoLiveRows, homeID, owner)
				}
				s.logger.Debug("commit resolver: the account's identity row was written on a soft-deleted row meanwhile; left there",
					"cntrb_id", homeID, "identity_cntrb_id", owner, "gh_user_id", ghUserID)
			}
		}
		if err == nil && storedLogin != "" && storedLogin != login {
			// The rename stays visible to operators — as one ordinary
			// observation, not as a recovered Postgres ERROR logged at
			// Debug. Mirrors the batch path's "contributor rename
			// recovered in batch upsert" INFO.
			s.logger.Info("contributor rename observed by commit resolver",
				"cntrb_id", homeID,
				"cntrb_login", storedLogin,
				"new_gh_login", login,
				"note", "cntrb_login preserved as the first-observed login (R2); gh_login carries the current name")
		}
		actualID = homeID
		created = false
		return err
	}
	err := s.withRetry(ctx, once)
	if errors.Is(err, errIdentityOwnerAppeared) {
		// The account's identity row is on another row than the one this
		// call had just made for it (the insert arm above; that row is
		// rolled back). Once more, from the probe: it finds the account's
		// row now, and the write goes there. A second such answer would
		// need the identity row to leave that row and come back meanwhile;
		// it is returned to the caller as the failure it is.
		err = s.withRetry(ctx, once)
	}
	// Backfill gh_* columns from contributor_identities if not already set.
	if err == nil && actualID != "" {
		s.backfillGHColumns(ctx, actualID)
	}
	return created, actualID, err
}

// backfillGHColumns copies GitHub identity data to the denormalized gh_* columns
// on the contributors row if they're empty.
//
// From the identity row of the account the mirror describes, and from no
// other (review 18, H2): its number is the mirror's gh_user_id. A row may
// carry several identity rows (an account the address search attached, kept
// by decision), and the join took whichever the server met first, so the
// row's mirror got another account's avatar, node id, type and profile url,
// which one depending on the physical order of the rows. A row whose mirror
// holds no number gets nothing from here (the batch upsert fills it under
// the mirror rule). Platform 1, a literal: the gh_* mirror is github.com's
// account and no other server's (the forge-instances release's mirror rule, summary/77).
//
// A soft-deleted row is never written (0.29.331), in the statement's own
// WHERE so that a merge that soft-deleted the row while this statement
// waited for its lock is seen: a merge's loser is no attribution target,
// and the alias and canonical writes refuse it as well.
func (s *PostgresStore) backfillGHColumns(ctx context.Context, cntrbID string) {
	// v0.25.36: error captured + logged. This ran as a bare Exec for
	// years — a failed backfill UPDATE (constraint, connection blip)
	// vanished silently, violating the "everything that errors should
	// be logged" rule.
	_, err := s.pool.Exec(ctx, `
		UPDATE aveloxis_data.contributors c SET
			gh_node_id = COALESCE(NULLIF(c.gh_node_id,''), ci.node_id),
			gh_avatar_url = COALESCE(NULLIF(c.gh_avatar_url,''), ci.avatar_url),
			gh_url = COALESCE(NULLIF(c.gh_url,''), ci.profile_url),
			gh_html_url = COALESCE(NULLIF(c.gh_html_url,''), ci.profile_url),
			gh_type = COALESCE(NULLIF(c.gh_type,''), ci.user_type)
		FROM aveloxis_data.contributor_identities ci
		WHERE ci.cntrb_id = c.cntrb_id
		  AND c.cntrb_id = $1::uuid
		  AND ci.platform_id = 1
		  AND ci.platform_user_id = c.gh_user_id
		  AND COALESCE(c.cntrb_deleted, 0) = 0
		  AND (c.gh_node_id IS NULL OR c.gh_node_id = ''
		    OR c.gh_avatar_url IS NULL OR c.gh_avatar_url = '')`,
		cntrbID)
	if err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if !errors.Is(err, context.Canceled) {
			s.logger.Warn("backfillGHColumns failed", "cntrb_id", cntrbID, "error", err)
		}
	}
}

// FillGitHubMirrorProfile copies the profile of the GitHub account a live
// contributor's mirror describes (its gh_user_id) from that account's
// identity row into the row's empty gh_node_id, gh_avatar_url, gh_url,
// gh_html_url and gh_type: backfillGHColumns, the one writer of that copy,
// for the commit resolver's database hit (0.29.331). UpsertContributorFull
// runs the same copy after every row it writes; a commit whose address names
// a row the store already holds wrote nothing before, so a row another
// writer gave a login and a number (the staged processor's resolver writes
// those, not the profile) kept an empty avatar and empty profile urls.
//
// It fills nothing for a row whose mirror holds no number, from an identity
// row of another number, or on a soft-deleted row; it never writes gh_login
// or gh_user_id; a stored value is kept. A failure is logged at WARN (a
// cancelled context silently) and not returned: a missing mirror profile
// does not fail the commit's resolution. The commit is still stamped
// resolved, so a later run copies it only when it meets another unresolved
// commit of the row.
func (s *PostgresStore) FillGitHubMirrorProfile(ctx context.Context, cntrbID string) {
	s.backfillGHColumns(ctx, cntrbID)
}

// InsertUnresolvedEmail records a commit email that could not be resolved to
// any platform user. Stored for future resolution attempts or manual review.
// Uses a single INSERT with a duplicate check in the WHERE clause to avoid
// the race condition inherent in check-then-insert.
func (s *PostgresStore) InsertUnresolvedEmail(ctx context.Context, email string) {
	// v0.25.36: error captured + logged (was a bare Exec).
	_, err := s.pool.Exec(ctx, `
		INSERT INTO aveloxis_data.unresolved_commit_emails
			(email, tool_source, tool_version, data_source, data_collection_date)
		SELECT $1, 'aveloxis-commit-resolver', $2, 'git', NOW()
		WHERE NOT EXISTS (
			SELECT 1 FROM aveloxis_data.unresolved_commit_emails WHERE email = $1
		)`,
		email, ToolVersion)
	if err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if !errors.Is(err, context.Canceled) {
			s.logger.Warn("InsertUnresolvedEmail failed", "email", email, "error", err)
		}
	}
}

// contributorAliasInsertSQL + contributorAliasRepairSQL are the ONE
// alias-upsert spelling (SR-17), shared by EnsureContributorAlias (pool)
// and ensureAliasTx (the CreateEmailOnlyContributor transaction twin).
//
// Copilot round 29 on PR #193: a bare ON CONFLICT DO NOTHING left a STALE
// alias in place when its owner was a soft-deleted merge loser (the
// v0.22.3 merge path used to never repoint the loser's own alias rows) —
// the resolver's alias arm filters to active owners, so the alias resolved
// nothing while its existence blocked the new contributor from ever
// owning it.
//
// Code-review round (2026-09-06) — why this is TWO statements and not one
// ON CONFLICT DO UPDATE ... WHERE:
//  1. SNAPSHOT RACE (empirically reproduced): a DO UPDATE's correlated
//     WHERE subquery evaluates under the STATEMENT snapshot, while the
//     conflict arbitration re-reads the newest alias row. A rival that
//     blocked on a concurrent creator's commit resumed, could not SEE the
//     just-committed owner row, read "missing = dead", and STOLE the
//     alias from an active owner. The repair below is a SEPARATE
//     statement: it begins after any blocking commit, so its fresh
//     READ COMMITTED snapshot sees the committed owner and the dead-owner
//     guard evaluates correctly.
//  2. HOT PATH: EnsureContributorAlias fires once per resolved commit
//     email across up to 120 workers. DO UPDATE locks the conflicting
//     row BEFORE evaluating its WHERE — a per-call tuple lock plus a
//     contributors subselect that DO NOTHING never paid. The fast path
//     is conflict-free again; the repair runs only when the insert
//     conflicted, and its UPDATE locks nothing when the guard is false.
//  3. NULL SEMANTICS: cntrb_deleted IS NULL means ACTIVE everywhere in
//     this repo (the pre-v0.20.2 cohort; 46 sites spell
//     COALESCE(cntrb_deleted, 0) = 0). The first spelling treated a
//     NULL-deleted owner as DEAD and stole active legacy owners' aliases.
//  4. canonical_email can never be DOWNGRADED to the empty string —
//     the repair's NULLIF keeps the $2 fallback when the contributor's
//     canonical is empty (a TEXT-defaulted-empty production cohort).
const contributorAliasInsertSQL = `
		INSERT INTO aveloxis_data.contributors_aliases
			(cntrb_id, canonical_email, alias_email, cntrb_active,
			 tool_source, data_source, data_collection_date)
		VALUES (
			$1::uuid,
			COALESCE(
				NULLIF((SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid), ''),
				$2
			),
			$2, 1,
			$3, $4, NOW())
		ON CONFLICT (alias_email) DO NOTHING`

// contributorAliasRepairSQL reassigns the alias ONLY when its current
// owner is soft-deleted (an ACTIVE owner is never stolen). Run as its
// own statement AFTER a conflicted insert — see the rationale above.
const contributorAliasRepairSQL = `
		UPDATE aveloxis_data.contributors_aliases a
		SET cntrb_id = $1::uuid,
		    canonical_email = COALESCE(
		        NULLIF((SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid), ''),
		        $2),
		    tool_source = $3,
		    data_source = $4,
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors dead
		WHERE a.alias_email = $2
		  AND dead.cntrb_id = a.cntrb_id
		  AND COALESCE(dead.cntrb_deleted, 0) <> 0`

// EnsureContributorAlias creates an alias linking a commit email to a contributor.
// The canonical_email is looked up from the contributor row; alias_email is the
// commit email that differs from the canonical.
// v0.29.0 Part E: toolSource/dataSource are parameters now — the old
// hardcoded 'aveloxis-commit-resolver'/'GitHub API' stamped
// mailing-list-origin aliases with commit-resolver provenance, which
// misled every provenance audit that trusted the columns.
// Round 29 + code-review round: a stale alias (soft-deleted owner) is
// REASSIGNED to the caller's contributor via the separate repair
// statement; an active owner's alias is never touched.
//
// The contributor row is read under a share lock first, in the same
// transaction, and a soft-deleted (or absent) row gets no alias:
// ErrContributorRowIsDeleted, nothing written (review 28, F6). An insert
// that waited for a merge's lock on the row landed on the soft-deleted
// loser after the merge had moved the loser's aliases to its winner, and
// the address then named a dead row. The share lock makes a merge that
// comes later wait for the alias, which it then moves with the others.
//
// An alias that already maps to this row is the common case (every
// resolved commit of a known author asks again): one read answers it, with
// no lock and no write (review 31, R31-2: every call took the locked
// transaction, five round trips and a lock record in the WAL). The locked
// path runs only for a fresh insert or a repair.
func (s *PostgresStore) EnsureContributorAlias(ctx context.Context, cntrbID, aliasEmail, toolSource, dataSource string) error {
	var owner string
	var ownerLive bool
	err := s.pool.QueryRow(ctx, `
		SELECT a.cntrb_id::text, COALESCE(c.cntrb_deleted, 0) = 0
		FROM aveloxis_data.contributors_aliases a
		JOIN aveloxis_data.contributors c ON c.cntrb_id = a.cntrb_id
		WHERE a.alias_email = $1`, aliasEmail).Scan(&owner, &ownerLive)
	if err == nil && owner == cntrbID {
		if !ownerLive {
			// The alias is already this row's and the row is soft-deleted:
			// nothing is written, and the caller is told (F6).
			return fmt.Errorf("alias for %s: %w", cntrbID, ErrContributorRowIsDeleted)
		}
		return nil
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read the alias of %s: %w", cntrbID, err)
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		var live bool
		err = tx.QueryRow(ctx, `
			SELECT COALESCE(cntrb_deleted, 0) = 0 FROM aveloxis_data.contributors
			WHERE cntrb_id = $1::uuid FOR SHARE`, cntrbID).Scan(&live)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && !live) {
			return fmt.Errorf("alias for %s: %w", cntrbID, ErrContributorRowIsDeleted)
		}
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, contributorAliasInsertSQL,
			cntrbID, aliasEmail, toolSource, dataSource)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			// Conflicted: repair iff the existing owner is soft-deleted.
			if _, err := tx.Exec(ctx, contributorAliasRepairSQL,
				cntrbID, aliasEmail, toolSource, dataSource); err != nil {
				return err
			}
		}
		return tx.Commit(ctx)
	})
}

// FindContributorIDByLogin returns the cntrb_id of the live contributor that
// carries the GitHub login in gh_login, or "" when there is none or when the
// login does not say which.
//
// A LOGIN IS NOT AN IDENTITY (forge_user.go): two live rows may carry one
// gh_login, the row that held a login and the own row of the account the
// login passed to. This lookup took one matching row in no order (LIMIT 1),
// and its callers then made the commit address an alias of whichever row
// that was. It answers now, in this order:
//
//   - with ghUserID, the GitHub user number, when the caller has one (0 when
//     it has none): the one live row whose number mirror holds that number.
//     Two such rows are no answer.
//   - otherwise only when exactly ONE live row carries the login, and, for a
//     caller with a number, only when that row's mirror does not hold
//     another number (such a row is another account's, rule 1).
//   - otherwise "": the caller makes no alias and no link.
//
// Filters cntrb_deleted = 0 so a v0.20.2 rename-merge loser row
// doesn't shadow the active winner. Per R3 / Phase D semantics. An empty
// login carries nothing: it matched every row with an empty gh_login.
func (s *PostgresStore) FindContributorIDByLogin(ctx context.Context, login string, ghUserID int64) (string, error) {
	if login == "" {
		return "", nil
	}
	var number any
	if ghUserID > 0 {
		number = ghUserID
	}
	// Up to two LIVE rows that carry the login $1 in gh_login, the one whose
	// number mirror is $2 first, and of each whether its mirror holds that
	// number and whether it holds a number at all (the two fragments of
	// forge_user.go). Two rows are enough to tell "one" from "several". It
	// is served by idx_contributors_gh_login, as the lookup it replaces was.
	rows, err := s.pool.Query(ctx, `
		SELECT cntrb_id::text, `+gitHubMirrorHoldsArg2SQL+`, `+gitHubMirrorHoldsANumberSQL+`
		FROM aveloxis_data.contributors
		WHERE gh_login = $1 AND COALESCE(cntrb_deleted, 0) = 0
		ORDER BY `+gitHubMirrorHoldsArg2SQL+` DESC
		LIMIT 2`, login, number)
	if err != nil {
		return "", fmt.Errorf("find contributor by login: %w", err)
	}
	defer rows.Close()
	type candidate struct {
		id string
		// sameNumber: the mirror holds the caller's number. otherUser: the
		// caller has a number and the mirror holds one that is not it.
		sameNumber, otherUser bool
	}
	var found []candidate
	for rows.Next() {
		var c candidate
		var numbered bool
		if err := rows.Scan(&c.id, &c.sameNumber, &numbered); err != nil {
			return "", fmt.Errorf("find contributor by login: %w", err)
		}
		c.otherUser = ghUserID > 0 && numbered && !c.sameNumber
		found = append(found, c)
	}
	// Only "no row" is "no contributor" (SR-5; batch-3 review round 4: the
	// third sibling of FindLoginByEmail's shape in this file).
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("find contributor by login: %w", err)
	}
	switch {
	case len(found) == 0:
		return "", nil
	case found[0].sameNumber:
		// The rows with the caller's number come first: a second one of
		// them is two rows for one number, and the login does not choose.
		if len(found) > 1 && found[1].sameNumber {
			return "", nil
		}
		return found[0].id, nil
	case len(found) == 1 && !found[0].otherUser:
		return found[0].id, nil
	}
	return "", nil
}

// BackfillCommitAuthorIDs sets cmt_ght_author_id from contributor gh_login matches.
// This is a pure SQL operation — no API calls.
//
// v0.20.12 (Fix H): the JOIN is case-insensitive. GitHub treats logins
// as case-insensitive but case-preserving; commit metadata may store
// the display case ("NitishT") while the contributors row was inserted
// under a lowercased login from a different endpoint ("nitisht"), or
// vice versa. A case-sensitive equality silently drops those commits
// into a perpetual NULL-author state. A diagnostic on the
// live larger production database showed 1,919 additional commits recoverable
// under the case-insensitive comparison.
//
// v0.27.25 — two fixes after a live 2-day-2-hour orphaned run of this
// statement on the larger production database (2026-07-20 diagnostic):
//
//  1. BOTH sides now exclude empty strings. Postgres "" = "" is TRUE
//     (the v0.25.6 explorer_new_contributors lesson), and production
//     carries 10,636 contributors with gh_login = "" — a repo whose
//     unresolved commits include ""-username rows cross-products
//     against all of them inside the join.
//  2. The v0.20.12 note below said an expression index on
//     LOWER(gh_login) was "the next step" if this profiled as a
//     bottleneck. Two days is that profile:
//     idx_contributors_gh_login_lower (migrate.go, CONCURRENTLY) now
//     serves the join and gives the planner expression statistics
//     (the unindexed form estimated an 86M-row join from 7K commits).
//
// Safe to cancel at any point: single atomic statement, and the
// cmt_ght_author_id IS NULL predicate makes the next pass redo only
// what didn't land. With SIGTERM wired (v0.27.25), `aveloxis stop`
// cancels this statement server-side instead of orphaning it.
//
// A commit is joined to a row only when exactly ONE LIVE row carries its
// login (forge_user.go: a login is not an identity, and two live rows may
// carry one gh_login, the row that held a login and the own row of the
// account the login passed to). Before, the join met every row of the
// login, soft-deleted ones included, and the UPDATE kept whichever it met
// first: a commit of one account could be given to the other, or to a
// merge's loser. What this gives up: a commit whose author login is on
// two or more live rows (two letter cases of one login on two rows are
// such a pair, the join being without case), and one whose login is only
// on soft-deleted rows, stay without cmt_ght_author_id until one live row
// carries the login; the next pass then joins them (the IS NULL predicate).
//
// The statement's SHAPE is for the planner, and is not to be simplified
// back into a join of commits with contributors. It reads the distinct
// (lowered) logins of the repository's unresolved commits, asks for each,
// in a LATERAL aggregate that cannot be flattened (OFFSET 0), how many live
// rows carry it and which, and joins the commits to the logins that have
// one. So contributors is only ever probed by idx_contributors_gh_login_lower,
// once for a distinct login, whatever its size and whatever the planner
// believes: that index is partial, the planner has no statistics for the
// expression (it takes 200 distinct logins for granted), and three other
// spellings of "exactly one live row" each sent it to a plan that reads
// the whole table (measured on 200,000 contributors and 300,000 commit
// rows of the repository):
//
//   - the old join with NOT EXISTS (another live row of the login): an
//     anti-join of ALL contributors with themselves at every call. A pass
//     with nothing left to join went from 20 ms to 800 ms.
//   - the old join with a correlated COUNT, with or without a LIMIT: a
//     sequential scan of contributors under the join. Not finished in three
//     minutes.
//   - one read of the commits kept in a materialized CTE and joined back
//     by cmt_id: a pass with nothing left to join took 1.4 s against 90 ms.
//
// Measured for this shape, in a commits table of 900,000 rows of which the
// repository has 300,000, six alternating runs: a pass that attributes
// everything it can, 5.26 s for 250,800 rows written against 5.79 s for
// 285,000 before (21.0 against 20.3 microseconds a row written: the write
// is the cost); a pass with nothing left to join, 105 ms against 86 ms (the
// repository's unresolved commit rows are read twice, once for their
// logins, and the commits it refuses stay unresolved and are read again at
// each pass).
func (s *PostgresStore) BackfillCommitAuthorIDs(ctx context.Context, repoID int64) (CommitAuthorBackfill, error) {
	var out CommitAuthorBackfill
	err := s.pool.QueryRow(ctx, `
		WITH logins AS (
		      SELECT LOWER(u.cmt_author_platform_username) AS login, COUNT(*) AS commit_rows
		      FROM aveloxis_data.commits u
		      WHERE u.repo_id = $1
		        AND u.cmt_ght_author_id IS NULL
		        AND u.cmt_author_platform_username IS NOT NULL
		        AND u.cmt_author_platform_username != ''
		      GROUP BY 1),
		     holders AS (
		      SELECT logins.login, logins.commit_rows, one.cntrb_id, one.live_rows, one.dead_rows
		      FROM logins
		      CROSS JOIN LATERAL (
		            SELECT (array_agg(cn.cntrb_id) FILTER (WHERE COALESCE(cn.cntrb_deleted, 0) = 0))[1] AS cntrb_id,
		                   COUNT(*) FILTER (WHERE COALESCE(cn.cntrb_deleted, 0) = 0) AS live_rows,
		                   COUNT(*) FILTER (WHERE COALESCE(cn.cntrb_deleted, 0) <> 0) AS dead_rows
		            FROM aveloxis_data.contributors cn
		            WHERE LOWER(cn.gh_login) = logins.login
		              AND cn.gh_login != ''
		            OFFSET 0) one),
		     written AS (
		      UPDATE aveloxis_data.commits c
		      SET cmt_ght_author_id = one.cntrb_id
		      FROM holders one
		      WHERE c.repo_id = $1
		        AND LOWER(c.cmt_author_platform_username) = one.login
		        AND c.cmt_ght_author_id IS NULL
		        AND c.cmt_author_platform_username IS NOT NULL
		        AND c.cmt_author_platform_username != ''
		        AND one.live_rows = 1
		      RETURNING 1)
		SELECT (SELECT COUNT(*) FROM written),
		       COUNT(*) FILTER (WHERE live_rows > 1),
		       COALESCE(SUM(commit_rows) FILTER (WHERE live_rows > 1), 0),
		       COUNT(*) FILTER (WHERE live_rows = 0 AND dead_rows > 0),
		       COALESCE(SUM(commit_rows) FILTER (WHERE live_rows = 0 AND dead_rows > 0), 0)
		FROM holders`,
		repoID).Scan(&out.Written, &out.LoginsOnSeveralRows, &out.RowsOnSeveralRows,
		&out.LoginsOnlyOnDeletedRows, &out.RowsOnlyOnDeletedRows)
	return out, err
}

// CommitAuthorBackfill is what one pass of BackfillCommitAuthorIDs did:
// the commit rows it attributed, and the ones it left because their login
// names no one live row (review 17, R17-2: they were left uncounted). A
// login on two or more live rows, or only on soft-deleted rows, is counted
// with its commit rows; a login on no row at all is not (no row could be
// meant, as before the login rules).
type CommitAuthorBackfill struct {
	Written                 int64
	LoginsOnSeveralRows     int64
	RowsOnSeveralRows       int64
	LoginsOnlyOnDeletedRows int64
	RowsOnlyOnDeletedRows   int64
}

// SetContributorCanonical sets cntrb_canonical on a contributor that has
// none, and only on a LIVE one (review 34, R34-5): a write that waited for a
// merge's lock is re-checked against the row the merge left and writes
// nothing to a soft-deleted loser. A row soft-deleted when the statement
// began answers ErrContributorRowIsDeleted, which the callers count; one a
// merge soft-deleted while the statement waited is written no more but
// answers nil (the statement's own read predates the merge).
func (s *PostgresStore) SetContributorCanonical(ctx context.Context, cntrbID, email string) error {
	var refused bool
	err := s.pool.QueryRow(ctx, `
		WITH target AS (
			SELECT COALESCE(cntrb_deleted, 0) <> 0 AS dead
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid
		), written AS (
			UPDATE aveloxis_data.contributors
			SET cntrb_canonical = $2
			WHERE cntrb_id = $1::uuid
			  AND (cntrb_canonical IS NULL OR length(cntrb_canonical) < 2)
			  AND COALESCE(cntrb_deleted, 0) = 0
			RETURNING 1
		)
		SELECT COALESCE((SELECT dead FROM target), false) AND NOT EXISTS (SELECT 1 FROM written)`,
		cntrbID, email).Scan(&refused)
	if err != nil {
		return err
	}
	if refused {
		return fmt.Errorf("canonical for %s: %w", cntrbID, ErrContributorRowIsDeleted)
	}
	return nil
}

// MarkContributorEnriched sets cntrb_last_enriched_at to NOW() for the
// contributor row cntrbID, recording that enrichment was attempted, so
// EnrichThinContributors does not re-query users with genuinely empty
// profiles or private emails before the cooldown. (Its other caller,
// ResolveEmailsToCanonical, was dead since v0.19.7 and is gone: worklist
// item 19, v0.29.68.)
//
// By the row's ID: the row that was offered and asked about. It was by
// cntrb_login, which named the same row only as long as the login the
// enrichment asked with was the one it had read (and which the server
// planned at every call: the index on cntrb_login is partial).
func (s *PostgresStore) MarkContributorEnriched(ctx context.Context, cntrbID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE aveloxis_data.contributors
		SET cntrb_last_enriched_at = NOW()
		WHERE cntrb_id = $1::uuid`, cntrbID)
	return err
}
