// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Login-observation source constants for contributor_login_history.source.
// Kept as a closed set so operators can SQL-filter and dashboards can group
// by them without arbitrary string drift.
const (
	LoginSourceObservation    = "observation"
	LoginSourceRenameRecovery = "rename_recovery"
	LoginSourceRenameBreadth  = "rename_breadth"
	LoginSourceBackfill       = "backfill"
	// LoginSourceReplaced: a login that was stored for a forge user id
	// when an observation brought another one for that id. It is recorded
	// from what was stored, not from a forge's answer, so its first_seen
	// is when it was replaced, not when it was first held.
	LoginSourceReplaced = "replaced"
)

// recordLoginObservation upserts a (cntrb_id, platform_id, login) row
// into contributor_login_history. first_seen is preserved on conflict;
// last_seen advances. Caller passes the active pgx.Tx (so the observation
// commits with the contributor write it belongs to).
//
// Empty cntrbID, empty login, or platformID == 0 silently no-op — the
// helper is called from many sites including ones where the data may
// legitimately be missing (e.g. email-only commit-author contributors
// with no platform identity). Callers don't need to pre-validate.
//
// Source values are the LoginSource* constants above. Drift-prevent
// these by always passing a named constant; arbitrary string literals
// in call sites diverge over time.
//
// v0.23.0 — see docs/architecture/contributor-resolution.md "Rename
// handling" section for the full table contract.
//
// user is the forge user the login was observed for. When it names one by
// number, the row is written only for the contributor that forge user's
// identity row belongs to (forge_user.go): the login of an account is never
// recorded as one a contributor had because that contributor was reached by
// a login. With no number (a login alone) it is written as before.
func recordLoginObservation(ctx context.Context, tx pgx.Tx, cntrbID string, user forgeUser, login, source string) error {
	if cntrbID == "" || login == "" || user.platform == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, recordLoginObservationSQL,
		append([]any{cntrbID, login, source, ToolVersion}, user.obsArgs()...)...)
	return err
}

// recordOwnLoginObservation is recordLoginObservation for a caller that
// already KNOWS the forge user's identity row belongs to cntrbID, or has no
// number to ask by: the batch upsert, which has that answer from its own
// identity INSERT (upsertContributorIdentities) and sends nothing when the
// identity row is another contributor's. The statement is the one of the
// release before the login rules and asks nothing itself ("The lean
// guards", forge_user.go): sent by a caller that has not checked, it
// records the login for whatever contributor it is given.
func recordOwnLoginObservation(ctx context.Context, tx pgx.Tx, cntrbID string, user forgeUser, login, source string) error {
	if cntrbID == "" || login == "" || user.platform == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, recordOwnLoginObservationSQL, cntrbID, user.platform, login, source, ToolVersion)
	return err
}

// recordOwnLoginObservationSQL is recordOwnLoginObservation's statement.
const recordOwnLoginObservationSQL = `
		INSERT INTO aveloxis_data.contributor_login_history
			(cntrb_id, platform_id, login, source, tool_version)
		VALUES ($1::uuid, $2, $3, $4, $5)
		ON CONFLICT (cntrb_id, platform_id, login) DO UPDATE SET
			last_seen = NOW()`

// recordLoginObservationSQL is recordLoginObservation's statement.
const recordLoginObservationSQL = `
		WITH obs AS (SELECT $5::smallint AS platform_id, $6::bigint AS user_id, $7::text AS instance,
		                    $8::smallint AS github, $9::smallint AS gitlab, $10::uuid AS det_id,
		                    ''::text AS address)
		INSERT INTO aveloxis_data.contributor_login_history
			(cntrb_id, platform_id, login, source, tool_version)
		SELECT contributors.cntrb_id, $5, $2, $3, $4
		FROM aveloxis_data.contributors
		WHERE contributors.cntrb_id = $1::uuid
		  AND ((SELECT obs.user_id IS NULL FROM obs) OR ` + ownsObservedForgeUserSQL + `)
		ON CONFLICT (cntrb_id, platform_id, login) DO UPDATE SET
			last_seen = NOW()`

// The table is written by recordLoginObservation (the login observed) and
// keepReplacedLogins (a stored login an observation replaces), and read by
// operator SQL (docs/architecture/contributor-resolution.md, "Rename
// handling"); the exported per-contributor reader was deleted in 0.29.109
// (N28 of summary/59: no page or command read it).
