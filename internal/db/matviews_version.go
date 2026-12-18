// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// MatviewsDefinitionVersion is the release that last changed a materialized
// view's DEFINITION in matviews.sql (worklist item 36, option 2 — operator
// decision 2026-09-26). Only a plain `aveloxis migrate` re-creates the 8Knot
// views from that file: `migrate --skip-views` skips them, `refresh-views` and
// the weekly rebuild refresh the DATA under the definition a view already
// has, and serve never re-creates one. So the named release's deploy
// checklist must carry the plain migrate (cmd/aveloxis pins it), and a change
// to matviews.sql fails TestMatviewsDefinitionDigestTracksTheFile until this
// constant and the digest below are moved to the release that ships it.
// v0.29.57 changed explorer_libyear_summary's ordering (NULLS LAST).
const MatviewsDefinitionVersion = "0.30.3"

// MatviewsDefinitionDigest is the sha256 of matviews.sql as shipped by
// MatviewsDefinitionVersion (updated alone for a removal-only change, or one
// that touches only comments: 0.29.229 reworded three).
//
// 0.29.291 changed the login label of explorer_contributor_actions,
// explorer_new_contributors and explorer_contributor_recent_actions to the
// contributor display login (contributor_display_login.go). 0.29.337 added
// GitLab's merge request approvals as approving reviews to
// explorer_contributor_actions, explorer_contributor_recent_actions and
// explorer_cntrb_per_file. 0.30.3 counts explorer_pr_response_times' events
// apart from its messages (each event once, not once per message).
const MatviewsDefinitionDigest = "03dd790a1fcbbc74f527da60a7a9c17bf847d89ab321a3471593ac8d2d64f829"

// MatviewsSQLDigest is the sha256 of the embedded matviews.sql, hex-encoded,
// with CRLF line endings folded to LF so a core.autocrlf checkout hashes the
// same bytes as the repository (review round 1); .gitattributes pins the
// SQL files to LF as well.
func MatviewsSQLDigest() string { return sqlDigest(matviewsSQL) }

// sqlDigest folds CRLF to LF and hashes.
func sqlDigest(sql string) string {
	sum := sha256.Sum256([]byte(strings.ReplaceAll(sql, "\r\n", "\n")))
	return hex.EncodeToString(sum[:])
}
