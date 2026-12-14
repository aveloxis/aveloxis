// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"encoding/binary"
	"math"

	"github.com/google/uuid"
)

// GithubUUID generates deterministic UUIDs compatible with Augur's scheme.
// The UUID encodes platform ID (byte 0) and GitHub user ID.
//
// For IDs that fit in uint32 (the vast majority today), the layout matches
// Augur exactly for backward compatibility:
//
//	[0]     platform ID (1 = GitHub)
//	[1:5]   user_id (big-endian uint32)
//	[5:16]  zeros
//
// For IDs exceeding uint32 (future-proofing), and for a negative one, which
// takes the same branch, the full int64 is stored (layout B', summary/77 §3):
//
//	[0]     platform ID (1 = GitHub)
//	[1:9]   user_id (big-endian uint64)
//	[9:15]  zeros
//	[15]    0x01, the layout's marker
//
// This ensures existing UUIDs in the database are never changed, while IDs
// above 2^32 still produce unique, deterministic UUIDs instead of silently
// truncating. The marker is what keeps B' apart from A: without it user k
// and user k×2^32 had one id (B's high 32 bits land in bytes 1..4 and its
// low 32 bits, bytes 5..8, are zero; found 2026-11-29). Byte 15 is 0 in
// every A id, so the marker changes no id a release has written for a
// number below 2^32, and no row of either production database was in the
// old eight-byte layout (summary/77 §8, Q21a).
//
// The SQL twins of this function (the derivation and the reading of a
// derived id, below) are the only other spelling of the layout.
func GithubUUID(ghUserID int64) uuid.UUID {
	return platformUUIDInternal(1, ghUserID)
}

// PlatformUUID generates a deterministic UUID for a platform user ID.
func PlatformUUID(platformID int, userID int64) uuid.UUID {
	return platformUUIDInternal(byte(platformID), userID)
}

func platformUUIDInternal(platformByte byte, userID int64) uuid.UUID {
	var b [16]byte
	b[0] = platformByte
	if userID >= 0 && userID <= math.MaxUint32 {
		// Fits in uint32 — use the original 4-byte layout for Augur compatibility.
		binary.BigEndian.PutUint32(b[1:5], uint32(userID))
	} else {
		// Exceeds uint32 or is negative — use full 8-byte layout, B'.
		// This produces a different UUID than truncation would, preventing collisions.
		binary.BigEndian.PutUint64(b[1:9], uint64(userID))
		b[15] = layoutBPrimeMarker
	}
	return uuid.UUID(b)
}

// layoutBPrimeMarker is byte 15 of a layout B' id (layout A leaves it 0).
const layoutBPrimeMarker = 0x01

// The SQL twins of the layout (L18; summary/77 §1, item 4): ONE spelling of
// the derivation and ONE of the reading, for the statements that build or
// read derived ids set-wise (the id migration, the collision merge, the
// rules of forge_user.go). TestTheSQLTwinOfTheLayoutIsTheGoLayout runs them
// in the database against platformUUIDInternal over a sample that holds
// both layouts, and TestForgeUserIdentityHasOneOwner fails on a second
// spelling anywhere else.
//
// identityDerivedIDSQL is the id derived from the identity row named ci:
// byte 0 the platform (its low byte, as byte() takes it in Go), then layout
// A for a number 0 .. 2^32-1 and layout B' otherwise (to_hex of a negative
// bigint is its two's complement, as uint64() is in Go). It is NULL for a
// platform that is not a forge (identityPlatformIsAForgeSQL, the twin of
// model.Platform.IsForge): Go derives no id for one either
// (forgeUser.contributorID), and with one rule in both the id migration and
// the collision merge never take such a row (0.29.310, review round 2,
// ID2-F1: the merge sampled the pair of a git-only host's number at every
// batch and skipped it at every batch, mergeWinner naming no winner for it).
//
// contributorRowIDIsDerivedSQL says that the id of the row named
// contributors has a derived tail: bytes 9..14 zero and byte 15 the marker
// of A (0) or of B' (1). Every derived id has it; a random one has it with
// odds of 2^-55. It is a necessary condition, read together with
// contributorRowIDForgeSQL, byte 0, which a reader asks to be a forge
// (rowIDForgeIsAForgeSQL).
const (
	identityDerivedIDSQL = `CASE WHEN ` + identityPlatformIsAForgeSQL + ` THEN
	        (lpad(to_hex(ci.platform_id::int & 255), 2, '0') ||
	         CASE WHEN ci.platform_user_id::bigint BETWEEN 0 AND 4294967295
	              THEN lpad(to_hex(ci.platform_user_id::bigint), 8, '0') || '0000000000000000000000'
	              ELSE lpad(to_hex(ci.platform_user_id::bigint), 16, '0') || '00000000000001' END)::uuid END`
	contributorRowIDIsDerivedSQL = `right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001')`
	contributorRowIDForgeSQL     = `('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int`
)
