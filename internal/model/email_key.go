// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package model

import "strings"

// EmailKey is the in-memory key under which two spellings of an e-mail
// address are the same address: outer space trimmed, letters lower-cased
// (Unicode). Addresses are not case sensitive anywhere in Aveloxis (operator
// rule, 2026-12-21), and this function is the owner of that rule for keys
// held in memory: the sets a run keeps of addresses it has seen.
//
// It is NOT what decides a comparison against a stored row. There the
// database folds both sides, `lower(<column>) = lower($n)` with $n the
// trimmed address (unresolvedEmailFoldedSQL in internal/db is the one
// spelling of it for the unresolved-address table), so that one authority
// answers every comparison with stored rows and Go's lower-casing never has
// to agree with PostgreSQL's on a letter outside ASCII. A store function
// that takes addresses answers in the caller's own spellings; the caller
// keys them with EmailKey. Where the two folds disagree on a letter, the
// cost is one more request, or a spelling that waits behind the stamp of
// the spelling Go takes it for; never a second stored row, and never an
// identity.
//
// Used in 0.30.5 only for the commit resolver's record of unresolved
// addresses, where no credit depends on it. Not yet on it, on purpose: the
// resolver's emailCache and transient memo, the store's lookups that credit
// a commit (FindContributorByEmail and the alias writers), and the sites
// that already lower-case inline (IsNoreplyEmail, IsAutomationEmail). The
// crediting lookups compare exactly today; folding a run's cache while they
// stay exact would make a run's attribution depend on which spelling it
// met first. They move here together, with the repair of the stored
// case collisions.
func EmailKey(addr string) string {
	return strings.ToLower(strings.TrimSpace(addr))
}
