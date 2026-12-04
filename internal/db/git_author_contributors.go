// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// Git authors as contributors (operator, 2026-11-29: "No we should not
// store cntrb_login with a user's human name. That is not the intent and
// never was.").
//
// A forge's listing of a repository's git contributors (GitLab's
// /projects/:id/repository/contributors) gives a git author NAME and an
// address: no username and no user id. Such a person is known by the
// address alone. It is stored as an email-only contributor, the row shape
// CreateEmailOnlyContributor has always made for a mailing-list sender:
// cntrb_login empty, the address in cntrb_email, the name in
// cntrb_full_name. It is found again by the address, in any letter case,
// and never by the name.
//
// EnsureGitAuthorContributors is the batch form of
// CreateEmailOnlyContributor. Both run ensureEmailOnlyContributorTx, the
// one writer, so the per-address advisory lock, the alias of a row it
// makes, the belt that lets an existing alias owner win and the error
// propagation are the same code. What the batch form adds:
//
//   - One read for the whole batch first (gitAuthorHoldersSQL), outside
//     any transaction. An address a live contributor already holds needs
//     no lock and no write, and that is every address of every collection
//     after a project's first.
//   - The addresses nobody holds go through the one writer in chunks, one
//     transaction per chunk, their locks taken in one order.
//
// An existing contributor row found by its address is not written at all:
// no column of it is updated (the author name included: the name is
// written only on a row this path makes, at its insert), no alias is
// written for it, none is deleted and none is merged. A row an earlier
// release stored under the author's name keeps that name in cntrb_login;
// when it holds the address as its cntrb_email it is the row the address
// finds, and no second row is made.
//
// One class of address is not left out here although it is no person: an
// address that is a REGISTERED mailing list's. model.NeverAnAliasEmail, the
// Go rule, does not know the registered lists (only its SQL twin,
// aveloxis_data.is_automation_email, does), so a git author whose address
// is a list's gets a contributor row, as it did before this path existed.

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// GitAuthor is one entry of a forge's git contributors listing.
type GitAuthor struct {
	// Email is the git author address, the only thing that identifies the
	// person.
	Email string
	// FullName is the git author name. It is never a login.
	FullName string
}

// GitAuthorTally is what one EnsureGitAuthorContributors call did.
type GitAuthorTally struct {
	// Held: addresses a live contributor already held. Nothing was written
	// for them.
	Held int
	// Ensured: addresses that went through the one writer. Each made a row
	// unless another session made it first.
	Ensured int
	// NamesTooLong: usable entries whose author name is longer than
	// MaxGitAuthorNameBytes. They are handled as authors with no name: the
	// person is still known by the address.
	NamesTooLong int
	// Unusable: entries left out because the address cannot stand for a
	// person (none, a GitHub noreply address, an automated sender's, or
	// not an address).
	Unusable int
}

// The provenance of a row or alias this path makes.
const (
	// GitAuthorToolSource is its tool_source.
	GitAuthorToolSource = "aveloxis-git-author"
	// GitAuthorDataSource is its data_source: the listing is GitLab's.
	GitAuthorDataSource = "GitLab API"
)

// gitAuthorOrigin is EnsureGitAuthorContributors' origin: any letter case
// of the address finds its holder, and a holder is returned untouched.
var gitAuthorOrigin = emailOnlyOrigin{toolSource: GitAuthorToolSource, dataSource: GitAuthorDataSource, anyCase: true}

// postgresDefaultLocksPerTransaction is PostgreSQL's DEFAULT for
// max_locks_per_transaction. It is not read from this server, which may be
// set higher or lower. The server's lock table is ONE shared pool of
// max_locks_per_transaction x (max_connections +
// max_prepared_transactions) slots; no transaction has a share reserved
// in it.
const postgresDefaultLocksPerTransaction = 64

// gitAuthorLockChunk is how many addresses, and so how many advisory
// locks, one transaction of EnsureGitAuthorContributors takes: half of the
// default above. With the few relation and index locks the same
// transaction takes, that stays under the default per connection on
// average, so this path alone cannot exhaust a lock table of the default
// size however many connections run it at once (a staged batch is 500
// contributors, and one transaction for a whole batch on every worker
// could). When the table is exhausted all the same, by this path on a
// server set lower or by other sessions, the statement fails with SQLSTATE
// 53200; withRetry does not retry that, the error is returned, and the
// staged batch replays at the next drain.
const gitAuthorLockChunk = postgresDefaultLocksPerTransaction / 2

// The bound of a git author name. cntrb_full_name is under
// idx_contributors_full_name_lower, a B-tree on LOWER(cntrb_full_name),
// and a B-tree entry has a largest size; a name whose entry does not fit
// fails the INSERT of its row, and with it the transaction of its chunk,
// at every replay (SQLSTATE 54000, which is also the transaction-id
// wraparound stop: the input is bounded here, the error is never
// classified).
const (
	// btreeEntryOverheadBytes is what an entry of one text column holds
	// beside the text: the 8-byte index tuple header and a varlena header
	// of at most 4 bytes, rounded up to the 8 bytes entries are aligned to.
	btreeEntryOverheadBytes = 16
	// lowerCaseMaxGrowth is the most LOWER() can multiply a text's UTF-8
	// length by. A one-byte character is ASCII and stays one byte. Any
	// other is at least two bytes and maps to one code point, at most four
	// bytes, or, for the one unconditional mapping to two code points
	// (U+0130 to i and U+0307), from two bytes to three.
	lowerCaseMaxGrowth = 2
	// MaxGitAuthorNameBytes is the longest author name, in bytes of UTF-8,
	// that is stored: lower-cased at its worst it still fits the largest
	// B-tree entry of the default 8 kB page (pkgid.MaxNameBytes, 2704, the
	// tree's one spelling of that figure) with the entry's overhead. 1344.
	// The bound is of the worst case, a text PostgreSQL cannot compress; it
	// may store a longer one that compresses, and this path does not try.
	MaxGitAuthorNameBytes = (pkgid.MaxNameBytes - btreeEntryOverheadBytes) / lowerCaseMaxGrowth
)

// gitAuthorHoldersSQL reads, for each address of $1 in order, who holds
// it: the live contributor whose own address it is and the live owner of
// an alias for it (the two lookups of the one writer,
// emailOnlyOwnHolderSQL and emailOnlyAliasHolderSQL; the empty string for
// none). It reads nothing else of the holder: a held address is done.
var gitAuthorHoldersSQL = `
		SELECT COALESCE(h.own, ''), COALESCE(h.alias, '')
		FROM unnest($1::text[]) WITH ORDINALITY AS u(addr, ord)
		CROSS JOIN LATERAL (SELECT ` + fmt.Sprintf(emailOnlyOwnHolderSQL, "u.addr") + ` AS own,
		                           ` + emailOnlyAliasHolderSQL("u.addr") + ` AS alias) h
		ORDER BY u.ord`

// usableGitAuthors is the authors a contributor may be made for, one per
// address (letter case ignored; the first entry's spelling, and the first
// name that is not empty), in the order the locks are taken: by lock key,
// then by address. The second value counts the entries left out:
// model.NeverAnAliasEmail is the rule for the addresses that never stand
// for a person, and a string with no @, longer than a mailbox can be
// (MaxContactEmailBytes, the one bound of an address in this package; one
// long enough would not fit an index entry of contributors_aliases and
// would fail its batch at every replay), or with a character PostgreSQL
// text cannot hold is not an address. That bound also bounds everything
// else the address is written to under an index: cntrb_canonical,
// LOWER(cntrb_email) (at most twice as long) and the alias row's
// alias_email and canonical_email.
//
// A name longer than MaxGitAuthorNameBytes is no name (the third value
// counts those entries): the author is kept, by the address, without one.
func usableGitAuthors(authors []GitAuthor) (out []GitAuthor, unusable, namesTooLong int) {
	byAddress := make(map[string]int, len(authors))
	for _, a := range authors {
		addr := strings.TrimSpace(a.Email)
		if model.NeverAnAliasEmail(addr) || !strings.Contains(addr, "@") ||
			len(addr) > MaxContactEmailBytes || SanitizeText(addr) != addr {
			unusable++
			continue
		}
		name := strings.TrimSpace(SanitizeText(a.FullName))
		if len(name) > MaxGitAuthorNameBytes {
			name = ""
			namesTooLong++
		}
		key := strings.ToLower(addr)
		if i, seen := byAddress[key]; seen {
			if out[i].FullName == "" {
				out[i].FullName = name
			}
			continue
		}
		byAddress[key] = len(out)
		out = append(out, GitAuthor{Email: addr, FullName: name})
	}
	sort.Slice(out, func(i, j int) bool {
		ki, kj := emailContributorLockObj(out[i].Email), emailContributorLockObj(out[j].Email)
		if ki != kj {
			return ki < kj
		}
		return strings.ToLower(out[i].Email) < strings.ToLower(out[j].Email)
	})
	return out, unusable, namesTooLong
}

// EnsureGitAuthorContributors stores the git authors of a forge listing as
// email-only contributors (the comment at the top of this file). It makes
// a row only for an address no live contributor holds, and writes nothing
// at all for an entry without a usable address: a name alone identifies
// nobody (SR-6).
//
// Statements for N usable addresses of which M are held by nobody: one
// read; then, for the M, one transaction per gitAuthorLockChunk addresses
// with the one writer's statements per address (the lock, the holders
// read, the insert, the alias, the belt read). N held addresses cost one
// statement, and nothing is written for them.
//
// An error ends the call and is returned: the chunks already committed
// stay (each address is complete in its own chunk), and a second call
// finds them held.
func (s *PostgresStore) EnsureGitAuthorContributors(ctx context.Context, authors []GitAuthor) (GitAuthorTally, error) {
	usable, unusable, namesTooLong := usableGitAuthors(authors)
	tally := GitAuthorTally{Unusable: unusable, NamesTooLong: namesTooLong}
	if len(usable) == 0 {
		return tally, nil
	}

	addresses := make([]string, len(usable))
	for i, a := range usable {
		addresses[i] = a.Email
	}
	rows, err := s.pool.Query(ctx, gitAuthorHoldersSQL, addresses)
	if err != nil {
		return tally, fmt.Errorf("git author holders: %w", err)
	}
	defer rows.Close()
	var unheld []GitAuthor
	for i := 0; rows.Next(); i++ {
		if i >= len(usable) {
			return tally, fmt.Errorf("git author holders: more rows than the %d addresses asked for", len(usable))
		}
		var own, alias string
		if err := rows.Scan(&own, &alias); err != nil {
			return tally, fmt.Errorf("git author holders: %w", err)
		}
		if own == "" && alias == "" {
			unheld = append(unheld, usable[i])
			continue
		}
		tally.Held++
	}
	if err := rows.Err(); err != nil {
		return tally, fmt.Errorf("git author holders: %w", err)
	}
	rows.Close()
	if tally.Held+len(unheld) != len(usable) {
		return tally, fmt.Errorf("git author holders: %d rows for %d addresses", tally.Held+len(unheld), len(usable))
	}

	for start := 0; start < len(unheld); start += gitAuthorLockChunk {
		chunk := unheld[start:min(start+gitAuthorLockChunk, len(unheld))]
		if err := s.ensureGitAuthorChunk(ctx, chunk); err != nil {
			return tally, err
		}
		tally.Ensured += len(chunk)
	}

	return tally, nil
}

// ensureGitAuthorChunk runs the one writer for each address of the chunk
// in ONE transaction. The chunk is in lock order (usableGitAuthors), so
// two sessions take the locks they share in the same order and neither
// waits for the other in a circle; a deadlock with a writer of another
// kind is retried as a whole (withRetry), and the advisory locks release
// when the transaction ends either way.
func (s *PostgresStore) ensureGitAuthorChunk(ctx context.Context, chunk []GitAuthor) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		for _, a := range chunk {
			if _, err := ensureEmailOnlyContributorTx(ctx, tx, a.Email, a.FullName, gitAuthorOrigin); err != nil {
				return err
			}
		}
		return tx.Commit(ctx)
	})
}
