// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// The record of commit-author addresses no strategy resolved
// (aveloxis_data.unresolved_commit_emails), and the stamp that keeps the
// commit resolver from asking GitHub about the same address at every
// collection (0.30.5).
//
// What a row means. One row per address, compared without letter case: the
// address was seen on a commit and resolved to no one. Its first sighting
// is data_collection_date. last_tried_at, when set, means exactly this: at
// that time the deployment's GitHub server answered a commit lookup for a
// commit of this address with "no account is linked to the author", and
// the e-mail searches ended with an answer about the address: no match
// from the user search and from the commit search, or the 422 with which
// GitHub says the address itself cannot be searched (the searches end at
// it).
//
// Whose answer it is: platform 1's, GitHub's. The commit resolver runs for
// GitHub repositories only, against the one GitHub API a deployment has
// (github.com, or the GitHub Enterprise server its github.base_url names).
// The table has no platform or server column, so the stamp is that ONE
// server's answer and no other's. Accounts are per server: a resolver for
// a second server (another GitHub Enterprise instance, a GitLab server)
// must never read this stamp as its own "no", and must not write its own
// answer here, until the record says which server answered.
//
// The stamp holds no identity and never means "resolved": a row whose
// address later resolved is simply not consulted, because the resolver asks
// the contributor tables first.

// unresolvedEmailFoldedUniqueIndex is the unique index on the folded
// address (ensureUnresolvedEmailFoldedUnique builds it after its dedup).
// The store's statements work without it: the migrate skips it, with a
// warning, while duplicates remain or while an address is too long to be
// an index entry.
const unresolvedEmailFoldedUniqueIndex = "uq_unresolved_commit_emails_email_lower"

// unresolvedEmailFoldedSQL is the stored side of "the same address" for this
// table, and the expression of its unique index: exactly lower(email), with
// no trim and no collation, so that the index serves every comparison. The
// other side is always lower(<the handed-in address>), the address trimmed
// in Go: PostgreSQL folds both sides, so it alone decides which stored row
// an address is (model.EmailKey is for keys held in memory and is never
// compared with a stored row). One spelling (SR-17): the index, the
// migrate's dedup, the load and the two writes below all use it.
const unresolvedEmailFoldedSQL = `lower(email)`

// unresolvedEmailLoadChunk bounds the array of addresses one statement of
// LoadUnresolvedEmailState carries: the store's bound for one statement's
// unnest array (whitespaceUpdateChunk), not a second number.
const unresolvedEmailLoadChunk = whitespaceUpdateChunk

// loadUnresolvedEmailStateSQL reads, for each address of $1 (trimmed) that
// has a row, its place in the array and whether any row of the address
// holds a fresh stamp. Fresh is strictly newer than the lifetime ago
// (SearchResolveCooldown: the house answer to how long a definitive search
// miss on an address holds); a stamp exactly that old is stale and the
// address is asked about again. An address with no row gives no row here.
// Several rows of one address exist only while the unique index is absent;
// one fresh stamp among them holds the address.
const loadUnresolvedEmailStateSQL = `
		SELECT a.ord, COALESCE(bool_or(last_tried_at > NOW() - INTERVAL '` + SearchResolveCooldown + `'), FALSE)
		FROM unnest($1::text[]) WITH ORDINALITY AS a(addr, ord)
		JOIN aveloxis_data.unresolved_commit_emails ON ` + unresolvedEmailFoldedSQL + ` = lower(a.addr)
		GROUP BY a.ord`

// LoadUnresolvedEmailState answers, for a run's addresses, which have a row
// in the record (present) and which of those GitHub answered "no
// account" for within the lifetime (fresh). Both sets are keyed by the
// CALLER'S OWN spellings, exactly as handed in: the comparison with the
// stored rows is PostgreSQL's (unresolvedEmailFoldedSQL), and the caller
// keys what comes back as it likes (the commit resolver: model.EmailKey).
//
// An error is returned and both sets are nil. It is never "nothing
// recorded" (SR-5, SR-16): a caller that read it so would ask GitHub
// again about every address the record exists to hold.
func (s *PostgresStore) LoadUnresolvedEmailState(ctx context.Context, addrs []string) (present, fresh map[string]bool, err error) {
	present, fresh = make(map[string]bool), make(map[string]bool)
	for start := 0; start < len(addrs); start += unresolvedEmailLoadChunk {
		chunk := addrs[start:min(start+unresolvedEmailLoadChunk, len(addrs))]
		trimmed := make([]string, len(chunk))
		for i, a := range chunk {
			trimmed[i] = strings.TrimSpace(a)
		}
		if err := s.loadUnresolvedEmailChunk(ctx, chunk, trimmed, present, fresh); err != nil {
			return nil, nil, fmt.Errorf("load the unresolved-address record: %w", err)
		}
	}
	return present, fresh, nil
}

// loadUnresolvedEmailChunk is one statement of LoadUnresolvedEmailState:
// asked holds the caller's spellings, trimmed what is sent for them, place
// for place.
func (s *PostgresStore) loadUnresolvedEmailChunk(ctx context.Context, asked, trimmed []string, present, fresh map[string]bool) error {
	rows, err := s.pool.Query(ctx, loadUnresolvedEmailStateSQL, trimmed)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ord int64
		var isFresh bool
		if err := rows.Scan(&ord, &isFresh); err != nil {
			return err
		}
		if ord < 1 || ord > int64(len(asked)) {
			return fmt.Errorf("the answer names place %d of %d addresses", ord, len(asked))
		}
		present[asked[ord-1]] = true
		if isFresh {
			fresh[asked[ord-1]] = true
		}
	}
	return rows.Err()
}

// errUnresolvedEmailEmpty refuses an address that is empty once trimmed: the
// record holds addresses.
var errUnresolvedEmailEmpty = errors.New("an empty address is not recorded as unresolved")

// errUnresolvedEmailStampNotWritten: the stamp found no row to move and the
// row it then tried to insert was already there, twice over. Nothing proves
// the stamp is stored, so the caller must not treat the address as held.
var errUnresolvedEmailStampNotWritten = errors.New("the unresolved-address stamp was not written: no row of the address took it")

// insertUnresolvedEmailSQL inserts the first-seen row of the address $1
// (trimmed, its letter case kept) when no row holds that address in any
// letter case. $3 is the stamp: NULL for an address that was only seen, the
// server's time (asked for by $3 = TRUE) for one GitHub has just
// answered "no account" for. The NOT EXISTS makes it a no-op for an
// address already recorded whether or not the unique index exists; with
// the index, a row another worker inserts meanwhile is a unique violation
// the caller reads as "already recorded". No ON CONFLICT: its arbiter
// would be the index, and without the index the statement would be an
// error at every call.
const insertUnresolvedEmailSQL = `
		INSERT INTO aveloxis_data.unresolved_commit_emails
			(email, last_tried_at, tool_source, tool_version, data_source, data_collection_date)
		SELECT $1, CASE WHEN $3::boolean THEN NOW() END, 'aveloxis-commit-resolver', $2, 'git', NOW()
		WHERE NOT EXISTS (
			SELECT 1 FROM aveloxis_data.unresolved_commit_emails WHERE ` + unresolvedEmailFoldedSQL + ` = lower($1)
		)`

// stampUnresolvedEmailSQL moves the stamp of every row of the address $1
// (trimmed) to the server's time. The stamp only moves forward: a row that
// already holds a later time keeps it.
const stampUnresolvedEmailSQL = `
		UPDATE aveloxis_data.unresolved_commit_emails
		SET last_tried_at = CASE WHEN last_tried_at IS NULL OR last_tried_at < NOW() THEN NOW() ELSE last_tried_at END
		WHERE ` + unresolvedEmailFoldedSQL + ` = lower($1)`

// RecordUnresolvedEmail records an address the commit resolver could not
// resolve: the record's one writer.
//
// tried false: the address was only seen. Its first-seen row is inserted
// when no row holds the address in any letter case; a stored row is left
// exactly as it is, its stamp included.
//
// tried true: the deployment's GitHub server (platform 1; see the head of
// this file for whose answer the stamp is) has just answered a commit
// lookup for this address with "no account is linked to the author", and
// the e-mail searches ended with an answer about the address (no match
// from both, or the 422 that says it cannot be searched). The caller, the
// commit resolver, decides that; this function only stores it. It is that one
// server's answer: it must never be written for an answer another server
// gave. The stored row's last_tried_at moves to the database server's time
// (never backwards), or the row is inserted with it.
//
// The address is stored trimmed, with its letter case kept. A row another
// worker inserts between two statements here is not a failure. An error is
// returned, a cancelled context included, and nothing is logged here: the
// resolver counts failures and logs once per run.
func (s *PostgresStore) RecordUnresolvedEmail(ctx context.Context, addr string, tried bool) error {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return errUnresolvedEmailEmpty
	}
	if !tried {
		_, err := s.insertUnresolvedEmail(ctx, addr, false)
		return err
	}
	// The stamp. Twice at most: when no row took it and the insert then
	// found one (another worker's, inserted between the two statements),
	// that row takes it.
	for attempt := 0; attempt < 2; attempt++ {
		tag, err := s.pool.Exec(ctx, stampUnresolvedEmailSQL, addr)
		if err != nil {
			return fmt.Errorf("stamp the unresolved address: %w", err)
		}
		if tag.RowsAffected() > 0 {
			return nil
		}
		inserted, err := s.insertUnresolvedEmail(ctx, addr, true)
		if err != nil {
			return err
		}
		if inserted {
			return nil
		}
	}
	return errUnresolvedEmailStampNotWritten
}

// insertUnresolvedEmail runs insertUnresolvedEmailSQL and reports whether
// this call inserted the row. A unique violation on the folded-address
// index is another worker's insert of the same address: the row is there,
// this call inserted nothing, and it is not an error.
func (s *PostgresStore) insertUnresolvedEmail(ctx context.Context, addr string, stamped bool) (inserted bool, err error) {
	tag, err := s.pool.Exec(ctx, insertUnresolvedEmailSQL, addr, ToolVersion, stamped)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == unresolvedEmailFoldedUniqueIndex {
			return false, nil
		}
		return false, fmt.Errorf("insert the unresolved address: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}
