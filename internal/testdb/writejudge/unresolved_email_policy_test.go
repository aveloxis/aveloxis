// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package writejudge

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest/sqlscan"
)

// The policy of unresolved_commit_emails.last_tried_at (0.30.5), held
// against planted writers. The stamp says when the deployment's one GitHub
// API last answered "no account" for an address; its one writer keeps the
// stored time or stamps the server's now. The registered policy
// (KeepCarryOrNow) refuses a second writer that assigns anything but a CASE
// of the stored value, a handed-in value and NOW(): a plain expression, an
// interval moved back, NULL, another row's value. It does NOT refuse every
// writer that moves the stamp back: a CASE that takes a handed-in time is
// its shape, and passes (shown below, so that nobody reads more into the
// registration than it holds). The migrate's dedup is excused only as the
// one statement its Exception pins.

// unresolvedStampVerdict judges one planted statement with the store's
// policies and, when asked, its Exceptions: the kinds of violation it
// drew, "unparsed" when the reader did not read it, "" when it passed.
func unresolvedStampVerdict(sql, file, decl string, exceptions []sqlscan.Exception) string {
	cat := sqlscan.NewCatalog()
	for _, p := range Policies {
		cat.Table(p.Table)
	}
	rep := sqlscan.CheckIn(cat, []sqlscan.Stmt{{File: file, Decl: decl, SQL: sql}}, Policies, exceptions)
	var kinds []string
	if len(rep.Unparsed) > 0 {
		kinds = append(kinds, "unparsed")
	}
	for _, v := range rep.Violations {
		if v.Table == "aveloxis_data.unresolved_commit_emails" && v.Column == "last_tried_at" {
			kinds = append(kinds, v.Kind)
		}
	}
	return strings.Join(kinds, "+")
}

// unresolvedDedupException is the one Exception registered for the column.
func unresolvedDedupException(t *testing.T) sqlscan.Exception {
	t.Helper()
	var found []sqlscan.Exception
	for _, ex := range Exceptions {
		if ex.Table == "aveloxis_data.unresolved_commit_emails" && ex.Column == "last_tried_at" {
			found = append(found, ex)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d Exceptions for unresolved_commit_emails.last_tried_at, want the migrate's dedup alone", len(found))
	}
	return found[0]
}

func TestUnresolvedEmailStampPolicyIsRegistered(t *testing.T) {
	n := 0
	for _, p := range Policies {
		if p.Table == "aveloxis_data.unresolved_commit_emails" && p.Column == "last_tried_at" {
			n++
			if p.Policy != sqlscan.KeepCarryOrNow {
				t.Errorf("last_tried_at is registered as %s, want KeepCarryOrNow (keep the stored time or stamp now)", p.Policy)
			}
		}
	}
	if n != 1 {
		t.Fatalf("%d policies for unresolved_commit_emails.last_tried_at, want one", n)
	}
}

// TestUnresolvedEmailStampPolicyRefusesWhatItCanRead: the planted second
// writers the policy refuses, and the ones it accepts although they can
// move the stamp back. The second list is the policy's limit, stated: such
// a writer is caught by review and by a behavioural test of its own, not
// here.
func TestUnresolvedEmailStampPolicyRefusesWhatItCanRead(t *testing.T) {
	const where = ` WHERE lower(email) = lower($1)`
	const update = `UPDATE aveloxis_data.unresolved_commit_emails SET last_tried_at = `
	for _, tc := range []struct{ name, sql, want string }{
		// The store's own form: keep, or stamp now.
		{"the store's stamp", update + `CASE WHEN last_tried_at IS NULL OR last_tried_at < NOW() THEN NOW() ELSE last_tried_at END` + where, ""},
		// Planted second writers.
		{"backwards by an interval", update + `last_tried_at - INTERVAL '30 days'` + where, sqlscan.KindAssign},
		{"a time in the past", update + `NOW() - INTERVAL '31 days'` + where, sqlscan.KindAssign},
		{"cleared", update + `NULL` + where, sqlscan.KindAssign},
		{"a handed-in time, bare", update + `$2` + where, sqlscan.KindAssign},
		{"the older of two", update + `LEAST(last_tried_at, $2)` + where, sqlscan.KindAssign},
		{"a plain now, whatever is stored", update + `NOW()` + where, sqlscan.KindAssign},
		{"another row's stamp", `UPDATE aveloxis_data.unresolved_commit_emails u SET last_tried_at = o.last_tried_at
			FROM aveloxis_data.unresolved_commit_emails o WHERE o.email_unresolved_id = $1 AND u.email_unresolved_id = $2`, sqlscan.KindAssign},
		{"a CASE that can clear it", update + `CASE WHEN $2 THEN NULL ELSE last_tried_at END` + where, sqlscan.KindAssign},
		// A statement that does not write the column is not this policy's.
		{"another column", `UPDATE aveloxis_data.unresolved_commit_emails SET name = $2` + where, ""},
		// NOT refused, and each can move a stamp back: the policy's shape
		// allows a handed-in value in a CASE and does not judge conditions.
		{"ACCEPTED: any handed-in time through a CASE", update + `CASE WHEN TRUE THEN $2 ELSE last_tried_at END` + where, ""},
		{"ACCEPTED: the older of the stored and a handed-in time", update + `CASE WHEN last_tried_at > $2 THEN $2 ELSE last_tried_at END` + where, ""},
	} {
		if got := unresolvedStampVerdict(tc.sql, "internal/db/planted.go", "PostgresStore.Planted", nil); got != tc.want {
			t.Errorf("%s: verdict %q, want %q\n%s", tc.name, got, tc.want, tc.sql)
		}
	}
}

func TestUnresolvedEmailDedupIsExcusedOnlyAsPinned(t *testing.T) {
	ex := unresolvedDedupException(t)
	if ex.Decl != "ensureUnresolvedEmailFoldedUnique" || ex.File == "" {
		t.Fatalf("the Exception names %q (%s), want the migrate's dedup step and its file", ex.Decl, ex.File)
	}
	// As pinned, where it stands: excused.
	if got := unresolvedStampVerdict(ex.Statement, ex.File, ex.Decl, []sqlscan.Exception{ex}); got != "" {
		t.Errorf("the pinned statement in its own declaration: verdict %q, want it excused", got)
	}
	// Unexcused it is a violation: the Exception is what lets it through.
	if got := unresolvedStampVerdict(ex.Statement, ex.File, ex.Decl, nil); got != sqlscan.KindAssign {
		t.Errorf("the dedup without its Exception: verdict %q, want %q", got, sqlscan.KindAssign)
	}
	// The same statement in another function, or changed, is not excused.
	if got := unresolvedStampVerdict(ex.Statement, ex.File, "someOtherStep", []sqlscan.Exception{ex}); got != sqlscan.KindAssign {
		t.Errorf("the pinned statement in another declaration: verdict %q, want %q", got, sqlscan.KindAssign)
	}
	for name, edit := range map[string][2]string{
		"without the more-than-one-row restriction": {"HAVING count(*) > 1", ""},
		"taking the oldest stamp":                   {"max(last_tried_at)", "min(last_tried_at)"},
		"without the keep-id match":                 {"WHERE kept.email_unresolved_id = grp.keep_id", "WHERE TRUE"},
	} {
		changed := strings.Replace(ex.Statement, edit[0], edit[1], 1)
		if changed == ex.Statement {
			t.Fatalf("%s: the edit did not apply; the pinned statement no longer holds %q", name, edit[0])
		}
		if got := unresolvedStampVerdict(changed, ex.File, ex.Decl, []sqlscan.Exception{ex}); got != sqlscan.KindAssign {
			t.Errorf("%s: verdict %q, want %q (a changed statement is another statement)", name, got, sqlscan.KindAssign)
		}
	}
}
