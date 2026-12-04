// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// runVulnDigest is the operator's vulnerability digest (v0.27.12; two
// sections since 0.29.248, summary/70, 5.4).
//
// The ordinary section is decided by a window of time: findings that
// entered exposure since the last digest, above the severity floor and
// inside the two include knobs. The top section is decided by a record,
// with no clock in it: every finding whose advisory marks a malicious
// package or is listed as exploited is mailed once (planTopSection), and a
// finding the top section mails in this run is not listed again below. A
// flagged finding the top section leaves for a later digest (the mail
// names no more than its limit per section) is listed FIRST below when it
// is also new in the window, above the floor and inside the include knobs;
// one that is not is named only at its turn in the top section.
//
// The window is [the previous run's end, this run's end), and its end is
// the start of the oldest transaction still open in the database
// (0.29.301), or now less a second (the second since 0.29.302)
// (db.DigestWindow; R7-3): a finding is timed by the start of the
// transaction that writes it, and one whose write is open while a run reads
// is left to the next window, not lost between two.
//
// Whether a digest is due, the window and the stored window end are the
// database's (one file per host user until 0.29.248; two serve processes
// on one host, each with its own database, advanced each other's window).
// Two serve processes on ONE database are not made safe by this: both read
// "due" and both mail (review round 1, D4; the file had the same hole). The stored window end advances
// after every evaluated window, quiet ones included, in the transaction
// that writes the record, and not after a failed read or send (a mailer
// skip included): the same window is tried again, and a failed send
// records nothing, so its top-section findings are mailed by the next run.
// The record's deletes are from the same read and are committed whatever
// the send does.
func (s *Scheduler) runVulnDigest(ctx context.Context) {
	if s.digestMailer == nil || s.cfg.Mail == nil || s.cfg.Mail.OperatorEmail == "" {
		return
	}
	since, end, readAt, due, err := s.store.DigestWindow(ctx, s.cfg.Mail.VulnDigestInterval(), vulnDigestCheckEvery)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		}
		s.logger.Warn("vuln digest: could not read whether a digest is due", "error", err)
		return
	}
	if !due {
		return
	}
	// The pin of a failed window and the run's record are written under a
	// context a shutdown does not cancel: the mail may already have gone.
	detached := context.WithoutCancel(ctx)
	// A failed read or send before any digest was ever sent pins the
	// window at since: without it each later tick would open the window
	// one interval back from its own now and drop the oldest findings.
	hold := func() {
		if herr := s.store.HoldDigestWindow(detached, since); herr != nil {
			s.logger.Warn("vuln digest: could not pin the retry window", "error", herr)
		}
	}
	top, err := s.store.GetDigestTopState(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		s.logger.Warn("vuln digest: query failed", "error", err)
		hold()
		return
	}
	plan := planTopSection(top, s.digestMailer.ItemLimit())
	items, err := s.store.GetNewVulnerabilityFindings(ctx, since, end,
		s.cfg.Mail.VulnDigestMinSeverityOrDefault(), s.cfg.Mail.VulnDigestIncludeTransitive,
		s.cfg.Mail.VulnDigestIncludeDev)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		s.logger.Warn("vuln digest: query failed", "error", err)
		hold()
		return
	}
	// A finding this run's top section mails is not listed again below.
	mailed := make([]db.VulnDigestItem, 0, len(plan.mail))
	inTop := topSectionItems(top.Admitted, plan.commit.Mailed)
	for _, f := range plan.mail {
		mailed = append(mailed, f.VulnDigestItem)
	}
	ordinary := items[:0:0]
	for _, it := range items {
		if !inTop[digestItemKey(it)] {
			ordinary = append(ordinary, it)
		}
	}
	// A flagged finding that waits for a later digest's top section is
	// named first below, when it is new in this window (0.29.277).
	ordinary = waitingFirst(ordinary, topSectionItems(top.Admitted, plan.waiting))
	if plan.commit.Baseline && len(plan.commit.Recorded) > 0 {
		s.logger.Info("vuln digest: the findings already flagged as malicious or known exploited were recorded and are not mailed; from now on each newly flagged finding is mailed once",
			"recorded", len(plan.commit.Recorded))
	}
	if len(mailed) > 0 || len(ordinary) > 0 {
		if err := s.digestMailer.SendVulnerabilityDigest(s.cfg.Mail.OperatorEmail, since, mailed, ordinary, plan.deferred); err != nil {
			// Nothing was delivered (a mailer skip is a failure here
			// too): the window is tried again, nothing is recorded, and
			// only the record's deletes are written.
			s.logger.Warn("vuln digest: send failed — window will retry", "error", err,
				"findings", len(ordinary), "malicious_or_exploited", len(mailed))
			hold()
			if len(plan.commit.Delete) > 0 {
				if cerr := s.store.CommitDigestRun(detached, db.DigestCommit{Delete: plan.commit.Delete}); cerr != nil {
					s.logger.Warn("vuln digest: could not delete the records of findings no longer flagged", "error", cerr)
				}
			}
			return
		}
		s.logger.Info("vuln digest sent", "to", platform.RedactEmail(s.cfg.Mail.OperatorEmail),
			"findings", len(ordinary), "malicious_or_exploited", len(mailed), "window_since", since, "window_end", end)
		if plan.deferred > 0 {
			s.logger.Info("vuln digest: more malicious or known-exploited findings are new than one digest names; the mail says how many wait, and the next digests name them, longest detected first",
				"named_now", len(mailed), "left_for_the_next_digests", plan.deferred)
		}
	}
	commit := plan.commit
	// The run's clock is its read's (R2D-1): the next digest is due an
	// interval after this read, as the checks that decide it are.
	commit.Sent, commit.End, commit.RunAt = true, end, readAt
	// The mail has gone: the record must be written even on a shutdown,
	// or the next run mails the same findings again.
	if err := s.store.CommitDigestRun(detached, commit); err != nil {
		s.logger.Warn("vuln digest: the run's record could not be written; its window and its malicious or known-exploited findings are mailed again by the next run", "error", err)
		return
	}
	if !plan.commit.Baseline && plan.heldForFirstLoad > 0 {
		// After the commit, so "were recorded" is true (review round 4).
		// The count is this run's NEW records: a catalogue that adds
		// facts and never completes a load (an EUVD walk that keeps
		// failing part-way) has its findings recorded, not mailed, and
		// each is said once, in the run that records it.
		s.logger.Info("vuln digest: findings flagged only by a catalogue with no completed load were newly recorded and are not mailed (a catalogue's first load is never mailed as a backlog); `aveloxis advisory-sources` shows each catalogue's last load",
			"recorded", plan.heldForFirstLoad)
	}
	// The file releases before 0.29.248 keep their last-sent time in is
	// still written after every recorded run (summary/70, 5.10; review
	// round 1 restored it: 0.29.248 had stopped). The database is what
	// this binary reads. The file is for an OLDER binary started after a
	// rollback, which reads only the file and would otherwise mail again
	// everything since the upgrade.
	if path := s.digestStampFile(); path != "" {
		// The owner file says whose time the stamp is: this database's.
		// With the name unknown it is removed, so no start takes the
		// stamp for its own.
		owner, oerr := s.store.DigestStampOwner(detached)
		if oerr != nil {
			owner = ""
		}
		// The window's end, which is what an older binary's "since" means
		// (it reads after it, to the second; this release starts AT it).
		if err := writeDigestStamp(path, end, owner); err != nil {
			s.logger.Warn("vuln digest: its stamp file could not be written. Nothing is wrong for this release, which keeps the time in the database; a release before 0.29.248 started after a rollback would mail again from the file's older time",
				"path", path, "error", err)
		}
	}
}

// digestStampFile is the path of the stamp file of releases before
// 0.29.248: the configured one, else vuln-digest-last in the user's
// .aveloxis directory; "" when there is no home directory to put it in.
func (s *Scheduler) digestStampFile() string {
	if s.digestStampPath != "" {
		return s.digestStampPath
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".aveloxis", "vuln-digest-last")
}

// writeDigestStamp writes the last-sent time in the form every release
// since v0.27.12 reads: Unix seconds, as text.
//
// Beside it goes the owner file (0.29.266): the name of the database the
// time belongs to (db.DigestStampOwner). The owner is written FIRST, so a
// stamp is never beside the owner of an earlier one; with no owner known
// the owner file is removed.
func writeDigestStamp(path string, t time.Time, owner string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	if owner == "" {
		if err := os.Remove(digestStampOwnerFile(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else if err := os.WriteFile(digestStampOwnerFile(path), []byte(owner), 0o644); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(strconv.FormatInt(t.Unix(), 10)), 0o644)
}

// digestStampOwnerFile is the owner file of a stamp file.
func digestStampOwnerFile(path string) string { return path + ".owner" }

// digestItemKey identifies a finding across the two sections of one run.
func digestItemKey(it db.VulnDigestItem) string {
	return strconv.FormatInt(it.RepoID, 10) + "|" + it.VulnID + "|" + it.PackagePurl
}

// readDigestStamp returns the last digest time from the host file of
// releases before 0.29.248, or zero when it is absent, unreadable or
// garbled. It is read at every start: to seed a database that has no
// last-sent time, and to advance one when the file is newer AND the owner
// file names this database (seedDigestState).
func readDigestStamp(path string) time.Time {
	b, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}
	}
	sec, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(sec, 0)
}

// seedDigestState puts the digest's state in the database at a serve
// start on 0.29.248 or later, whether or not the digest is configured,
// taking the last-sent time from the earlier releases' file when that is
// readable. A file NEWER than the stored time advances it when the owner
// file names this database: an older binary ran after a rollback, mailed,
// and wrote the file. It also removes the mark of any source with no
// recorded load. With no file the row holds no last-sent time, and
// the first ordinary run keeps the rule of one interval back, however long
// after this the digest is switched on.
func (s *Scheduler) seedDigestState(ctx context.Context) {
	path := s.digestStampFile()
	var fromFile *time.Time
	advance := false
	if path != "" {
		if at := readDigestStamp(path); !at.IsZero() {
			fromFile = &at
		}
	}
	if fromFile != nil {
		// Whose time is it? The stamp file is one per host user. With no
		// owner file it is from a release before 0.29.266 and only seeds
		// a database that has no row (what 0.29.248 did). With one, it
		// is taken only when it names THIS database, and then it may
		// also advance the stored time (the rollback case).
		switch named, err := os.ReadFile(digestStampOwnerFile(path)); {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			s.logger.Warn("vuln digest: the stamp file's owner file could not be read, so the stamp file is not used at this start", "path", digestStampOwnerFile(path), "error", err)
			fromFile = nil
		default:
			owner, oerr := s.store.DigestStampOwner(ctx)
			if oerr != nil && errors.Is(oerr, context.Canceled) {
				return // shutdown, not a failure
			}
			if oerr != nil || owner == "" {
				s.logger.Warn("vuln digest: this database could not be named, so the stamp file is not used at this start; this database keeps its own last-sent time", "path", path, "error", oerr)
				fromFile = nil
			} else if strings.TrimSpace(string(named)) != owner {
				// Another database's serve wrote it (or this database
				// cannot be named): its time says nothing about this one.
				s.logger.Info("vuln digest: the stamp file was written for another database and is not used; this database keeps its own last-sent time", "path", path)
				fromFile = nil
			} else {
				advance = true
			}
		}
	}
	if err := s.store.SeedDigestState(ctx, fromFile, advance); err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		}
		s.logger.Warn("vuln digest: its state could not be prepared at this start (the error says which step); the next start tries again, and a digest run creates the row without the earlier file's time", "error", err)
	}
}

// vulnDigestReady decides whether Run starts the digest ticker. It returns
// false and no error when the digest is simply not configured (no mailer
// injected, or no operator_email), and false with the reason when it is
// configured but could never deliver — a disabled mailer or an
// operator_email that is not one deliverable address. Before v0.29.29 that
// case logged "operator vulnerability digest enabled" and then ran the
// findings query every hour without sending. The mailer is built once at
// startup, so a fixed config takes effect on restart.
func (s *Scheduler) vulnDigestReady() (bool, error) {
	if !(s.digestMailer != nil && s.cfg.Mail != nil && s.cfg.Mail.OperatorEmail != "") {
		return false, nil
	}
	if err := s.digestMailer.Deliverable(s.cfg.Mail.OperatorEmail); err != nil {
		return false, err
	}
	return true, nil
}

// vulnDigestCheckEvery is how often serve checks whether a digest is due.
// The interval is whole hours (mail.vuln_digest_interval_hours), so a check
// falls on every interval; db.DigestWindow takes the period, and a digest is
// due half a check before a whole interval has passed (0.29.303), so a
// check whose read is a moment quicker than the last digest's does not wait
// a whole check (R2D-1).
const vulnDigestCheckEvery = time.Hour

// startVulnDigest starts the hourly digest check when vulnDigestReady allows
// it, and says so in the log either way: ERROR once when a configured digest
// could never be delivered, INFO when it starts, nothing when it is not
// configured. It returns the tick channel (nil = disabled) and the stop
// function Run defers.
func (s *Scheduler) startVulnDigest() (<-chan time.Time, func()) {
	ready, err := s.vulnDigestReady()
	if err != nil {
		s.logger.Error("operator vulnerability digest NOT started: no digest could be delivered — fix the mail block or mail.operator_email, then restart serve",
			"operator_email", platform.RedactEmail(s.cfg.Mail.OperatorEmail), "error", err)
	}
	if !ready {
		return nil, func() {}
	}
	ticker := time.NewTicker(vulnDigestCheckEvery)
	s.logger.Info("operator vulnerability digest enabled",
		"operator_email", platform.RedactEmail(s.cfg.Mail.OperatorEmail),
		"min_severity", s.cfg.Mail.VulnDigestMinSeverityOrDefault(),
		"interval", s.cfg.Mail.VulnDigestInterval())
	return ticker.C, ticker.Stop
}
