// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/mailer"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestVulnDigestTickerGating pins the run-loop wiring: the ticker is
// created only when vulnDigestReady says so (its decision is tested
// behaviorally in TestVulnDigestReady), and the select loop routes the
// tick through safego to runVulnDigest.
func TestVulnDigestTickerGating(t *testing.T) {
	src, err := os.ReadFile("scheduler.go")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	if !strings.Contains(s, "vulnDigestC, stopVulnDigest := s.startVulnDigest()") || !strings.Contains(s, "defer stopVulnDigest()") {
		t.Error("Run must take the digest tick channel from startVulnDigest (tested in TestStartVulnDigest) and stop it on return")
	}
	if !strings.Contains(s, "case <-vulnDigestC:") {
		t.Error("run loop must consume the digest ticker channel")
	}
	// v0.29.58 review round 5: the digest joins the single-flight set
	// (singleFlight spawns under safego and refuses to stack a second run
	// over a long first one).
	if !strings.Contains(s, `s.singleFlight(&s.vulnDigestActive, "vuln-digest"`) {
		t.Error("digest pass must run under singleFlight (safego + one run at a time) like the other ticker-fired background passes")
	}
}

type recordingDigestMailer struct {
	calls      int
	since      time.Time
	top        []db.VulnDigestItem
	items      []db.VulnDigestItem
	err        error
	deliverErr error
	limit      int
	waiting    int
	// clock, when set, is read at each send into sentAt: the database's
	// clock (TestRunVulnDigestEndToEnd), against which the run's stored
	// clock is checked.
	clock  func() time.Time
	sentAt time.Time
}

func (r *recordingDigestMailer) ItemLimit() int { return r.limit }

func (r *recordingDigestMailer) Deliverable(string) error { return r.deliverErr }

func (r *recordingDigestMailer) SendVulnerabilityDigest(to string, since time.Time, top, items []db.VulnDigestItem, topWaiting int) error {
	r.waiting = topWaiting
	if r.clock != nil {
		r.sentAt = r.clock()
	}
	r.calls++
	r.since = since
	r.top, r.items = top, items
	return r.err
}

// TestVulnDigestReady: the ticker starts only when a digest could ever be
// delivered. A disabled mailer or an undeliverable operator_email used to
// log "operator vulnerability digest enabled" and then query every hour
// without sending (round-3 review of v0.29.28).
func TestVulnDigestReady(t *testing.T) {
	mail := &config.MailConfig{OperatorEmail: "ops@example.com"}
	for _, tc := range []struct {
		name    string
		mailer  DigestMailer
		mail    *config.MailConfig
		wantOK  bool
		wantErr bool // a deliverability error the caller logs at ERROR
	}{
		{name: "no mailer injected", mail: mail},
		{name: "no mail block", mailer: &recordingDigestMailer{}},
		{name: "no operator_email", mailer: &recordingDigestMailer{}, mail: &config.MailConfig{}},
		{name: "deliverable", mailer: &recordingDigestMailer{}, mail: mail, wantOK: true},
		{name: "mailer disabled", mailer: &recordingDigestMailer{deliverErr: mailer.ErrNotConfigured}, mail: mail, wantErr: true},
		{name: "undeliverable operator_email", mailer: &recordingDigestMailer{deliverErr: mailer.ErrRecipientSkipped}, mail: mail, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Scheduler{cfg: Config{Mail: tc.mail}, digestMailer: tc.mailer}
			ok, err := s.vulnDigestReady()
			if ok != tc.wantOK || (err != nil) != tc.wantErr {
				t.Errorf("vulnDigestReady() = %v, %v; want ok=%v err=%v", ok, err, tc.wantOK, tc.wantErr)
			}
		})
	}
}

// TestStartVulnDigest: the startup decision and what it logs — the ERROR
// configuration.md promises when a configured digest could never be
// delivered, INFO when it starts, and nothing when it is not configured.
func TestStartVulnDigest(t *testing.T) {
	mail := &config.MailConfig{OperatorEmail: "ops@example.com"}
	for _, tc := range []struct {
		name     string
		mailer   DigestMailer
		mail     *config.MailConfig
		wantTick bool
		wantLog  string
		noLog    string
	}{
		{name: "deliverable", mailer: &recordingDigestMailer{}, mail: mail, wantTick: true, wantLog: "level=INFO msg=\"operator vulnerability digest enabled\""},
		{name: "undeliverable", mailer: &recordingDigestMailer{deliverErr: mailer.ErrNotConfigured}, mail: mail,
			wantLog: "level=ERROR msg=\"operator vulnerability digest NOT started", noLog: "digest enabled"},
		{name: "not configured", mailer: &recordingDigestMailer{}, mail: &config.MailConfig{}, noLog: "digest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			s := &Scheduler{logger: slog.New(slog.NewTextHandler(&logs, nil)), cfg: Config{Mail: tc.mail}, digestMailer: tc.mailer}
			c, stop := s.startVulnDigest()
			defer stop()
			if (c != nil) != tc.wantTick {
				t.Errorf("tick channel present = %v, want %v", c != nil, tc.wantTick)
			}
			if tc.wantLog != "" && !strings.Contains(logs.String(), tc.wantLog) {
				t.Errorf("log lacks %q:\n%s", tc.wantLog, logs.String())
			}
			if tc.noLog != "" && strings.Contains(logs.String(), tc.noLog) {
				t.Errorf("log has %q:\n%s", tc.noLog, logs.String())
			}
		})
	}
}

// R2D-1 (review round 2 of 0.29.301/302): the due decision is told the
// period the digest is checked on (db.DigestWindow puts the boundary half a
// check before the interval: TestDigestDueIsHalfACheckEitherSideOfTheInterval
// drives it), and it must be the ticker's own period: told none, a check a
// moment quicker than the last digest's waits a whole hour more; told a
// longer one, a digest comes early. One constant feeds both, and the run
// hands back the clock its window was read at.
func TestTheDigestIsCheckedOnThePeriodItsDueDecisionIsTold(t *testing.T) {
	run := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) runVulnDigest("))
	if n := strings.Count(run, "s.store.DigestWindow(ctx, s.cfg.Mail.VulnDigestInterval(), vulnDigestCheckEvery)"); n != 1 {
		t.Errorf("runVulnDigest reads its window %d times with the ticker's period; want once", n)
	}
	if n := strings.Count(run, "commit.Sent, commit.End, commit.RunAt = true, end, readAt"); n != 1 {
		t.Errorf("runVulnDigest commits the clock its window was read at %d times; want once", n)
	}
	start := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) startVulnDigest("))
	if n := strings.Count(start, "time.NewTicker(vulnDigestCheckEvery)"); n != 1 {
		t.Errorf("startVulnDigest makes its ticker of vulnDigestCheckEvery %d times; want once", n)
	}
	if vulnDigestCheckEvery != time.Hour {
		t.Errorf("the digest is checked every %v; the docs (configuration.md, upgrading.md) say hourly, and half a check early", vulnDigestCheckEvery)
	}
}
