// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package mailer

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Zero items must send nothing at all, even on a disabled mailer.
func TestSendVulnerabilityDigestZeroItemsIsNoop(t *testing.T) {
	m := New(Config{}, nil)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), nil, nil, 0); err != nil {
		t.Fatalf("zero items must be a silent no-op, got %v", err)
	}
}

func TestSendVulnerabilityDigestFormatsAndCaps(t *testing.T) {
	// 60 items exercises the 50-item body cap; 150-rune summaries the
	// 100-rune summary cut. captureMailer records the composed message
	// through the sendMail hook, so nothing dials SMTP.
	items := make([]VulnDigestItem, 60)
	for i := range items {
		items[i] = VulnDigestItem{
			RepoOwner: "apache", RepoName: "airflow",
			VulnID: fmt.Sprintf("GHSA-%04d", i), Severity: "CRITICAL",
			PackagePurl: "pkg:pypi/x@1.0", Summary: strings.Repeat("s", 150),
		}
	}
	m, sent, _ := captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), nil, items, 0); err != nil {
		t.Fatalf("SendVulnerabilityDigest = %v", err)
	}
	if len(*sent) != 1 {
		t.Fatalf("delivered %d messages, want 1", len(*sent))
	}
	msg, body := readSent(t, (*sent)[0])
	if got := msg.Header.Get("Subject"); !strings.Contains(got, "60 new vulnerability finding(s) (60 critical)") {
		t.Errorf("Subject = %q, want the total and critical counts", got)
	}
	if n := strings.Count(body, "GHSA-"); n != DigestBodyMaxItems {
		t.Errorf("body lists %d findings, want exactly %d", n, DigestBodyMaxItems)
	}
	if !strings.Contains(body, "GHSA-0049") || strings.Contains(body, "GHSA-0050") {
		t.Error("the body must list the first 50 findings in order and no more")
	}
	if !strings.Contains(body, "…and 10 more finding(s) not itemized here.") {
		t.Errorf("the body must state the findings it did not list:\n%s", body)
	}
	if !strings.Contains(body, strings.Repeat("s", 100)+"…") || strings.Contains(body, strings.Repeat("s", 101)) {
		t.Error("summaries must be cut to 100 runes with an ellipsis")
	}
	if DigestBodyMaxItems != 50 {
		t.Errorf("DigestBodyMaxItems changed (%d) — update configuration.md's documented cap", DigestBodyMaxItems)
	}
}

// TestSendVulnerabilityDigestAtAndUnderTheCap: the "…and N more" line
// appears only past the cap, and items keep the caller's order (round-6
// review: `>=` in place of `>` and a reversed listing both passed).
func TestSendVulnerabilityDigestAtAndUnderTheCap(t *testing.T) {
	for _, n := range []int{1, 10, DigestBodyMaxItems, DigestBodyMaxItems + 1} {
		items := make([]VulnDigestItem, n)
		for i := range items {
			sev := "HIGH"
			if i%3 == 0 {
				sev = "CRITICAL"
			}
			items[i] = VulnDigestItem{RepoOwner: "o", RepoName: "r", VulnID: fmt.Sprintf("GHSA-%04d", i), Severity: sev, PackagePurl: "pkg:npm/x@1", Summary: "s"}
		}
		m, sent, _ := captureMailer(t)
		if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), nil, items, 0); err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		_, body := readSent(t, (*sent)[0])
		more := strings.Contains(body, "more finding(s) not itemized")
		if more != (n > DigestBodyMaxItems) {
			t.Errorf("n=%d: \"more\" line present = %v, want %v", n, more, n > DigestBodyMaxItems)
		}
		last := -1
		for i := 0; i < n && i < DigestBodyMaxItems; i++ {
			at := strings.Index(body, fmt.Sprintf("GHSA-%04d", i))
			if at <= last {
				t.Errorf("n=%d: GHSA-%04d is out of the caller's order", n, i)
				break
			}
			last = at
		}
	}
}

// The top section (0.29.248): written first, with its own counts in its
// heading and in the subject, the lists behind "known exploited" named,
// a dependency with no determined version worded as such, and the item
// cap taken by it first.
func TestSendVulnerabilityDigestTopSection(t *testing.T) {
	top := []VulnDigestItem{
		{RepoOwner: "o", RepoName: "evil-user", VulnID: "MAL-2026-1", Severity: "UNKNOWN", PackagePurl: "pkg:npm/evil@1.0.0",
			Summary: "malicious code", Class: "exposure", Tier: "malware", Malicious: true},
		{RepoOwner: "o", RepoName: "both", VulnID: "MAL-2026-2", PackagePurl: "pkg:npm/both", Summary: "s",
			Class: "version_not_determined", Malicious: true, Exploited: true, ExploitedSources: []string{"kev"}},
		{RepoOwner: "o", RepoName: "listed", VulnID: "GHSA-kev", Severity: "LOW", PackagePurl: "pkg:npm/lib@1.0.0", Summary: "s",
			Class: "exposure", Tier: "exploited", Exploited: true, ExploitedSources: []string{"euvd", "kev"}},
	}
	items := []VulnDigestItem{{RepoOwner: "o", RepoName: "plain", VulnID: "GHSA-new", Severity: "CRITICAL", PackagePurl: "pkg:npm/x@1", Summary: "s"}}
	m, sent, _ := captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), top, items, 0); err != nil {
		t.Fatal(err)
	}
	msg := digestText(t, sent)
	for _, want := range []string{
		"2 malicious-package, 2 known-exploited finding(s); 1 other new (1 critical)",
		"Malicious packages and known-exploited advisories (2 malicious, 2 known exploited):",
		"MALICIOUS PACKAGE  o/evil-user",
		"MALICIOUS PACKAGE, KNOWN EXPLOITED (kev) [version not determined: the dependency declares no version]  o/both",
		"KNOWN EXPLOITED (euvd, kev)  o/listed",
		"New vulnerability findings detected since",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("the digest lacks %q:\n%s", want, msg)
		}
	}
	if strings.Index(msg, "MAL-2026-1") > strings.Index(msg, "GHSA-new") {
		t.Error("the top section is not written before the ordinary one")
	}
	// A top section past the cap: its remainder is stated. The ordinary
	// section has its own budget (0.29.277), so its one item is named.
	many := make([]VulnDigestItem, 60)
	for i := range many {
		many[i] = VulnDigestItem{RepoOwner: "o", RepoName: "r", VulnID: fmt.Sprintf("MAL-%04d", i), Malicious: true, Class: "exposure"}
	}
	m, sent, _ = captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), many, items, 0); err != nil {
		t.Fatal(err)
	}
	msg = digestText(t, sent)
	if !strings.Contains(msg, "60 malicious-package, 0 known-exploited finding(s)") ||
		!strings.Contains(msg, "and 10 more finding(s) of this section not itemized here") ||
		strings.Contains(msg, "more finding(s) not itemized here") || !strings.Contains(msg, "GHSA-new") || strings.Contains(msg, "MAL-0050") {
		t.Errorf("60 flagged findings: the counts are over all of them, the top section is capped at 50 items and the ordinary item is named:\n%s", msg[:min(len(msg), 600)])
	}
	// Findings of the top section that wait for the next digests are
	// counted in the subject and the body (review round 3: the caller
	// hands over no more than the cap, and a mail of 50 read as all).
	m, sent, _ = captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), many[:DigestBodyMaxItems], nil, 1950); err != nil {
		t.Fatal(err)
	}
	if msg = digestText(t, sent); !strings.Contains(msg, "; 1950 more malicious or known-exploited to follow") ||
		!strings.Contains(msg, "and 1950 more of this section are new and are not named in it: one digest names 50 here, and the next digests name the rest.\n") ||
		strings.Contains(msg, "not itemized here") {
		t.Errorf("a top section with 1,950 waiting:\n%s", msg[:min(len(msg), 400)]+"\n...\n"+msg[max(0, len(msg)-500):])
	}
	m, sent, _ = captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), top[:1], nil, 0); err != nil {
		t.Fatal(err)
	}
	if msg = digestText(t, sent); !strings.Contains(msg, "1 malicious-package, 0 known-exploited finding(s)") || strings.Contains(msg, "other new") || strings.Contains(msg, "New vulnerability findings detected since") {
		t.Errorf("a top section alone:\n%s", msg)
	}
}

// digestText is the one message a test sent: its subject, a line break, and
// its body.
func digestText(t *testing.T, sent *[]sentMail) string {
	t.Helper()
	if len(*sent) != 1 {
		t.Fatalf("delivered %d messages, want 1", len(*sent))
	}
	msg, body := readSent(t, (*sent)[0])
	return msg.Header.Get("Subject") + "\n" + body
}

// Each section has its own budget of DigestBodyMaxItems (0.29.277; the
// operator's decision of 2026-11-29). With one budget for the mail, a top
// section of 50 left the ordinary section no line, and a flagged finding
// that waits for a later digest was only counted there: if its flag
// cleared before its turn, no mail ever named it. A flagged finding in the
// ordinary section says what it is flagged as.
func TestSendVulnerabilityDigestOrdinarySectionHasItsOwnBudget(t *testing.T) {
	top := make([]VulnDigestItem, DigestBodyMaxItems)
	for i := range top {
		top[i] = VulnDigestItem{RepoOwner: "o", RepoName: "r", VulnID: fmt.Sprintf("MAL-%04d", i), Malicious: true, Class: "exposure"}
	}
	items := []VulnDigestItem{
		{RepoOwner: "o", RepoName: "waits", VulnID: "MAL-WAITS", Severity: "UNKNOWN", PackagePurl: "pkg:npm/w@1", Summary: "s", Malicious: true, Class: "exposure"},
		{RepoOwner: "o", RepoName: "listed", VulnID: "GHSA-WAITS", Severity: "HIGH", PackagePurl: "pkg:npm/l@1", Summary: "s", Exploited: true, ExploitedSources: []string{"kev"}, Class: "exposure"},
		{RepoOwner: "o", RepoName: "plain", VulnID: "GHSA-PLAIN", Severity: "CRITICAL", PackagePurl: "pkg:npm/x@1", Summary: "s"},
	}
	m, sent, _ := captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), top, items, 2); err != nil {
		t.Fatal(err)
	}
	msg := digestText(t, sent)
	for _, want := range []string{"MAL-0049", "MAL-WAITS", "GHSA-WAITS", "GHSA-PLAIN",
		"UNKNOWN   o/waits\n          MALICIOUS PACKAGE\n",
		"HIGH      o/listed\n          KNOWN EXPLOITED (kev)\n",
		"CRITICAL  o/plain\n          GHSA-PLAIN",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("a full top section and three ordinary findings: the mail lacks %q", want)
		}
	}
	if strings.Contains(msg, "more finding(s) not itemized here") {
		t.Error("the ordinary section named fewer than its three findings")
	}
	// The ordinary section is capped by its own budget.
	many := make([]VulnDigestItem, DigestBodyMaxItems+10)
	for i := range many {
		many[i] = VulnDigestItem{RepoOwner: "o", RepoName: "r", VulnID: fmt.Sprintf("GHSA-%04d", i), Severity: "HIGH"}
	}
	m, sent, _ = captureMailer(t)
	if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), top, many, 0); err != nil {
		t.Fatal(err)
	}
	if msg = digestText(t, sent); !strings.Contains(msg, fmt.Sprintf("GHSA-%04d", DigestBodyMaxItems-1)) ||
		strings.Contains(msg, fmt.Sprintf("GHSA-%04d", DigestBodyMaxItems)) || !strings.Contains(msg, "and 10 more finding(s) not itemized here") {
		t.Errorf("an ordinary section of %d: want %d named and 10 counted", len(many), DigestBodyMaxItems)
	}
}

// The waiting count is stated from ONE finding up (review round 3, R3-1:
// the test held 0 and 1,950 only, so a threshold of 2, or of anything up
// to 1,950, passed): 1, 2 and 7 each appear in the subject and the body
// with the number given.
func TestTheTopSectionsWaitingCountIsStatedFromOne(t *testing.T) {
	top := []VulnDigestItem{{RepoOwner: "o", RepoName: "r", VulnID: "MAL-1", Malicious: true, Class: "exposure"}}
	for _, waiting := range []int{1, 2, 7} {
		m, sent, _ := captureMailer(t)
		if err := m.SendVulnerabilityDigest("ops@example.com", time.Now(), top, nil, waiting); err != nil {
			t.Fatal(err)
		}
		msg := digestText(t, sent)
		subject, _, _ := strings.Cut(msg, "\n")
		if want := fmt.Sprintf("; %d more malicious or known-exploited to follow", waiting); !strings.HasSuffix(subject, want) {
			t.Errorf("%d waiting: subject %q, want it to end %q", waiting, subject, want)
		}
		if want := fmt.Sprintf("and %d more of this section are new and are not named in it: one digest names %d here", waiting, DigestBodyMaxItems); !strings.Contains(msg, want) {
			t.Errorf("%d waiting: the body lacks %q:\n%s", waiting, want, msg)
		}
	}
}
