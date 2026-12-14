// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/mailer"
)

// The two callers that REPORT delivery must see a skip as a failure: the
// digest (through this adapter) must not advance its window, and
// `aveloxis test-mail` must not print success or exit 0. Round-3 review of
// v0.29.28: both survived a mutation that turned the skip back into nil.

func TestDigestMailerAdapterReportsSkips(t *testing.T) {
	items := []db.VulnDigestItem{{RepoOwner: "o", RepoName: "r", VulnID: "GHSA-1", Severity: "CRITICAL", PackagePurl: "pkg:npm/x@1", Summary: "s"}}
	disabled := digestMailerAdapter{mailer.New(mailer.Config{}, nil)}
	if err := disabled.SendVulnerabilityDigest("ops@example.com", time.Now(), nil, items, 0); !mailer.IsSkip(err) {
		t.Errorf("adapter over a disabled mailer = %v, want a skip error", err)
	}
	if err := disabled.Deliverable("ops@example.com"); err == nil {
		t.Error("a disabled mailer must not report the operator address deliverable")
	}
	configured := digestMailerAdapter{mailer.New(mailer.Config{GmailUser: "ops@example.com", GmailAppPassword: "abcdefghijklmnop"}, nil)}
	// ErrRecipientSkipped, not just any skip: ErrNotConfigured here would
	// mean the adapter lost the configured mailer.
	if err := configured.SendVulnerabilityDigest("sec@example.com, ops@example.com", time.Now(), nil, items, 0); !errors.Is(err, mailer.ErrRecipientSkipped) {
		t.Errorf("adapter with a list-valued operator_email = %v, want ErrRecipientSkipped (no SMTP attempt)", err)
	}
	if err := configured.Deliverable("sec@example.com, ops@example.com"); !errors.Is(err, mailer.ErrRecipientSkipped) {
		t.Errorf("a list-valued operator_email: Deliverable = %v, want ErrRecipientSkipped", err)
	}
}

func TestTestMailReportsWhatItDidNotSend(t *testing.T) {
	run := func(t *testing.T, cfgJSON, recipient string) error {
		t.Helper()
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(cfgJSON), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := testMailCmd(&path)
		cmd.SetArgs([]string{recipient})
		cmd.SilenceUsage = true
		cmd.SilenceErrors = true
		return cmd.Execute()
	}
	// Neither case can reach SMTP: the disabled mailer and the recipient
	// parse both refuse before a connection.
	if err := run(t, `{"mail": {}}`, "ops@example.com"); !mailer.IsSkip(err) {
		t.Errorf("test-mail with an empty mail block = %v, want a skip error", err)
	}
	// ErrRecipientSkipped, not just any skip: it proves test-mail loaded the
	// --config file (round-9 review: test-mail ignoring --config passed,
	// because its defaults disable the mailer and that is a skip too).
	valid := `{"mail": {"gmail_user": "ops@example.com", "gmail_app_password": "abcdefghijklmnop"}}`
	if err := run(t, valid, "sec@example.com, ops@example.com"); !errors.Is(err, mailer.ErrRecipientSkipped) {
		t.Errorf("test-mail with a list recipient = %v, want ErrRecipientSkipped", err)
	}
}

// The store's digest item and the mailer's are two types, joined by one
// copy (digestMailItems). A field left out of the copy compiles and passes
// both sides' own tests. Every field the mailer's item has is set to a
// distinct value on the store's item, by name, and must arrive.
func TestDigestAdapterCarriesEveryField(t *testing.T) {
	var src db.VulnDigestItem
	sv := reflect.ValueOf(&src).Elem()
	mt := reflect.TypeOf(mailer.VulnDigestItem{})
	for i := 0; i < mt.NumField(); i++ {
		name := mt.Field(i).Name
		f := sv.FieldByName(name)
		if !f.IsValid() {
			t.Fatalf("the mailer's digest item has %s and the store's has not: the copy cannot fill it", name)
		}
		switch f.Kind() {
		case reflect.String:
			f.SetString("value of " + name)
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Slice:
			f.Set(reflect.ValueOf([]string{"value of " + name}))
		default:
			t.Fatalf("field %s has kind %s, which this test does not set: extend it", name, f.Kind())
		}
	}
	got := digestMailItems([]db.VulnDigestItem{src})
	if len(got) != 1 {
		t.Fatalf("%d items copied, want 1", len(got))
	}
	gv := reflect.ValueOf(got[0])
	for i := 0; i < mt.NumField(); i++ {
		name := mt.Field(i).Name
		if !reflect.DeepEqual(gv.Field(i).Interface(), sv.FieldByName(name).Interface()) {
			t.Errorf("the copy lost %s: %v, want %v", name, gv.Field(i).Interface(), sv.FieldByName(name).Interface())
		}
	}
	if mt.NumField() < 11 {
		t.Errorf("the mailer's digest item has %d fields; it had 11 when the top section was added", mt.NumField())
	}
}

// The digest's planner is given the mailer's own item cap, through the
// adapter (review round 3: nothing held the wiring, and a planner given 0
// records every flagged finding past the cap as mailed without naming it).
func TestTheDigestAdapterHandsThePlannerTheMailersItemCap(t *testing.T) {
	a := digestMailerAdapter{mailer.New(mailer.Config{}, nil)}
	if got := a.ItemLimit(); got != mailer.DigestBodyMaxItems || got <= 0 {
		t.Errorf("the adapter's item limit is %d, want the mailer's cap %d", got, mailer.DigestBodyMaxItems)
	}
}
