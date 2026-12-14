// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// An outbound request that fails is reported by the URL that was ASKED
// for, never by the one net/http names (review round 1, A2). After a
// redirect that is the redirect's target, and a download host signs its
// targets in the query string: a refused connection or a timeout on that
// hop put the signature in a log line. Only boundary refusals were
// rewritten; every failure is now.
func TestAFailedRequestIsNamedByTheURLAsked(t *testing.T) {
	const asked = "https://github.com/CVEProject/cvelistV5/releases/download/x/all.zip"
	const target = "https://objects.example.invalid/x?sig=SECRETSIG&token=SECRETTOKEN"
	// A dial failure as net/http reports one: a *net.OpError. (It was a
	// plain text error until review round 2; a cause is now kept in full
	// only when its TYPE is one that does not quote an address.)
	var dial error = &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	for name, c := range map[string]struct {
		err  error
		want []string
		is   error
	}{
		"a dial failure on the redirect hop": {&url.Error{Op: "Get", URL: target, Err: dial}, []string{asked, "connection refused"}, dial},
		"a shutdown":                         {&url.Error{Op: "Get", URL: target, Err: context.Canceled}, []string{asked}, context.Canceled},
		"a boundary refusal":                 {&url.Error{Op: "Get", URL: target, Err: platform.ErrPrivateAddress}, []string{asked}, platform.ErrPrivateAddress},
		"a wrapped url error":                {errors.Join(errors.New("attempt 2"), &url.Error{Op: "Get", URL: target, Err: dial}), []string{asked}, dial},
	} {
		got := requestErrorNamingAsked("registry request", asked, c.err)
		if got == nil {
			t.Fatalf("%s: no error", name)
		}
		text := got.Error()
		if strings.Contains(text, "SECRET") || strings.Contains(text, "objects.example.invalid") {
			t.Errorf("%s: the error names the redirect target: %s", name, text)
		}
		for _, w := range c.want {
			if !strings.Contains(text, w) {
				t.Errorf("%s: the error does not say %q: %s", name, w, text)
			}
		}
		if !errors.Is(got, c.is) {
			t.Errorf("%s: the cause is no longer reachable with errors.Is: %v", name, got)
		}
	}
	// An error with no URL in it is passed on as it is.
	plain := errors.New("decode: unexpected end of input")
	if got := requestErrorNamingAsked("OSV request", asked, plain); got != plain {
		t.Errorf("an error that names no URL was rewritten: %v", got)
	}
	// The asked URL's own credentials never appear.
	if got := requestErrorNamingAsked("OSV request", "https://user:pw@example.invalid/a", &url.Error{Op: "Get", URL: target, Err: dial}); strings.Contains(got.Error(), "pw") {
		t.Errorf("the asked URL's password is in the error: %v", got)
	}
	if requestErrorNamingAsked("OSV request", asked, nil) != nil {
		t.Error("no error became one")
	}
}

// The cause's own text can name the target too: net/http writes a Location
// header it could not parse into it (review round 2). Such a cause keeps
// its identity and loses its text; an ordinary cause keeps both.
func TestAFailedRequestsCauseDoesNotNameAnotherAddress(t *testing.T) {
	leak := errors.New(`failed to parse Location header "https://objects.example.invalid/a%zzb?sig=SECRETSIG": invalid URL escape`)
	err := requestErrorNamingAsked("registry request", "https://asked.example/a",
		&url.Error{Op: "Get", URL: "https://objects.example.invalid/a?sig=SECRETSIG", Err: leak})
	if err == nil || strings.Contains(err.Error(), "SECRETSIG") || strings.Contains(err.Error(), "objects.example") {
		t.Errorf("the error names the address the request was sent on to: %v", err)
	}
	if !strings.Contains(err.Error(), "https://asked.example/a") || !errors.Is(err, leak) {
		t.Errorf("the error lost the address asked or its cause: %v", err)
	}
	plain := requestErrorNamingAsked("registry request", "https://asked.example/a",
		&url.Error{Op: "Get", URL: "https://asked.example/a", Err: context.DeadlineExceeded})
	if !errors.Is(plain, context.DeadlineExceeded) || !strings.Contains(plain.Error(), context.DeadlineExceeded.Error()) {
		t.Errorf("an ordinary cause lost its identity or its text: %v", plain)
	}
}

// A cause that passes by its type must not print an address through what
// it wraps (review round 3): a nested *url.Error is a net.Error and prints
// its URL; a *net.OpError prints its inner error.
func TestACauseOfASafeTypeCannotCarryAnAddressInside(t *testing.T) {
	const secret = "X-Amz-Signature=SECRET"
	target := "https://objects.example/file.zip?" + secret
	for name, cause := range map[string]error{
		"a nested url error":            &url.Error{Op: "Get", URL: target, Err: errors.New("boom")},
		"a network error wrapping text": &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("via " + target)},
		"a network error wrapping a url error": &net.OpError{Op: "read", Net: "tcp",
			Err: &url.Error{Op: "Get", URL: target, Err: errors.New("boom")}},
	} {
		err := requestErrorNamingAsked("registry request", "https://asked.example/x", &url.Error{Op: "Get", URL: target, Err: cause})
		if err == nil || strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), "objects.example") {
			t.Errorf("%s: the error names the other address: %v", name, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("%s: the cause is no longer reachable: %v", name, err)
		}
	}
	// What an operator needs is kept: a refused dial, a failed lookup.
	for name, c := range map[string]struct {
		cause error
		says  string
	}{
		"a refused dial":  {&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}, "connection refused"},
		"a failed lookup": {&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "asked.example", IsNotFound: true}}, "no such host"},
	} {
		err := requestErrorNamingAsked("registry request", "https://asked.example/x", &url.Error{Op: "Get", URL: "https://asked.example/x", Err: c.cause})
		if err == nil || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%s: the error lost its text: %v", name, err)
		}
	}
}

// A network operation whose text is withheld still says which operation it
// was (review round 4): a TLS alert and a proxy's refusal are OpErrors
// whose inner error is none of the recognised kinds.
func TestAWithheldNetworkOperationNamesItself(t *testing.T) {
	for name, c := range map[string]struct {
		cause error
		says  []string
	}{
		"a TLS alert":       {&net.OpError{Op: "remote error", Err: errors.New("tls: protocol version not supported")}, []string{`"remote error"`}},
		"a proxy's refusal": {&net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("407 Proxy Authentication Required https://objects.example/a?sig=SECRET")}, []string{`"proxyconnect"`, `"tcp"`}},
	} {
		err := requestErrorNamingAsked("registry request", "https://asked.example/x", &url.Error{Op: "Get", URL: "https://asked.example/x", Err: c.cause})
		if err == nil || strings.Contains(err.Error(), "SECRET") || strings.Contains(err.Error(), "objects.example") {
			t.Errorf("%s: the error names another address: %v", name, err)
		}
		for _, w := range c.says {
			if err == nil || !strings.Contains(err.Error(), w) {
				t.Errorf("%s: the error does not say %s: %v", name, w, err)
			}
		}
	}
}
