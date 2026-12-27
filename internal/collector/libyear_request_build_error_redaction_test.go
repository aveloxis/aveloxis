// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// A registry request whose address cannot be made into a request fails
// before anything is sent, with net/url's error, and that error's text
// quotes the address as written: the credentials of a configured Maven
// repository would be in it. No address built today is unparseable (names
// and bases are checked before), so this pins the path for the day one is:
// the error names the address asked with its credentials removed, as the
// error of a request that got no answer does (requestErrorNamingAsked).
func TestARegistryRequestThatCannotBeBuiltNamesItsAddressWithoutCredentials(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// %zz is no escape: url.Parse refuses the address.
	const asked = "http://deploy-user:s3cret-token@127.0.0.1:9/repo/org/example/a%zz/maven-metadata.xml"
	resp, err := doRegistryRequestBody(ctx, http.MethodGet, asked, nil)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err == nil {
		t.Fatal("an address that cannot be parsed gave no error")
	}
	if ctx.Err() != nil {
		t.Fatalf("the request waited out the test's deadline (%v); it must fail when the request is built", err)
	}
	for _, secret := range []string{"s3cret-token", "deploy-user"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("the error holds the address's userinfo (%s): %v", secret, err)
		}
	}
	if !strings.Contains(err.Error(), "127.0.0.1:9") {
		t.Errorf("the error does not name the address asked: %v", err)
	}
}
