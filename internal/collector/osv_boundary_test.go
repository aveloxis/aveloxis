// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// 0.29.243 (summary/70, 5.6): the OSV client is under the outbound-address
// rule like every other request the collector makes. Until this release it
// was a bare client: it followed any redirect to any address.
func TestOSVRequestsRefuseARedirectToALinkLocalAddress(t *testing.T) {
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		w.Header().Set("Location", "http://169.254.169.254/latest/meta-data/")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &osvVulnURLBase, srv.URL+"/v1/vulns/")
	pointAt(t, &osvBatchURL, srv.URL+"/v1/querybatch")

	if _, err := fetchOSVRecord(context.Background(), "GHSA-x"); !errors.Is(err, platform.ErrLinkLocalAddress) {
		t.Errorf("a detail request redirected to a link-local address: err = %v, want it refused by the address rule", err)
	}
	if _, err := queryOSVBatch(context.Background(), osvBatchRequest{}); !errors.Is(err, platform.ErrLinkLocalAddress) {
		t.Errorf("a batch request redirected to a link-local address: err = %v, want it refused by the address rule", err)
	}
	if hits != 2 {
		t.Errorf("the stub was asked %d times, want once per request", hits)
	}
}

// A redirect to a URL that carries credentials, or leaves http(s), is not
// followed either.
func TestOSVRequestsRefuseOtherBadRedirects(t *testing.T) {
	target := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target)
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &osvVulnURLBase, srv.URL+"/v1/vulns/")
	for _, loc := range []string{"ftp://example.invalid/x", "https://user:secret@example.invalid/x"} {
		target = loc
		_, err := fetchOSVRecord(context.Background(), "GHSA-x")
		if err == nil {
			t.Errorf("a redirect to %s was followed", strings.SplitN(loc, "@", 2)[0])
			continue
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("the error names the redirect target's credentials: %v", err)
		}
	}
}

// A live canary in this package must go through skipUnlessNetwork, which
// installs the real address rule. The package's own test policy resolves
// names to fixed addresses, so a canary that only reads the environment
// variable dials nowhere the moment its client is put under the rule: the
// three OSV canaries timed out exactly so when 0.29.243 did that, and the
// registry canaries had been broken the same way for 27 versions before
// (0.29.206). The one exemption is named with its reason.
func TestLiveCanariesInstallTheRealAddressRule(t *testing.T) {
	exempt := map[string]string{
		"registry_live_canary_test.go": "defines the gate",
		"facade_real_repo_e2e_test.go": "clones with git, which is a subprocess and not this package's HTTP clients",
		"osv_boundary_test.go":         "this test, which names the variable to look for it",
	}
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	examined, gated := 0, 0
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		examined++
		src := srctest.StripGoComments(string(raw))
		if !strings.Contains(src, `Getenv("AVELOXIS_TEST_NETWORK")`) {
			continue
		}
		gated++
		if _, ok := exempt[f]; !ok {
			t.Errorf("%s reads AVELOXIS_TEST_NETWORK itself: gate the test with skipUnlessNetwork(t), which also installs the real address rule", f)
		}
	}
	if examined < 100 || gated < 2 {
		t.Errorf("examined %d test files and found %d that read the variable; the walk is not seeing the package", examined, gated)
	}
	for f := range exempt {
		if _, err := os.Stat(f); err != nil {
			t.Errorf("exemption %s names a file that is gone: remove it", f)
		}
	}
}
