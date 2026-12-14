// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/outboundtest"
	"github.com/aveloxis/aveloxis/internal/testdb"
	"github.com/aveloxis/aveloxis/internal/testdb/prepare"
)

// TestMain runs this package's DB-tier tests in a database of their own,
// created from AVELOXIS_TEST_DB, prepared as an established deployment
// (migrated, bootstrap admin signed up) before any test, checked with the
// data-verify battery after green tests, and dropped (internal/testdb), so
// rows an earlier or concurrent run left behind can never reach them.
// The tests of this package probe, clone or scan loopback servers: the
// outbound-address rule (0.29.132) trusts loopback here and resolves names
// deterministically (internal/outboundtest, the one owner) so no test
// resolves for real. A test of the rule itself sets its own policy and
// restores this one.
func TestMain(m *testing.M) {
	// An analysis reads manifests in a child that is this program started
	// again (manifest_child.go): this test binary is that child when asked.
	runManifestChildIfAskedInATest()
	runCrashHandOverChildIfAsked()       // manifest_child_exit_fast_test.go's panicking child
	runMisbehavingManifestChildIfAsked() // manifest_child_test.go's stand-ins
	SetOutboundPolicy(outboundtest.Policy())
	standInForOSV() // lives as long as the process
	os.Exit(testdb.Main(m, prepare.Deployment, prepare.Verify))
}

// The real OSV addresses, kept for the live canaries (skipUnlessNetwork).
var realOSVBatchURL, realOSVVulnURLBase = osvBatchURL, osvVulnURLBase

// standInForOSV points the package's OSV addresses at a local server for
// the whole run, so that a test which stubs only the batch endpoint, or
// neither, never asks the real api.osv.dev (0.29.243: scan tests had been
// asking it for the detail of their made-up identifiers, unseen, and were
// answered 404). The stand-in answers the same: 404 for any advisory, and
// 500 for a batch query nobody stubbed. A test that needs an answer points
// the address at its own server, as before.
func standInForOSV() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/v1/vulns/") {
			http.Error(w, "no such advisory (the package's stand-in for OSV)", http.StatusNotFound)
			return
		}
		http.Error(w, "this test did not stub OSV's batch endpoint", http.StatusInternalServerError)
	}))
	osvBatchURL, osvVulnURLBase = srv.URL+"/v1/querybatch", srv.URL+"/v1/vulns/"
}
