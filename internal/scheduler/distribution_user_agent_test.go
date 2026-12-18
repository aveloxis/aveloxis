// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
)

// The User-Agent deps.dev and ecosyste.ms see (0.29.339). The two clients
// no longer read the version themselves (they sit below the store's
// package), so the wiring hands it to them: with no
// collection.distribution_tracking_user_agent the header is still
// "aveloxis/<tool_version>", as configuration.md says, and a configured
// value is sent as it is. Read from the requests, not from the options.
func TestDistributionSourcesSendTheVersionedUserAgent(t *testing.T) {
	for name, tc := range map[string]struct{ configured, want string }{
		"no setting": {"", "aveloxis/" + db.ToolVersion},
		"configured": {"fleet-7 (ops@example.org)", "fleet-7 (ops@example.org)"},
	} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			seen := map[string]string{}
			serve := func(source, body string) *httptest.Server {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					seen[source] = r.Header.Get("User-Agent")
					mu.Unlock()
					_, _ = w.Write([]byte(body))
				}))
				t.Cleanup(srv.Close)
				return srv
			}
			deps := serve("deps.dev", `{"versions":[]}`)
			eco := serve("ecosyste.ms", `[]`)

			cfg := &config.CollectionConfig{DistributionTrackingUserAgent: tc.configured}
			depsClient, ecoClient := distributionSourceClients(cfg, &http.Client{}, deps.URL, eco.URL)
			if _, err := depsClient.GetPackageVersions(context.Background(), "owner", "repo"); err != nil {
				t.Fatalf("deps.dev: %v", err)
			}
			if _, err := ecoClient.LookupPackages(context.Background(), "https://github.com/owner/repo"); err != nil {
				t.Fatalf("ecosyste.ms: %v", err)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, source := range []string{"deps.dev", "ecosyste.ms"} {
				if seen[source] != tc.want {
					t.Errorf("%s saw User-Agent %q, want %q", source, seen[source], tc.want)
				}
			}
		})
	}
}
