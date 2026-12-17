// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

// v0.27.14 — admin "Boost" on the SPA monitor page:
// POST /api/v1/admin/monitor/queue/{repoID}/prioritize → pure reuse
// of store.PrioritizeRepo (the same call the legacy :5555 monitor's
// /api/prioritize/{repoID} makes).

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

func TestPrioritizeRouteRegistered(t *testing.T) {
	src := mustReadFile(t, "server.go")
	if !strings.Contains(src, `"POST /api/v1/admin/monitor/queue/{repoID}/prioritize"`) {
		t.Error("server.go must register POST /api/v1/admin/monitor/queue/{repoID}/prioritize")
	}
	portal := mustReadFile(t, "portal.go")
	if !strings.Contains(portal, "PrioritizeRepo(") {
		t.Error("the prioritize handler must reuse store.PrioritizeRepo — no parallel queue-mutation path")
	}
}

func TestPrioritizeRequiresAdmin(t *testing.T) {
	// No identity → 401 (even from exempt LAN with require_auth off).
	store := &fakeSessionStore{valid: map[string]bool{}}
	s := portalServer(t, store)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/v1/admin/monitor/queue/1/prioritize", nil)
	req.RemoteAddr = "10.0.0.5:1"
	s.handleAdminPrioritizeRepo(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("prioritize without identity must 401, got %d", rec.Code)
	}

	// Non-admin identity → 403.
	store = &fakeSessionStore{userID: 7, valid: map[string]bool{"tok": true}}
	s = portalServer(t, store)
	rec = httptest.NewRecorder()
	req = httptest.NewRequest("POST", "/api/v1/admin/monitor/queue/1/prioritize", nil)
	req.Header.Set("Authorization", "Bearer tok")
	s.handleAdminPrioritizeRepo(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("prioritize with non-admin identity must 403, got %d", rec.Code)
	}
}

func TestPrioritizeInvalidID400(t *testing.T) {
	s := &Server{}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/v1/admin/monitor/queue/x/prioritize", nil)
	req.SetPathValue("repoID", "x")
	ctx := context.WithValue(req.Context(), authCtxKey{}, authInfo{UserID: 1, IsAdmin: true})
	s.handleAdminPrioritizeRepo(rec, req.WithContext(ctx))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("invalid repo id must 400, got %d", rec.Code)
	}
}

// A repository whose queue row a worker holds is left to it
// (db.ErrRepoCollecting, 0.29.335), and no surface that prioritizes answers
// it as a server error: the two JSON endpoints say 409, the web page goes
// back to the monitor (which shows the row as collecting), the command
// says so and exits 0. The monitor's handler has a behaviour test
// over its store interface; the API route and the web page hold the
// concrete store, so their arm is pinned at the function, and the CLI's too.
func TestEveryPrioritizeSurfaceReportsACollectingRepository(t *testing.T) {
	for _, h := range []struct{ dir, sig, want string }{
		{"internal/api", "func (s *Server) handleAdminPrioritizeRepo(", "http.StatusConflict"},
		{"internal/web", "func (s *Server) handleMonitorPrioritize(", `http.Redirect(w, r, "/monitor", http.StatusFound)`},
		{"internal/monitor", "func (s *Server) handlePrioritize(", "http.StatusConflict"},
		{"cmd/aveloxis", "func runPrioritize(", "return nil"},
	} {
		body := srctest.StripGoComments(srctest.PackageFunc(t, h.dir, h.sig))
		arm := strings.Index(body, "if errors.Is(err, db.ErrRepoCollecting) {")
		if arm < 0 {
			t.Errorf("%s %s does not report db.ErrRepoCollecting", h.dir, h.sig)
			continue
		}
		// The arm's own text: up to the first closing brace after it.
		if end := strings.Index(body[arm:], "}\n"); end < 0 || !strings.Contains(body[arm:arm+end], h.want) {
			t.Errorf("%s %s: the collecting arm does not answer with %s", h.dir, h.sig, h.want)
		}
	}
}
