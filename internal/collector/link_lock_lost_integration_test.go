// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/linking"
	"github.com/aveloxis/aveloxis/internal/model"
)

// killLinkLockSession terminates the session that holds repository
// repoID's link lock, and waits until the server no longer lists the lock.
func killLinkLockSession(t *testing.T, store *db.PostgresStore, repoID int64) {
	t.Helper()
	ctx := context.Background()
	pid, _, held, err := store.RepositoryLinkLockHolder(ctx, repoID)
	if err != nil || !held {
		t.Fatalf("finding the link lock's session: held %v, err %v", held, err)
	}
	var signalled bool
	if err := store.Pool().QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
		t.Fatalf("terminating the link lock's session %d: %v (signalled %v)", pid, err, signalled)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, _, held, err = store.RepositoryLinkLockHolder(ctx, repoID); err != nil {
			t.Fatal(err)
		}
		if !held {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("session %d still holds the link lock 10 s after it was terminated", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// lockKillingStore is the real store whose link lock's session is
// terminated right after the link read what is open: the link's own
// statements run on other connections and go on working.
type lockKillingStore struct {
	*db.PostgresStore
	t      *testing.T
	repoID int64
}

func (s *lockKillingStore) GetOpenVulnerabilityFindings(ctx context.Context, repoID int64) ([]model.OpenFinding, error) {
	open, err := s.PostgresStore.GetOpenVulnerabilityFindings(ctx, repoID)
	killLinkLockSession(s.t, s.PostgresStore, s.repoID)
	return open, err
}

// B5R-1 (review round 1 of 0.29.301): the lock is a session's, and the
// link's statements run on other connections, so a session that is
// terminated (pg_terminate_backend, idle_session_timeout, a broken socket)
// left the link writing with no exclusion, and its release closed the
// connection without a word. The close is the statement a second linker
// can make wrong, so it is refused unless the lock is confirmed still held
// on its own session; the release says, at WARN and naming the repository,
// that the lock was not held when it ended.
func TestALinkWhoseLockWasLostClosesNothing(t *testing.T) {
	f, _ := scanFixture(t, "locklost")
	ctx := context.Background()
	const purl = "pkg:npm/express@4.0.0"
	const vuln = "GHSA-b5r1-lost"
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id = $1`, vuln)
	})
	if err := f.store.InsertVulnerabilityBatch(ctx, f.repoID, []*model.VulnerabilityRow{{VulnID: vuln, PackageName: "express",
		PackagePurl: purl, Ecosystem: "npm", Source: "osv.dev", DependencyKind: model.DependencyKindDirect, VersionResolution: "exact"}}); err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	logged, err := db.NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(logged.Close)
	readAt, err := f.store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// A complete answer for the purl that does not name the advisory: the
	// finding would close.
	_, linkErr := linking.WithAnswers(ctx, &lockKillingStore{PostgresStore: logged, t: t, repoID: f.repoID}, f.repoID, linking.Universe{
		Candidates: 1, Sendable: 1, TargetsReadAt: readAt,
		Targets: []linking.Target{{Purl: purl, Kind: model.DependencyKindDirect, AskedAt: readAt}},
	}, nil)

	var open bool
	if err := f.store.Pool().QueryRow(ctx, `SELECT resolved_at IS NULL FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE repo_id = $1 AND vuln_id = $2`, f.repoID, vuln).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if !open {
		t.Error("the link closed a finding after its repository's lock was lost: the close ran with no exclusion")
	}
	if !errors.Is(linkErr, linking.ErrLinkLockNotConfirmed) {
		t.Errorf("the link returned %v after its lock was lost; want linking.ErrLinkLockNotConfirmed, so the scan fails and is retried", linkErr)
	}
	if f.scanStamped(t) {
		t.Error("the repository was marked scanned by a link whose close was refused")
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, fmt.Sprintf("repo_id=%d", f.repoID)) || !strings.Contains(out, "link lock") {
		t.Errorf("no WARN naming repository %d says its link lock was not held at release:\n%s", f.repoID, out)
	}
}

// B5R-5 (review round 1 of 0.29.301), end to end through the two callers:
// while another session holds a repository's link lock for longer than a
// link takes (linkLockWaitBound, from the OSV client's timeout), a re-link
// gives the repository up with db.ErrLinkLockBusy, and a scan says so at
// WARN, naming the holder, and keeps waiting: it links once the lock is
// free. Before, both waited without a word for as long as the holder held.
func TestALinkWaitsForItsRepositoryAsItsCallerSays(t *testing.T) {
	f, _ := scanFixture(t, "lockwait")
	ctx := context.Background()
	if err := f.store.ReplaceRepoLibyear(ctx, f.repoID, []*model.LibyearRow{
		{Name: "express", PackageManager: "npm", CurrentVersion: "4.0.0", Requirement: "4.0.0", Purl: "pkg:npm/express@4.0.0", Type: "runtime"},
	}, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}
	osv := &osvPaged{pages: map[string][][]string{}}
	osv.serve(t)
	orig := osvHTTPClient
	osvHTTPClient = &http.Client{Timeout: 200 * time.Millisecond, Transport: orig.Transport, CheckRedirect: orig.CheckRedirect}
	t.Cleanup(func() { osvHTTPClient = orig })
	bound := linkLockWaitBound()

	logs := &lockedBuffer{}
	logged, err := db.NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(logged.Close)
	holder, err := f.store.HoldRepositoryLinkLock(ctx, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(holder.Release)
	pid, _, _, err := f.store.RepositoryLinkLockHolder(ctx, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Bounded, so a re-link that does not give up fails here instead of
	// waiting as long as the holder holds.
	began := time.Now()
	relinkCtx, cancel := context.WithTimeout(ctx, bound+10*time.Second)
	_, err = RelinkRepository(relinkCtx, logged, f.repoID, quiet, nil, true, map[string]bool{"npm|express": true})
	cancel()
	if !errors.Is(err, db.ErrLinkLockBusy) {
		t.Fatalf("a re-link of a repository whose lock is held: %v; want db.ErrLinkLockBusy", err)
	}
	if took := time.Since(began); took > bound+3*time.Second {
		t.Errorf("the re-link gave up after %v; want soon after its bound %v", took, bound)
	}

	// The scan waits; the holder ends a few polls after the scan's bound.
	released := make(chan struct{})
	go func() {
		time.Sleep(bound + 2*time.Second)
		holder.Release()
		close(released)
	}()
	if _, err := ScanVulnerabilities(ctx, logged, f.repoID, quiet, nil, true); err != nil {
		t.Fatalf("the scan, which waits for the lock: %v", err)
	}
	select {
	case <-released:
	default:
		t.Error("the scan linked while another session held the repository's lock")
	}
	out := logs.String()
	if !strings.Contains(out, "this re-link gives the repository up for this pass") || !strings.Contains(out, "the link waits on") ||
		strings.Count(out, fmt.Sprintf("holder_pid=%d", pid)) != 2 {
		t.Errorf("want one WARN from the re-link and one from the scan, each naming holder %d:\n%s", pid, out)
	}
}
