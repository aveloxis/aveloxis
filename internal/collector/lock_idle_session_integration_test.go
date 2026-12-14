// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/linking"
	"github.com/aveloxis/aveloxis/internal/model"
)

// lockIdleTimeout is the idle_session_timeout these tests give every
// session of their store. Above a second on purpose: the pool pings a
// connection idle for over a second before handing it out and replaces one
// the server has ended, so the store's other connections stay usable, and
// only a session held idle past the timeout without going back to the pool
// (a lock's) is at stake.
const lockIdleTimeout = 2 * time.Second

// idleSessionTimeoutDSN is dsn with idle_session_timeout set for every
// session it opens, as a server, role or database setting would set it.
func idleSessionTimeoutDSN(t *testing.T, dsn string, timeout time.Duration) string {
	t.Helper()
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	// %20, not QueryEscape's "+": pgx does not decode "+" as a space here.
	return dsn + sep + "options=" + strings.ReplaceAll(url.QueryEscape(fmt.Sprintf("-c idle_session_timeout=%d", timeout.Milliseconds())), "+", "%20")
}

// R3P-1 (review round 3 over 0.29.303): a source's lock is a session's, held
// idle across the fetch (minutes for the CVE list's archive). A server, role
// or database idle_session_timeout shorter than that ended the session
// (57P05), so the confirm before the apply failed and no load ever applied.
// The lock's session turns the timeout off for as long as it holds the lock.
func TestASourceLockOutlivesAnIdleSessionTimeout(t *testing.T) {
	dsn := idleSessionTimeoutDSN(t, os.Getenv("AVELOXIS_TEST_DB"), lockIdleTimeout)
	ctx := context.Background()
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const source = db.SourceKEV
	// The load writes the source's state and its first-load hold: both rows
	// are put back as they were.
	var state, hold *string
	if err := store.Pool().QueryRow(ctx, `
		SELECT (SELECT to_jsonb(s)::text FROM aveloxis_ops.advisory_source_state s WHERE s.source = $1),
		       (SELECT to_jsonb(m)::text FROM aveloxis_ops.program_markers m WHERE m.marker = $2)`,
		source, "advisory_hold_"+source).Scan(&state, &hold); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_ops.advisory_source_state WHERE source = $1`, source)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, "advisory_hold_"+source)
		if state != nil {
			_, _ = store.Pool().Exec(c, `INSERT INTO aveloxis_ops.advisory_source_state
				SELECT * FROM jsonb_populate_record(NULL::aveloxis_ops.advisory_source_state, $1::jsonb)`, *state)
		}
		if hold != nil {
			_, _ = store.Pool().Exec(c, `INSERT INTO aveloxis_ops.program_markers
				SELECT * FROM jsonb_populate_record(NULL::aveloxis_ops.program_markers, $1::jsonb)`, *hold)
		}
	})
	const stamp = "r3p1-idle"
	applied := false
	read := func(context.Context, enrichStore, *slog.Logger, db.AdvisorySourceState, EnrichOptions) (sourceFile, error) {
		// The fetch: the lock's session sits idle well past the timeout.
		time.Sleep(lockIdleTimeout * 5 / 2)
		return sourceFile{stamp: stamp, rows: 1, apply: func(context.Context, db.SourceLock, db.ClearGuard) (db.AdvisoryFactLoad, error) {
			applied = true
			return db.AdvisoryFactLoad{}, nil
		}}, nil
	}
	if _, err := loadSource(ctx, store, logger, source, EnrichOptions{}, read, nil); err != nil {
		t.Errorf("a load whose fetch outlasted idle_session_timeout (%v): %v; want it confirmed and applied", lockIdleTimeout, err)
	}
	if !applied {
		t.Error("a load whose fetch outlasted idle_session_timeout applied nothing")
	}
	if got, err := store.GetAdvisorySourceState(ctx, source); err != nil || got.Stamp != stamp {
		t.Errorf("the source's recorded file after the load: %q (err %v); want %q", got.Stamp, err, stamp)
	}
	if out := logs.String(); strings.Contains(out, "lock was not held") {
		t.Errorf("the release says the lock was lost:\n%s", out)
	}
}

// lockIdlingStore is the real store whose link sits idle, after it read
// what is open, for longer than its sessions' idle_session_timeout: as a
// link does across the withdrawal check's OSV reads.
type lockIdlingStore struct {
	*db.PostgresStore
	idle time.Duration
}

func (s *lockIdlingStore) GetOpenVulnerabilityFindings(ctx context.Context, repoID int64) ([]model.OpenFinding, error) {
	open, err := s.PostgresStore.GetOpenVulnerabilityFindings(ctx, repoID)
	time.Sleep(s.idle)
	return open, err
}

// R3P-1, the link lock: its session sits idle across the link, and with an
// idle_session_timeout shorter than the link the session was ended, the
// close's confirm failed, and the long link's close was refused at every
// try. The finding closes now.
func TestALinkLockOutlivesAnIdleSessionTimeout(t *testing.T) {
	dsn := idleSessionTimeoutDSN(t, os.Getenv("AVELOXIS_TEST_DB"), lockIdleTimeout)
	f, _ := scanFixture(t, "lockidle")
	ctx := context.Background()
	const purl = "pkg:npm/express@4.0.0"
	const vuln = "GHSA-r3p1-idle"
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id = $1`, vuln)
	})
	if err := f.store.InsertVulnerabilityBatch(ctx, f.repoID, []*model.VulnerabilityRow{{VulnID: vuln, PackageName: "express",
		PackagePurl: purl, Ecosystem: "npm", Source: "osv.dev", DependencyKind: model.DependencyKindDirect, VersionResolution: "exact"}}); err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	idling, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(idling.Close)
	readAt, err := f.store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// A complete answer for the purl that does not name the advisory: the
	// finding closes.
	_, linkErr := linking.WithAnswers(ctx, &lockIdlingStore{PostgresStore: idling, idle: lockIdleTimeout * 5 / 2}, f.repoID, linking.Universe{
		Candidates: 1, Sendable: 1, TargetsReadAt: readAt,
		Targets: []linking.Target{{Purl: purl, Kind: model.DependencyKindDirect, AskedAt: readAt}},
	}, nil)
	if linkErr != nil {
		t.Errorf("a link that sat idle past idle_session_timeout (%v): %v; want its lock confirmed and the close run", lockIdleTimeout, linkErr)
	}
	var open bool
	if err := f.store.Pool().QueryRow(ctx, `SELECT resolved_at IS NULL FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE repo_id = $1 AND vuln_id = $2`, f.repoID, vuln).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if open {
		t.Error("the finding the answer no longer names is still open: the close was refused")
	}
	if out := logs.String(); strings.Contains(out, "link lock was not held") {
		t.Errorf("the release says the lock was lost:\n%s", out)
	}
}
