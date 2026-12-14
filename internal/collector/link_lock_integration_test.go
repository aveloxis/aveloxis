// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/linking"
	"github.com/aveloxis/aveloxis/internal/model"
)

// linkBarrierStore is the real store with three signals: after the link
// read the open findings (its plan), when it asks for the repository's link
// lock, and after it wrote findings.
type linkBarrierStore struct {
	*db.PostgresStore
	afterPlan func()
	onLock    func()
	afterSave func()
}

func (s *linkBarrierStore) GetOpenVulnerabilityFindings(ctx context.Context, repoID int64) ([]model.OpenFinding, error) {
	open, err := s.PostgresStore.GetOpenVulnerabilityFindings(ctx, repoID)
	if s.afterPlan != nil {
		s.afterPlan()
	}
	return open, err
}

func (s *linkBarrierStore) InsertVulnerabilityBatch(ctx context.Context, repoID int64, rows []*model.VulnerabilityRow) error {
	err := s.PostgresStore.InsertVulnerabilityBatch(ctx, repoID, rows)
	if s.afterSave != nil {
		s.afterSave()
	}
	return err
}

func (s *linkBarrierStore) HoldRepositoryLinkLock(ctx context.Context, repoID int64) (model.LinkLock, error) {
	if s.onLock != nil {
		s.onLock()
	}
	return s.PostgresStore.HoldRepositoryLinkLock(ctx, repoID)
}

// B5 (chunk 2 review round 1; decided 2026-12-02): a scan and a re-link of
// one repository interleave. The re-link read its targets FIRST, so the
// scan's target-read guard does not refuse a close of what the re-link
// writes; the scan's answer for the purl is not complete, so no asked-at
// guard applies either. The scan plans its closures (the finding does not
// exist yet), the re-link writes it, and the scan's close took it: a
// finding written moments earlier closed by a scan that never saw it.
//
// The barrier: the scan stops right after its plan, until the re-link has
// written or, having asked for the link lock, has not written within the
// grace (it waits for the scan). With one linker per repository at a time
// the re-link writes after the scan's link is over, and its finding stands.
func TestARelinksFindingIsNotClosedByAnInterleavedScan(t *testing.T) {
	f, _ := scanFixture(t, "linklock")
	ctx := context.Background()
	const purl = "pkg:npm/express@4.0.0"
	const vuln = "GHSA-b5-interleave"
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id = $1`, vuln)
	})

	// The re-link read its targets and asked OSV before the scan did.
	relinkRead, err := f.store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	scanRead, err := f.store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}

	scanPlanned := make(chan struct{})
	relinkAsked := make(chan struct{})
	relinkWrote := make(chan struct{})
	var once sync.Once
	scanStore := &linkBarrierStore{PostgresStore: f.store, afterPlan: func() {
		once.Do(func() {
			close(scanPlanned)
			select {
			case <-relinkWrote:
			case <-relinkAsked:
				// The re-link is at the lock. Without one it writes at
				// once; with one it waits for this link to end.
				select {
				case <-relinkWrote:
				case <-time.After(2 * time.Second):
				}
			case <-time.After(30 * time.Second):
				t.Error("the re-link neither wrote nor asked for the link lock")
			}
		})
	}}
	relinkStore := &linkBarrierStore{PostgresStore: f.store,
		onLock:    func() { close(relinkAsked) },
		afterSave: func() { close(relinkWrote) },
	}

	// The scan: one target, whose answer is not complete; nothing reported.
	scanDone := make(chan error, 1)
	go func() {
		_, err := linking.WithAnswers(ctx, scanStore, f.repoID, linking.Universe{
			Candidates: 1, Sendable: 1, TargetsReadAt: scanRead,
			Targets: []linking.Target{{Purl: purl, Kind: model.DependencyKindDirect, Incomplete: true, AskedAt: scanRead}},
		}, nil)
		scanDone <- err
	}()
	select {
	case <-scanPlanned:
	case <-time.After(30 * time.Second):
		t.Fatal("the scan never read its open findings")
	}
	// The re-link of the package: a complete answer naming the advisory.
	relinkDone := make(chan error, 1)
	go func() {
		_, err := linking.WithAnswers(ctx, relinkStore, f.repoID, linking.Universe{
			Candidates: 1, Sendable: 1, TargetsReadAt: relinkRead, Scope: map[string]bool{"npm|express": true},
			Targets: []linking.Target{{Purl: purl, Kind: model.DependencyKindDirect, AskedAt: relinkRead}},
		}, []*model.VulnerabilityRow{{VulnID: vuln, PackageName: "express", PackagePurl: purl, Ecosystem: "npm",
			Source: "osv.dev", DependencyKind: model.DependencyKindDirect, VersionResolution: "exact"}})
		relinkDone <- err
	}()
	for _, done := range []chan error{scanDone, relinkDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("a link did not finish")
		}
	}

	var open bool
	if err := f.store.Pool().QueryRow(ctx, `SELECT resolved_at IS NULL FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE repo_id = $1 AND vuln_id = $2 AND package_purl = $3`, f.repoID, vuln, purl).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if !open {
		t.Error("the scan closed the finding the re-link wrote after the scan's plan: two links of one repository interleaved")
	}
}
