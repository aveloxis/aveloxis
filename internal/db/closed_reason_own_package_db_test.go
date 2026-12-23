// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// The closing statement stores every reason the linking can give, and only
// those: its list is the one list of reasons (vulnclass.ClosedReasons), so a
// reason added there is accepted here, and one that is not there is refused.
func TestTheCloseAcceptsEveryListedReasonAndNoOther(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := vulnRepo(t, store, ctx, "closed-reason-listed")
	var rows []*model.VulnerabilityRow
	reasons := map[string]string{}
	want := map[string]string{}
	for _, r := range vulnclass.ClosedReasons {
		v := &model.VulnerabilityRow{VulnID: "GHSA-" + r, PackageName: r, PackagePurl: "pkg:npm/" + r + "@1.0.0", Source: "osv.dev", DependencyKind: "direct"}
		rows = append(rows, v)
		reasons[v.VulnID+"|"+v.PackagePurl] = r
		want[v.VulnID+"|"+v.PackagePurl] = r
	}
	if len(rows) < 8 {
		t.Fatalf("%d reasons listed; want at least the 8 of 0.30.4", len(rows))
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, rows); err != nil {
		t.Fatal(err)
	}
	n, err := closeStaleUnderLock(ctx, t, store, repoID, nil, nil, false, reasons, model.DecisionGuard{})
	if err != nil || int(n) != len(rows) {
		t.Fatalf("closed %d, err %v; want %d and no refusal: a reason the linking gives must never fail the close", n, err, len(rows))
	}
	if got := closedReasons(t, store, ctx, repoID); !reflect.DeepEqual(got, want) {
		t.Errorf("stored reasons = %v\n          want %v", got, want)
	}
	// The two of 0.30.4 by name, so that this test cannot pass on an empty
	// or a shortened list.
	for _, r := range []string{model.ClosedExcludedAsOwn, model.ClosedNoLongerOwn} {
		if want["GHSA-"+r+"|pkg:npm/"+r+"@1.0.0"] != r {
			t.Errorf("%q is not a listed reason", r)
		}
	}
	// A value that is not listed is refused, and the refusal names the ones
	// that are.
	if err := store.InsertVulnerabilityBatch(ctx, repoID, rows[:1]); err != nil {
		t.Fatal(err)
	}
	_, err = closeStaleUnderLock(ctx, t, store, repoID, nil, nil, false, map[string]string{rows[0].VulnID + "|" + rows[0].PackagePurl: "not_a_reason"}, model.DecisionGuard{})
	if err == nil {
		t.Fatal("a reason that is not listed was accepted")
	}
	for _, r := range vulnclass.ClosedReasons {
		if !strings.Contains(err.Error(), r) {
			t.Errorf("the refusal %q does not name the reason %q", err, r)
		}
	}
	if closedReasons(t, store, ctx, repoID)[rows[0].VulnID+"|"+rows[0].PackagePurl] != "OPEN" {
		t.Error("a refused close closed a finding")
	}
}

// A reason labels and decides nothing, in the statement itself: two
// repositories with the same findings are closed with the same arguments,
// one with a reason offered for every finding and one with none, and the
// same findings close.
func TestOfferedReasonsChangeNoClosure(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	findings := func() []*model.VulnerabilityRow {
		return []*model.VulnerabilityRow{
			{VulnID: "GHSA-own", PackageName: "com.example:service", PackagePurl: "pkg:maven/com.example/service@1.0", Source: "osv.dev", DependencyKind: "direct"},
			{VulnID: "GHSA-own-t", PackageName: "own-lib", PackagePurl: "pkg:npm/own-lib@1.0.0", Source: "osv.dev", DependencyKind: "transitive"},
			{VulnID: "GHSA-was-own", PackageName: "org.example:plugin", PackagePurl: "pkg:maven/org.example/plugin", Source: "osv.dev", DependencyKind: "self"},
			{VulnID: "GHSA-kept", PackageName: "express", PackagePurl: "pkg:npm/express@4.0.0", Source: "osv.dev", DependencyKind: "direct"},
			{VulnID: "GHSA-nopurl", PackageName: "mkl", PackagePurl: "pkg:conda/mkl@1", Source: "osv.dev", DependencyKind: "direct"},
			{VulnID: "GHSA-gone", PackageName: "left-pad", PackagePurl: "pkg:npm/left-pad@1.0.0", Source: "osv.dev", DependencyKind: "direct"},
		}
	}
	every := map[string]string{}
	for i, v := range findings() {
		every[v.VulnID+"|"+v.PackagePurl] = []string{model.ClosedExcludedAsOwn, model.ClosedNoLongerOwn}[i%2]
	}
	closedOf := func(name string, selfOnly bool, reasons map[string]string) (int64, []string) {
		repoID := vulnRepo(t, store, ctx, name)
		if err := store.InsertVulnerabilityBatch(ctx, repoID, findings()); err != nil {
			t.Fatal(err)
		}
		n, err := closeStaleUnderLock(ctx, t, store, repoID, []string{"GHSA-kept|pkg:npm/express@4.0.0"}, []string{"mkl"}, selfOnly, reasons, model.DecisionGuard{})
		if err != nil {
			t.Fatal(err)
		}
		var closed []string
		for k, r := range closedReasons(t, store, ctx, repoID) {
			if r != "OPEN" {
				closed = append(closed, k)
			}
		}
		sort.Strings(closed)
		return n, closed
	}
	for _, selfOnly := range []bool{false, true} {
		suffix := map[bool]string{false: "", true: "-selfonly"}[selfOnly]
		nWith, with := closedOf("reasons-offered"+suffix, selfOnly, every)
		nWithout, without := closedOf("reasons-none"+suffix, selfOnly, nil)
		if nWith != nWithout || !reflect.DeepEqual(with, without) {
			t.Errorf("selfOnly %v: with a reason offered for every finding %d closed %v; with none %d closed %v", selfOnly, nWith, with, nWithout, without)
		}
		want := []string{"GHSA-gone|pkg:npm/left-pad@1.0.0", "GHSA-own-t|pkg:npm/own-lib@1.0.0", "GHSA-own|pkg:maven/com.example/service@1.0", "GHSA-was-own|pkg:maven/org.example/plugin"}
		if selfOnly {
			want = []string{"GHSA-was-own|pkg:maven/org.example/plugin"}
		}
		if !reflect.DeepEqual(with, want) {
			t.Errorf("selfOnly %v: closed %v, want %v", selfOnly, with, want)
		}
	}
}
