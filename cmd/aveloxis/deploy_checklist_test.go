// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The current binary version must have a checklist (this release ships
// data-side heals) so the gate is not dead for v0.29.0.
func TestCurrentVersionHasDeployChecklist(t *testing.T) {
	if _, ok := deployChecklistFor(db.ToolVersion); !ok {
		t.Fatalf("aveloxis %s has data-side heals but no deploy checklist — the start gate would be a no-op", db.ToolVersion)
	}
}

type fakeGate struct {
	hasData, acked bool
	recorded       bool
	stamp          string // "" = unstamped (the pre-v0.29.4 fixtures)
	latestAck      string // "" = no acknowledgement recorded
	latestAckErr   error  // PR #218 review D1: the acknowledgements cannot be read
	stampErr       error
	otherServe     bool
	otherErr       error
	listErr        error // round 6: a confirmed positive whose address listing failed
	otherProbed    bool
	ackedErr       error // PR #218 fix review r4 F1: DeployAckExists fails
	hasDataErr     error // PR #218 fix review r7 F1: FleetHasCollectedData fails
}

func (f *fakeGate) FleetHasCollectedData(context.Context) (bool, error) {
	return f.hasData, f.hasDataErr
}
func (f *fakeGate) DeployAckExists(context.Context, string) (bool, error) { return f.acked, f.ackedErr }
func (f *fakeGate) LatestDeployAck(context.Context, string) (string, error) {
	return f.latestAck, f.latestAckErr
}
func (f *fakeGate) SchemaVersion(context.Context) (string, error) { return f.stamp, f.stampErr }
func (f *fakeGate) OtherServeConnected(context.Context) (db.OtherServe, error) {
	f.otherProbed = true
	if f.otherErr != nil {
		return db.OtherServe{}, f.otherErr
	}
	sight := db.OtherServe{Connected: f.otherServe, ListErr: f.listErr}
	if f.otherServe && f.listErr == nil {
		sight.From = []string{"127.0.0.1 (other address)"}
	}
	return sight, nil
}
func (f *fakeGate) RecordDeployAck(context.Context, string, string) error {
	f.recorded = true
	return nil
}

// A non-interactive invocation with an un-acked existing fleet REFUSES
// (proceed=false) — a systemd/nohup serve can't silently skip the heals.
func TestCheckDeployReadinessNonInteractiveRefuses(t *testing.T) {
	g := &fakeGate{hasData: true, acked: false}
	var out bytes.Buffer
	// os.Stdin under `go test` is not a char device → non-interactive.
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.0", false, os.Stdin, &out)
	if err != nil {
		t.Fatal(err)
	}
	if proceed {
		t.Fatal("a non-interactive start with un-acked deploy steps must refuse")
	}
	if !strings.Contains(out.String(), "Deployment steps for aveloxis 0.29.0") {
		t.Fatalf("the checklist must be printed:\n%s", out.String())
	}
}

// --skip-deploy-check bypasses (for automation).
func TestCheckDeployReadinessSkipBypasses(t *testing.T) {
	g := &fakeGate{hasData: true, acked: false}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.0", true, os.Stdin, &out)
	if err != nil || !proceed {
		t.Fatalf("--skip-deploy-check must proceed: proceed=%v err=%v", proceed, err)
	}
}

// An already-acked release proceeds silently (no checklist print).
func TestCheckDeployReadinessAckedPasses(t *testing.T) {
	g := &fakeGate{hasData: true, acked: true}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.0", false, os.Stdin, &out)
	if err != nil || !proceed {
		t.Fatalf("acked release must proceed: proceed=%v err=%v", proceed, err)
	}
	if out.Len() != 0 {
		t.Fatalf("acked release must not print the checklist:\n%s", out.String())
	}
}

// A fresh install (no collected data) proceeds silently.
func TestCheckDeployReadinessFreshInstallPasses(t *testing.T) {
	g := &fakeGate{hasData: false, acked: false}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.0", false, os.Stdin, &out)
	if err != nil || !proceed {
		t.Fatalf("fresh install must proceed: proceed=%v err=%v", proceed, err)
	}
}

// Wiring: startCmd gates on `serve`/`all` and registers the flag; the
// two operator commands are registered in main.
func TestStartCmdGatesOnDeploySteps(t *testing.T) {
	src := srctest.Read(t, "cmd/aveloxis/main.go")
	if !strings.Contains(src, "runDeployGate(*cfgPath, skipDeployCheck)") {
		t.Error("startCmd must call runDeployGate")
	}
	if !strings.Contains(src, `slices.Contains(components, "serve")`) {
		t.Error("the deploy gate must fire for serve/all (components contains serve)")
	}
	// Round 8: this pinned the literal "--skip-deploy-check", which was
	// satisfied by the abort MESSAGE, not by the registration — and the
	// message moved to startAbortMessage (round-8 finding 4). Pin the
	// flag declaration itself, which is what the failure message claims.
	if !strings.Contains(src, `BoolVar(&skipDeployCheck, "skip-deploy-check"`) {
		t.Error("start must register the --skip-deploy-check flag")
	}
	for _, name := range []string{"deployChecklistCmd(&cfgPath)", "ackDeployCmd(&cfgPath)"} {
		if !strings.Contains(src, name) {
			t.Errorf("%s must be registered in main", name)
		}
	}
}

// TestDeployChecklistStartsWithStopAndHealIsUsable (Copilot round 21 on
// PR #193): the gated checklist IS the ordered deploy procedure, so it
// must (a) run `aveloxis stop all` before any schema change — never
// migrate under a live serve — and (b) print a USABLE mirror-link heal
// command, dry run first. The script reads its connection and database
// from aveloxis.json since then, so the command needs no database
// argument (Copilot on PR #210: the `<database>` placeholder it carried
// was a shell redirection).
func TestDeployChecklistStartsWithStopAndHealIsUsable(t *testing.T) {
	steps, ok := deployChecklistFor("0.29.0")
	if !ok || len(steps) == 0 {
		t.Fatal("0.29.0 checklist missing")
	}
	var buf bytes.Buffer
	printChecklist(&buf, "0.29.0", steps)
	out := buf.String()

	stopIdx := strings.Index(out, "aveloxis stop all")
	migrateIdx := strings.Index(out, "aveloxis migrate")
	if stopIdx < 0 || migrateIdx < 0 || stopIdx > migrateIdx {
		t.Errorf("checklist must run `aveloxis stop all` BEFORE `aveloxis migrate` — never migrate under a live serve (round 21)")
	}

	var sawHeal bool
	for _, line := range strings.Split(out, "\n") {
		if !strings.Contains(line, "heal_mirror_links.sh") {
			continue
		}
		sawHeal = true
		if !strings.Contains(line, "--dry-run") {
			t.Errorf("mirror-link heal command must be the dry run first; got: %s", strings.TrimSpace(line))
		}
	}
	if !sawHeal {
		t.Fatal("mirror-link heal step missing from the checklist")
	}
}

// v0.29.4 (the 2026-09-09 scancode-runner incident): a second host's
// `start serve` with a NEWER binary than the schema stamp was prompted
// and wrote a deploy_ack for 0.29.3 onto production's ledger — for
// steps that provably had not completed (the stamp moves only when a
// migration of the binary completes — step 2 of the ladder). The gate
// now reads the evidence before it trusts either the ledger or the
// prompt.
func TestDeployStepsProvablyUnrun(t *testing.T) {
	cases := []struct {
		stamp, binary string
		unrun         bool
	}{
		{"0.29.2", "0.29.3", true},
		{"0.29.3", "0.29.3", false},
		{"0.29.10", "0.29.9", false}, // stamp ahead: not our concern here
		{"", "0.29.3", false},        // unstamped: unknown, the prompt flow decides
		{"garbage", "0.29.3", true},  // unparseable: fail closed
	}
	for _, c := range cases {
		if got := deployStepsProvablyUnrun(c.stamp, c.binary); got != c.unrun {
			t.Errorf("deployStepsProvablyUnrun(%q, %q) = %v, want %v", c.stamp, c.binary, got, c.unrun)
		}
	}
}

// A stamp behind the binary refuses BEFORE the ledger is consulted and
// before any prompt: even an existing (foreign) ack does not pass, and
// nothing is recorded. The refusal names the evidence and both ways out.
func TestCheckDeployReadinessRefusesWhenStampBehindBinary(t *testing.T) {
	g := &fakeGate{hasData: true, acked: true, stamp: "0.29.2"}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err != nil {
		t.Fatal(err)
	}
	if proceed {
		t.Fatal("a stamp behind the binary must refuse even when the ledger carries an ack")
	}
	if g.recorded {
		t.Fatal("nothing may be acknowledged on the fleet ledger from a refusal")
	}
	s := oneLine(out.String()) // the refusal wraps at the column width (0.29.136)
	for _, want := range []string{"0.29.2", "0.29.3", "the migrate of the deploy steps from the schema stamp (0.29.2", "aveloxis migrate --skip-views", "has not completed", "aveloxis start scancode-worker", "--skip-deploy-check"} {
		if !strings.Contains(s, want) {
			t.Errorf("the refusal must carry %q:\n%s", want, s)
		}
	}
	if strings.Contains(s, "Have you completed") {
		t.Errorf("no prompt when the evidence says the steps did not run:\n%s", s)
	}
}

// --skip-deploy-check still bypasses (automation), with the evidence
// printed and still nothing recorded.
func TestCheckDeployReadinessSkipProceedsWhenStampBehind(t *testing.T) {
	g := &fakeGate{hasData: true, acked: false, stamp: "0.29.2"}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.3", true, os.Stdin, &out)
	if err != nil || !proceed {
		t.Fatalf("--skip-deploy-check must proceed: proceed=%v err=%v", proceed, err)
	}
	if g.recorded {
		t.Fatal("a bypass records nothing")
	}
	if !strings.Contains(out.String(), "0.29.2") || !strings.Contains(out.String(), "--skip-deploy-check") {
		t.Errorf("the bypass must still print the evidence:\n%s", out.String())
	}
	// Round-5 finding 4: a path that proceeds must not say it refuses.
	if strings.Contains(out.String(), "Refusing") || !strings.Contains(out.String(), "Proceeding anyway") {
		t.Errorf("the bypass must read as a warning that proceeds, not a refusal:\n%s", out.String())
	}
}

// A failed stamp read is not "unstamped" (SR-5): the gate fails closed.
func TestCheckDeployReadinessStampProbeErrorFailsClosed(t *testing.T) {
	g := &fakeGate{hasData: true, acked: true, stampErr: errors.New("boom")}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err == nil || proceed {
		t.Fatalf("a stamp probe error must surface: proceed=%v err=%v", proceed, err)
	}
	if g.recorded {
		t.Fatal("nothing may be acknowledged on a probe error")
	}
}

// With the stamp current, the pre-v0.29.4 flow is unchanged: an acked
// release passes silently, an un-acked one prints the checklist.
func TestCheckDeployReadinessStampCurrentKeepsPromptFlow(t *testing.T) {
	g := &fakeGate{hasData: true, acked: true, stamp: "0.29.3"}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err != nil || !proceed || out.Len() != 0 {
		t.Fatalf("current stamp + ack must pass silently: proceed=%v err=%v out=%q", proceed, err, out.String())
	}
	g = &fakeGate{hasData: true, acked: false, stamp: "0.29.3"}
	out.Reset()
	proceed, _, err = checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err != nil || proceed {
		t.Fatalf("current stamp, un-acked, non-interactive must refuse with the checklist: proceed=%v err=%v", proceed, err)
	}
	if !strings.Contains(out.String(), "Deployment steps for aveloxis 0.29.3") {
		t.Fatalf("the checklist must be printed:\n%s", out.String())
	}
}

// Round-4 finding 3: on an existing fleet, `start serve` says out loud
// when another aveloxis-serve is already connected — the dedicated-host
// mistake with the version drift removed passes both refusals — and
// names the way out. Observation only: it never blocks (two serves may
// be deliberate), a failed probe is reported and never treated as "no
// other serve", and a fresh fleet is not probed at all.
func TestCheckDeployReadinessNotesAnotherServe(t *testing.T) {
	g := &fakeGate{hasData: true, acked: true, stamp: "0.29.3", otherServe: true}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err != nil || !proceed {
		t.Fatalf("another serve is a note, never a refusal: proceed=%v err=%v", proceed, err)
	}
	for _, want := range []string{"another aveloxis-serve", "from 127.0.0.1 (other address)", "aveloxis start scancode-worker", "aveloxis stop"} {
		if !strings.Contains(oneLine(out.String()), want) {
			t.Errorf("the note must carry %q (the address and both readings — the primary, or a backend of a serve just stopped):\n%s", want, out.String())
		}
	}

	g = &fakeGate{hasData: true, acked: true, stamp: "0.29.2", otherServe: true}
	out.Reset()
	proceed, _, _ = checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if proceed || !strings.Contains(out.String(), "another aveloxis-serve") {
		t.Errorf("a stamp refusal still carries the note:\n%s", out.String())
	}

	g = &fakeGate{hasData: true, acked: true, stamp: "0.29.3", otherErr: errors.New("boom")}
	out.Reset()
	proceed, _, err = checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err != nil || !proceed || !strings.Contains(out.String(), "could not check") || !strings.Contains(out.String(), "boom") {
		t.Errorf("a failed probe is said, not folded into all-clear: proceed=%v err=%v\n%s", proceed, err, out.String())
	}

	g = &fakeGate{hasData: false, otherServe: true}
	out.Reset()
	if proceed, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out); err != nil || !proceed || g.otherProbed || out.Len() != 0 {
		t.Errorf("a fresh fleet is neither probed nor noted: proceed=%v err=%v probed=%v out=%q", proceed, err, g.otherProbed, out.String())
	}

	// Round-6 finding 3: a CONFIRMED positive whose address listing
	// failed is still another serve — the note (and its way out) is
	// printed, with the address honestly unrecorded.
	g = &fakeGate{hasData: true, acked: true, stamp: "0.29.3", otherServe: true, listErr: errors.New("boom")}
	out.Reset()
	proceed, _, err = checkDeployReadinessNaming(context.Background(), g, "0.29.3", false, os.Stdin, &out)
	if err != nil || !proceed {
		t.Fatalf("a listing failure is not a probe failure: proceed=%v err=%v", proceed, err)
	}
	for _, want := range []string{"another aveloxis-serve", "aveloxis start scancode-worker", "unrecorded address", "boom"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the note must still be printed with %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "could not check") || strings.Contains(out.String(), "[]") {
		t.Errorf("a confirmed sighting must not read as unknown or as an empty list:\n%s", out.String())
	}
}

// Round-5 finding 1 (L4): the stamp evidence and the other-serve note
// belong to every existing-fleet `start serve`, not to the releases
// that happen to carry a deploy checklist — a checklist-less release
// would otherwise reopen the incident's shape (binary ahead of the
// stamp, `start serve` proceeding to a full migration).
func TestCheckDeployReadinessStampGateIsIndependentOfTheChecklist(t *testing.T) {
	// Dotted-numeric on purpose: an unparseable stamp refuses by design.
	const noChecklist = "0.0.1"
	if _, ok := deployChecklistFor(noChecklist); ok {
		t.Fatal("fixture: this version must have no checklist")
	}
	g := &fakeGate{hasData: true, acked: false, stamp: "0.0.0"}
	var out bytes.Buffer
	proceed, _, err := checkDeployReadinessNaming(context.Background(), g, noChecklist, false, os.Stdin, &out)
	if err != nil || proceed || g.recorded || !strings.Contains(out.String(), "Refusing to start") {
		t.Errorf("stamp behind the binary must refuse even without a checklist: proceed=%v err=%v recorded=%v\n%s", proceed, err, g.recorded, out.String())
	}

	g = &fakeGate{hasData: true, acked: false, stamp: noChecklist, otherServe: true}
	out.Reset()
	proceed, _, err = checkDeployReadinessNaming(context.Background(), g, noChecklist, false, os.Stdin, &out)
	if err != nil || !proceed || strings.Contains(out.String(), "Deployment steps") {
		t.Errorf("a current stamp without a checklist proceeds with no prompt: proceed=%v err=%v\n%s", proceed, err, out.String())
	}
	if !strings.Contains(out.String(), "another aveloxis-serve") {
		t.Errorf("the other-serve note does not depend on the checklist either:\n%s", out.String())
	}

	g = &fakeGate{hasData: false, stamp: "0.0.0"}
	out.Reset()
	if proceed, _, err := checkDeployReadinessNaming(context.Background(), g, noChecklist, false, os.Stdin, &out); err != nil || !proceed || out.Len() != 0 {
		t.Errorf("a fresh fleet still starts silently: proceed=%v err=%v out=%q", proceed, err, out.String())
	}
	// Wiring: runDeployGate must not short-circuit on "no checklist"
	// before the evidence runs.
	body := srctest.StripGoComments(srctest.FuncBody(t, srctest.Read(t, "cmd/aveloxis/deploy_checklist.go"), "func runDeployGate("))
	if strings.Contains(body, "deployChecklistFor(") {
		t.Error("runDeployGate must always consult checkDeployReadiness on the store — the checklist short-circuit belongs inside it, after the evidence")
	}
}

// blockingGate blocks its FIRST query until the caller's context ends —
// the shape a concurrent `aveloxis migrate` produces. addColumnIfMissing
// issues its ALTERs unconditionally (server-side IF NOT EXISTS), so
// Postgres takes ACCESS EXCLUSIVE on collection_queue on EVERY migrate,
// and FleetHasCollectedData — the gate's FIRST call — queues behind it.
type blockingGate struct{ fakeGate }

func (b *blockingGate) FleetHasCollectedData(ctx context.Context) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

// L10 finding 2 (on round 11's own finding-4 fix). runDeployGate bounded
// the DIAL and then handed checkDeployReadiness a fresh unbounded
// context.Background(), so all four pre-prompt queries could block
// `start all` forever — before web and api ever launch, which is
// precisely what deployGateDialTimeout's own comment says the bound
// prevents. Not a regression (there was no bound at all before round
// 11) but the fix under-delivered against its own stated purpose.
func TestDeployGateBoundsItsPrePromptQueries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	var out bytes.Buffer
	start := time.Now()
	proceed, _, err := checkDeployReadinessNaming(ctx, &blockingGate{}, "0.29.4", false, nil, &out)
	elapsed := time.Since(start)

	if err == nil {
		t.Error("a pre-prompt query that outlives the bound must surface an error, not proceed silently")
	}
	if proceed {
		t.Error("a gate that could not read the fleet state must not report proceed=true (fail closed)")
	}
	if elapsed > 5*time.Second {
		t.Errorf("checkDeployReadiness took %v — the pre-prompt queries must honor the caller's deadline so `start all` reaches web and api", elapsed)
	}
}

// The counter-test, and the reason the bound cannot simply wrap the
// whole call: checkDeployReadiness blocks on the interactive `[y/N]`,
// and an operator who reads the checklist for longer than the query
// bound must still get their acknowledgement RECORDED. The prompt needs
// a real TTY (isInteractive is a char-device stat, so a pipe refuses
// before the prompt), so the contract is pinned where it lives —
// deployAckContext — rather than through a pty fixture.
func TestDeployAckContextSurvivesAnExpiredCaller(t *testing.T) {
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if expired.Err() == nil {
		t.Fatal("fixture: the caller's context should be done")
	}

	ackCtx, ackCancel := deployAckContext(expired)
	defer ackCancel()

	if ackCtx.Err() != nil {
		t.Error("deployAckContext must strip the caller's cancellation — an operator who reads the " +
			"checklist for longer than the pre-prompt query bound would otherwise lose the " +
			"acknowledgement they just gave")
	}
	if _, ok := ackCtx.Deadline(); !ok {
		t.Error("deployAckContext must still BOUND the write — an unbounded ack is the same hang one " +
			"statement later (the write takes its own locks)")
	}
}

// The wiring pin: runDeployGate must not hand the readiness check a
// fresh unbounded context.Background().
func TestRunDeployGateDoesNotPassAnUnboundedContext(t *testing.T) {
	src := srctest.Read(t, "cmd/aveloxis/deploy_checklist.go")
	body := srctest.StripGoComments(srctest.FuncBody(t, src, "func runDeployGate("))
	// PR #218 fix review r2 F3: this used to look for the unbounded call's
	// literal spelling, which the rename to checkDeployReadinessNaming made
	// unmatchable — so assert the POSITIVE shape instead: the one readiness
	// call's first argument is queryCtx, and queryCtx is the bounded one.
	// r8 F1: the bounds now live in openDeployGate, shared with
	// `deploy-checklist --pending`; runDeployGate's queryCtx is its result.
	const call = "checkDeployReadinessNaming("
	if n := strings.Count(body, call); n != 1 {
		t.Fatalf("runDeployGate must call %s exactly once (found %d); this pin reads its first argument", call, n)
	}
	arg, _, _ := strings.Cut(body[strings.Index(body, call)+len(call):], ",")
	if strings.TrimSpace(arg) != "queryCtx" || !strings.Contains(body, "queryCtx, closeGate, err := openDeployGate(cfgPath, deployGateDialTimeout)") {
		t.Errorf("runDeployGate must hand the readiness check queryCtx from openDeployGate, the bounded context (first argument is %q) — "+
			"an unbounded context lets a concurrent migrate's ACCESS EXCLUSIVE on collection_queue block `start all` "+
			"forever, before web and api ever launch (L10 finding 2)", strings.TrimSpace(arg))
	}
	opener := srctest.StripGoComments(srctest.FuncBody(t, src, "func openDeployGate("))
	if strings.Count(opener, "context.WithTimeout(context.Background(), bound)") != 2 ||
		!strings.Contains(opener, "db.NewPostgresStore(dialCtx,") {
		t.Error("openDeployGate must bound the dial AND the queries with deployGateDialTimeout (round-11 finding 4, L10 finding 2)")
	}
	check := srctest.StripGoComments(srctest.FuncBody(t, srctest.Read(t, "cmd/aveloxis/deploy_checklist.go"), "func checkDeployReadinessNaming(")) // the body since PR #218 fix review r1 F2
	if !strings.Contains(check, "deployAckContext(ctx)") {
		t.Error("RecordDeployAck must run on deployAckContext(ctx) — the caller's bound belongs to the " +
			"pre-prompt READS, and the operator's answer arrives after it has expired")
	}
}

// TestV02957ChecklistAppliesTheNewViewDefinition — v0.29.57. The release
// changes explorer_libyear_summary's DEFINITION (it now orders NULLS LAST).
// A view definition is applied only by a plain `aveloxis migrate`:
// `migrate --skip-views` skips the views entirely, `refresh-views`
// refreshes their data under the definition they already have, and serve
// never re-creates a view at startup. Deployed by the standard ladder, the
// new ordering never shipped — and heal-libyear, which raises the share of
// repos with no libyear, made the old ordering's problem worse. Found while
// writing the release notes, after nine review rounds had passed it.
//
// Scoped by meaning, not by map key (post-loop review finding 4): every
// checklist that carries the libyear heal is one an operator can use to
// cross v0.29.57, so each must also apply the definition — a later
// release that reuses the heal on a --skip-views ladder fails here.
func TestV02957ChecklistAppliesTheNewViewDefinition(t *testing.T) {
	if _, ok := deployChecklistFor("0.29.57"); !ok {
		t.Fatal("0.29.57 must have a deploy checklist")
	}
	examined := 0
	for version, steps := range deployChecklists {
		carriesHeal := false
		for _, s := range steps {
			if s.cmd == "aveloxis heal-libyear --apply" {
				carriesHeal = true
			}
		}
		if !carriesHeal {
			continue
		}
		examined++
		checkChecklistAppliesLibyearView(t, version, steps)
	}
	if examined == 0 {
		t.Fatal("no checklist carries `aveloxis heal-libyear --apply` — 0.29.57's must")
	}
}

func checkChecklistAppliesLibyearView(t *testing.T, version string, steps []deployStep) {
	t.Helper()
	migrateAt, verifyAt, healAt, refreshAt := -1, -1, -1, -1
	for i, s := range steps {
		switch {
		case s.cmd == "aveloxis migrate":
			migrateAt = i
		case strings.HasPrefix(s.cmd, "aveloxis migrate") && strings.Contains(s.cmd, "--skip-views"):
			t.Errorf("%s step %d is %q: --skip-views skips the view definitions, so explorer_libyear_summary keeps its old ordering", version, i+1, s.cmd)
		case strings.Contains(s.cmd, "pg_get_viewdef('aveloxis_data.explorer_libyear_summary')") && strings.Contains(s.cmd, "NULLS LAST"):
			verifyAt = i
		case s.cmd == "aveloxis heal-libyear --apply":
			healAt = i
		case s.cmd == "aveloxis refresh-views":
			refreshAt = i
		}
	}
	if migrateAt < 0 {
		t.Fatalf("%s needs a plain `aveloxis migrate` step — it is the only step that re-creates a view from its new definition", version)
	}
	// Post-loop review finding 3: migrate's view block is warn-only, so a
	// failed re-create exits 0 and stamps the schema. The checklist must
	// check the OUTCOME before the heals, not trust the exit status.
	if verifyAt < migrateAt || healAt < verifyAt {
		t.Errorf("%s needs a check that the new definition is in place between the migrate (step %d) and the heal (step %d); found it at step %d", version, migrateAt+1, healAt+1, verifyAt+1)
	}
	if healAt < migrateAt || refreshAt < healAt {
		t.Errorf("%s: order must be migrate (step %d) → heal-libyear --apply (step %d) → refresh-views (step %d): the migrate applies the definition, the heal changes the rows, and the refresh makes the view reflect them", version, migrateAt+1, healAt+1, refreshAt+1)
	}
}

// The 0.29.77 validity check tells the operator which ERROR line means a
// covering index was not built and the plain one was kept. The quoted
// text must be the message dropIndexOnceReplacementIsValid logs (round 8:
// the 0.29.57 view check has this pin, this step had none; round 7 had
// just reworded that line).
func TestV02977ValidityCheckQuotesARealLogLine(t *testing.T) {
	steps, _ := deployChecklistFor("0.29.77")
	var quote string
	for _, s := range steps {
		// The inherited 0.29.57 view check also says "must print 2"; this
		// is the step that counts the covering indexes.
		if !strings.Contains(s.cmd, "idx_issues_repo_created_reporter") {
			continue
		}
		m := regexp.MustCompile(`it logs '([^']+)'`).FindStringSubmatch(s.desc)
		if m == nil {
			t.Fatalf("the validity check must quote the log line a failed build leaves: %q", s.desc)
		}
		quote = m[1]
	}
	if quote == "" {
		t.Fatal("no 'must print 2' validity step in the 0.29.77 ladder")
	}
	body := srctest.FuncBody(t, srctest.StripGoComments(srctest.Read(t, "internal/db/migrate.go")), "func dropIndexOnceReplacementIsValid(")
	if !strings.Contains(body, `logger.Error("`+quote) {
		t.Errorf("the ladder quotes %q, which dropIndexOnceReplacementIsValid does not log at Error", quote)
	}
}

// The check step's description names the WARN a failed re-create logs. A
// renamed log line would leave the operator searching for text that is
// never printed, so the quoted text must exist in RunMigrations' view block.
func TestV02957ViewCheckQuotesARealLogLine(t *testing.T) {
	steps, _ := deployChecklistFor("0.29.57")
	const warn = "materialized view creation had errors"
	quoted := false
	for _, s := range steps {
		if strings.Contains(s.cmd, "pg_get_viewdef") && strings.Contains(s.desc, warn) {
			quoted = true
		}
	}
	if !quoted {
		t.Fatalf("the view-definition check must tell the operator which WARN means the re-create failed (%q)", warn)
	}
	// L10 pass finding 1: a bare `psql` connects with libpq defaults
	// (local socket, port 5432), not aveloxis.json's database block — on a
	// fleet whose database is elsewhere the check fails to connect or
	// answers for a different database. It must name every connection
	// field, each from a variable the operator sets that stops the command
	// when unset (Copilot on PR #210: `<host>`-style placeholders are shell
	// redirections, so the pasted line failed).
	// Every psql step, not only the view check (0.29.77 round 1: a bare
	// psql in the VACUUM step passed this pin because it was scoped to
	// pg_get_viewdef).
	for _, s := range steps {
		if !strings.Contains(s.cmd, "psql") {
			continue
		}
		for _, field := range []string{`-h "${PGHOST:?}"`, `-p "${PGPORT:?}"`, `-U "${PGUSER:?}"`, `-d "${PGDATABASE:?}"`} {
			if !strings.Contains(s.cmd, field) {
				t.Errorf("every psql step must connect with aveloxis.json's database block; %q is missing from %q", field, s.cmd)
			}
		}
		if !strings.Contains(s.desc, "aveloxis.json") {
			t.Errorf("a psql step's description must say where the connection values come from (aveloxis.json's database block): %q", s.desc)
		}
	}
	// Scoped to the branch a plain migrate takes: the create-if-missing
	// branch logs the same text, so a match anywhere in RunMigrations
	// survived renaming the one that matters (mutation proof, this round).
	body := srctest.StripGoComments(srctest.FuncBody(t, srctest.Read(t, "internal/db/migrate.go"), "func RunMigrations("))
	start := strings.Index(body, "case MatviewsRebuild:")
	if start < 0 {
		t.Fatal("RunMigrations has no `case MatviewsRebuild:` branch — the plain-migrate view block moved; re-scope this pin")
	}
	branch := body[start:]
	if end := strings.Index(branch, "case MatviewsIfMissing:"); end >= 0 {
		branch = branch[:end]
	} else {
		t.Fatal("cannot find the end of the MatviewsRebuild branch (`case MatviewsIfMissing:`)")
	}
	if !strings.Contains(branch, "CreateMaterializedViews(") {
		t.Fatal("the MatviewsRebuild branch no longer calls CreateMaterializedViews — re-scope this pin")
	}
	if !strings.Contains(branch, `logger.Warn("`+warn+`"`) {
		t.Errorf("a plain migrate's failed view re-create no longer logs %q — update the 0.29.57 checklist's view check to the line it logs now", warn)
	}
}

// Post-loop review finding 2: the deploy gate's refusal hardcoded
// `aveloxis migrate --skip-views` as "step 2", so an operator who ran
// `start all` first and did what the refusal said never applied 0.29.57's
// view definition. The gate now names the migrate step of the checklist it
// is enforcing; a version with no checklist keeps the standard one.
func TestDeployGateNamesThisReleasesMigrateStep(t *testing.T) {
	if got := ladderMigrateStep("0.29.57"); got != "aveloxis migrate" {
		t.Fatalf("ladderMigrateStep(0.29.57) = %q, want the checklist's plain migrate", got)
	}
	if got := ladderMigrateStep("0.29.3"); got != "aveloxis migrate --skip-views" {
		t.Errorf("ladderMigrateStep(0.29.3) = %q, want its checklist's `aveloxis migrate --skip-views`", got)
	}
	const noChecklist = "0.0.0-no-checklist"
	if got := ladderMigrateStep(noChecklist); got != "aveloxis migrate --skip-views" {
		t.Errorf("ladderMigrateStep(%s) = %q, want the standard ladder's step", noChecklist, got)
	}

	for _, skip := range []bool{false, true} {
		g := &fakeGate{hasData: true, stamp: "0.29.55"}
		var out bytes.Buffer
		if _, _, err := checkDeployReadinessNaming(context.Background(), g, "0.29.57", skip, os.Stdin, &out); err != nil {
			t.Fatal(err)
		}
		// Everything BEFORE the printed checklist is the gate's own advice;
		// the checklist itself (skip path) is covered by the test above.
		advice := out.String()
		if i := strings.Index(advice, "=== Deployment steps"); i >= 0 {
			advice = advice[:i]
		}
		if strings.Contains(advice, "--skip-views") {
			t.Errorf("skip=%v: the 0.29.57 gate must not send the operator to --skip-views:\n%s", skip, advice)
		}
		if !strings.Contains(advice, "(`aveloxis migrate`)") {
			t.Errorf("skip=%v: the 0.29.57 gate must name its checklist's plain `aveloxis migrate` as step 2:\n%s", skip, advice)
		}
	}
	if msg := startAbortMessage("0.29.57", ladderMigrateStep("0.29.57")); strings.Contains(msg, "--skip-views") || !strings.Contains(msg, "`aveloxis migrate`") {
		t.Errorf("start's abort line for 0.29.57 must name `aveloxis migrate`, not --skip-views:\n%s", msg)
	}
}

// L10 round 3 finding 5: the email_message-index precondition refusals in
// reconcile-repos and dedup-repos named `aveloxis migrate --skip-views`.
// Followed on an undeployed v0.29.57 binary, that stamps the schema around
// the release's view definitions, so they name db.DeployStepsAdvice.
func TestIndexPreconditionRefusalsNameTheDeploySteps(t *testing.T) {
	examined := 0
	for _, file := range []string{"cmd/aveloxis/reconcile_repos.go", "cmd/aveloxis/dedup_repos.go"} {
		src := srctest.StripGoComments(srctest.Read(t, file))
		if strings.Contains(src, "`aveloxis migrate --skip-views` on this binary first") {
			t.Errorf("%s: a precondition refusal still names `aveloxis migrate --skip-views`; use db.DeployStepsAdvice", file)
		}
		if n := strings.Count(src, `db.DeployStepsAdvice+" on this binary first`); n == 0 {
			t.Errorf("%s: the precondition refusal must send the operator to db.DeployStepsAdvice", file)
		} else {
			examined += n
		}
	}
	if examined < 2 {
		t.Errorf("found %d refusal sites using db.DeployStepsAdvice, want at least the reconcile-repos and dedup-repos refusals", examined)
	}

	// L10 round 4: the returned error is what cobra prints last on the
	// nonzero exit, so it carries the same advice as the ERROR log.
	reconcile := srctest.StripGoComments(srctest.FuncBody(t, srctest.Read(t, "cmd/aveloxis/reconcile_repos.go"), "func runReconcileRepos("))
	found := false
	for _, line := range strings.Split(reconcile, "\n") {
		if strings.Contains(line, "stranded repos refused for the email_message index precondition") {
			found = true
			if !strings.Contains(line, "db.DeployStepsAdvice") {
				t.Errorf("reconcile-repos' returned precondition error must pass db.DeployStepsAdvice: %s", strings.TrimSpace(line))
			}
		}
	}
	if !found {
		t.Error("cannot find reconcile-repos' returned precondition error — re-scope this pin")
	}
}

// L10 round 4 finding 1: dedup-repos' advice to run `migrate --skip-views`
// (to build the backstop index, and in the help's precondition) is reached
// BEFORE any deploy on two paths: the no-duplicates return comes before the
// index precondition, and the precondition checks index validity, never the
// schema stamp, so a v0.28.18+ fleet passes it on an undeployed binary.
// Every mention must therefore come AFTER the release's deploy steps.
//
// Round 5 made this a syntax-level check: the first version matched per
// source line, and a re-wrapped help line, a mention placed before the
// condition, and a message split across `+` literals all escaped it. Now
// every string expression in the file (a literal, or a chain of literals
// joined by `+`) is evaluated, split into paragraphs, whitespace-collapsed,
// and each `--skip-views` must have `deploy-checklist` earlier in its
// paragraph. Round 6 matched the flag alone (it exists only on migrate, so
// `migrate --no-wait --skip-views`, a `%s` for "migrate", and a literal cut
// off by a non-literal operand are all still seen) and split paragraphs on
// whitespace-only lines, not just "\n\n".
func TestDedupReposSendsTheDeployStepsFirst(t *testing.T) {
	strs := stringExpressionsIn(t, "cmd/aveloxis/dedup_repos.go")
	paragraphBreak := regexp.MustCompile(`\n[ \t]*\n`)
	const flag = "--skip-views"
	mentions := 0
	for _, str := range strs {
		for _, para := range paragraphBreak.Split(str, -1) {
			flat := strings.Join(strings.Fields(para), " ")
			for rest, offset := flat, 0; ; {
				i := strings.Index(rest, flag)
				if i < 0 {
					break
				}
				mentions++
				if !strings.Contains(flat[:offset+i], "deploy-checklist") {
					t.Errorf("dedup_repos.go names `migrate --skip-views` without the deploy steps before it:\n%s", flat)
				}
				offset += i + len(flag)
				rest = flat[offset:]
			}
		}
	}
	// The help's backstop paragraph, the no-duplicates INFO and the
	// next-steps INFO. (The precondition paragraph named `migrate
	// --skip-views` as a fallback until PR #218 fix review r4: it now
	// points at `deploy-checklist --pending`, whose last line names the
	// migrate.) Fewer means a mention was dropped or the scan stopped
	// seeing one; re-derive before lowering.
	srctest.MinCount(t, "`--skip-views` mentions in dedup_repos.go's strings", mentions, 3)
}

// stringExpressionsIn returns the value of every string expression in a Go
// file: each string literal, with chains of literals joined by `+`
// evaluated as one string (so a message split across lines is seen whole).
func stringExpressionsIn(t *testing.T, repoRelPath string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), repoRelPath, srctest.Read(t, repoRelPath), 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	ast.Inspect(f, func(n ast.Node) bool {
		e, ok := n.(ast.Expr)
		if !ok {
			return true
		}
		if v, ok := constStringExpr(e); ok {
			out = append(out, v)
			return false // its parts are already in v
		}
		return true
	})
	return out
}

// constStringExpr evaluates e when it is a string literal, or a chain of
// string literals joined by `+` (parenthesised or not). Anything else —
// an identifier, a call, a chain with a non-literal operand — reports false.
func constStringExpr(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind != token.STRING {
			return "", false
		}
		v, err := strconv.Unquote(x.Value)
		return v, err == nil
	case *ast.BinaryExpr:
		if x.Op != token.ADD {
			return "", false
		}
		l, ok := constStringExpr(x.X)
		if !ok {
			return "", false
		}
		r, ok := constStringExpr(x.Y)
		return l + r, ok
	case *ast.ParenExpr:
		return constStringExpr(x.X)
	}
	return "", false
}

// TestDeployChecklistCommandsHaveNoPlaceholders (Copilot on PR #210): an
// operator pastes these commands, and an unquoted `<host>` or `<database>`
// is a shell redirection, so the line fails before the command runs. The
// docs' shell fences are held to the same rule (srctest.AnglePlaceholder).
func TestDeployChecklistCommandsHaveNoPlaceholders(t *testing.T) {
	checked := 0
	for version, steps := range deployChecklists {
		for _, s := range steps {
			checked++
			if m := srctest.AnglePlaceholder.FindString(s.cmd); m != "" {
				t.Errorf("%s checklist: %q carries the placeholder %s — the operator pastes this line: use a quoted variable, or drop an argument the command reads from aveloxis.json", version, s.cmd, m)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no checklist step examined")
	}
}

// 0.29.77 round 4: the gate before the VACUUM waited for "schema
// migrations complete", which serve never writes on the ladder's own path
// (step 2 stamps the version, so the startup migrate fast-paths and returns
// before that log line). The line it waits for must be one the scheduler
// writes after the ready signal on BOTH paths — pinned by reachability in
// Scheduler.Run, not by the string existing somewhere.
func TestVacuumGateWaitsForALineServeWrites(t *testing.T) {
	var gate *deployStep
	for i := range v02977DeployChecklist {
		if strings.Contains(v02977DeployChecklist[i].cmd, "AVX_LOG_LINES:?") {
			gate = &v02977DeployChecklist[i]
		}
	}
	if gate == nil {
		t.Fatal("the 0.29.77 ladder has no log-count gate before the VACUUM")
	}
	m := regexp.MustCompile(`grep '([^']+)'`).FindStringSubmatch(gate.cmd)
	if m == nil {
		t.Fatalf("the gate greps a quoted line: %q", gate.cmd)
	}
	// The string must be a log MESSAGE at Info inside Run's body (round 5:
	// a bare literal would also match an attribute key such as "error",
	// which the migrate's own warnings write before it returns).
	run := srctest.FuncBody(t, srctest.StripGoComments(srctest.Read(t, "internal/scheduler/scheduler.go")), "func (s *Scheduler) Run(")
	if !strings.Contains(run, `Info("`+m[1]+`"`) {
		t.Errorf("the gate waits for %q, which Scheduler.Run does not log at Info (serve fast-paths its startup migrate on a stamped fleet, so a migrate log line never appears)", m[1])
	}
	if strings.Contains(gate.cmd, "schema migrations complete") {
		t.Error("the gate must not wait for a migrate log line: the fast path never writes it")
	}
}

// 0.29.77 round 2: the ladders were built by position (`prev[len-1]` is
// the start step) and 0.29.77 put a VACUUM after the start. Every ladder
// has exactly one `aveloxis start all`, and a builder finds it by cmd.
func TestEveryLadderStartsServeOnce(t *testing.T) {
	// The ladders built by the positional recipe (0.29.73 on) carry the
	// start step; older ladders predate it and have none.
	recipe := map[string]bool{"0.29.73": true, "0.29.74": true, "0.29.75": true, "0.29.76": true, "0.29.77": true, "0.29.78": true, "0.29.79": true, "0.29.80": true, "0.29.81": true, "0.29.82": true, "0.29.83": true, "0.29.84": true, "0.29.85": true, "0.29.86": true, "0.29.87": true, "0.29.88": true, "0.29.89": true, "0.29.90": true, "0.29.91": true, "0.29.92": true, "0.29.93": true, "0.29.94": true, "0.29.95": true, "0.29.96": true, "0.29.97": true, "0.29.98": true, "0.29.99": true, "0.29.100": true, "0.29.101": true, "0.29.102": true, "0.29.103": true, "0.29.104": true, "0.29.105": true, "0.29.106": true, "0.29.107": true, "0.29.108": true, "0.29.109": true, "0.29.110": true, "0.29.111": true, "0.29.112": true, "0.29.113": true, "0.29.114": true, "0.29.115": true, "0.29.116": true, "0.29.117": true, "0.29.118": true, "0.29.119": true, "0.29.120": true, "0.29.121": true, "0.29.122": true, "0.29.123": true, "0.29.124": true, "0.29.125": true, "0.29.126": true, "0.29.127": true, "0.29.128": true, "0.29.129": true, "0.29.130": true, "0.29.131": true, "0.29.132": true, "0.29.133": true, "0.29.134": true, "0.29.135": true, "0.29.136": true, "0.29.137": true, "0.29.138": true, "0.29.139": true, "0.29.140": true, "0.29.141": true, "0.29.142": true, "0.29.143": true, "0.29.144": true, "0.29.145": true, "0.29.146": true, "0.29.147": true, "0.29.148": true, "0.29.149": true, "0.29.150": true, "0.29.151": true, "0.29.152": true, "0.29.153": true, "0.29.154": true, "0.29.155": true, "0.29.156": true, "0.29.157": true, "0.29.158": true, "0.29.159": true, "0.29.160": true, "0.29.161": true, "0.29.162": true, "0.29.163": true, "0.29.164": true, "0.29.165": true, "0.29.166": true, "0.29.167": true, "0.29.168": true, "0.29.169": true, "0.29.170": true, "0.29.171": true, "0.29.172": true, "0.29.173": true, "0.29.174": true, "0.29.175": true, "0.29.176": true, "0.29.177": true, "0.29.178": true, "0.29.179": true, "0.29.180": true, "0.29.181": true, "0.29.182": true, "0.29.183": true, "0.29.184": true, "0.29.185": true, "0.29.186": true, "0.29.187": true, "0.29.188": true, "0.29.189": true, "0.29.190": true, "0.29.191": true, "0.29.192": true, "0.29.193": true, "0.29.194": true, "0.29.195": true, "0.29.196": true, "0.29.197": true, "0.29.198": true, "0.29.199": true, "0.29.200": true, "0.29.201": true, "0.29.202": true, "0.29.203": true, "0.29.204": true, "0.29.205": true, "0.29.206": true, "0.29.207": true, "0.29.208": true, "0.29.209": true, "0.29.210": true, "0.29.211": true, "0.29.212": true, "0.29.213": true, "0.29.214": true, "0.29.215": true, "0.29.216": true, "0.29.217": true, "0.29.218": true, "0.29.219": true, "0.29.220": true, "0.29.221": true, "0.29.222": true, "0.29.223": true, "0.29.224": true, "0.29.225": true, "0.29.226": true, "0.29.227": true, "0.29.228": true, "0.29.229": true, "0.29.230": true, "0.29.231": true, "0.29.232": true, "0.29.233": true, "0.29.234": true, "0.29.235": true, "0.29.236": true, "0.29.237": true, "0.29.238": true, "0.29.239": true, "0.29.240": true, "0.29.241": true, "0.29.242": true, "0.29.243": true, "0.29.244": true, "0.29.245": true, "0.29.246": true, "0.29.247": true, "0.29.248": true, "0.29.249": true, "0.29.250": true, "0.29.251": true, "0.29.252": true, "0.29.253": true, "0.29.254": true, "0.29.255": true, "0.29.256": true, "0.29.257": true, "0.29.258": true, "0.29.259": true, "0.29.260": true, "0.29.261": true, "0.29.262": true, "0.29.263": true, "0.29.264": true, "0.29.265": true, "0.29.266": true, "0.29.267": true, "0.29.268": true, "0.29.269": true, "0.29.270": true, "0.29.271": true, "0.29.272": true, "0.29.273": true, "0.29.274": true, "0.29.275": true, "0.29.276": true, "0.29.277": true, "0.29.278": true, "0.29.279": true, "0.29.280": true, "0.29.281": true, "0.29.282": true, "0.29.283": true, "0.29.284": true, "0.29.285": true, "0.29.286": true, "0.29.287": true, "0.29.288": true, "0.29.289": true, "0.29.290": true, "0.29.291": true, "0.29.292": true, "0.29.293": true, "0.29.294": true, "0.29.295": true, "0.29.296": true, "0.29.297": true, "0.29.298": true, "0.29.299": true, "0.29.300": true, "0.29.301": true, "0.29.302": true, "0.29.303": true, "0.29.304": true, "0.29.305": true, "0.29.306": true, "0.29.307": true, "0.29.308": true, "0.29.309": true, "0.29.310": true, "0.29.311": true, "0.29.312": true, "0.29.313": true, "0.29.314": true, "0.29.315": true, "0.29.316": true, "0.29.317": true, "0.29.318": true, "0.29.319": true, "0.29.320": true, "0.29.321": true, "0.29.322": true, "0.29.323": true, "0.29.324": true, "0.29.325": true, "0.29.326": true, "0.29.327": true, "0.29.328": true, "0.29.329": true, "0.29.330": true, "0.29.331": true, "0.29.332": true, "0.29.333": true, "0.29.334": true, "0.29.335": true, "0.29.336": true, "0.29.337": true, "0.29.338": true, "0.29.339": true, "0.30.0": true, "0.30.1": true, "0.30.2": true, "0.30.3": true, "0.30.4": true, "0.30.5": true}
	for version, steps := range deployChecklists {
		n := 0
		for _, s := range steps {
			if s.cmd == "aveloxis start all" {
				n++
			}
		}
		if recipe[version] && n != 1 {
			t.Errorf("ladder %s has %d `aveloxis start all` steps, want exactly 1", version, n)
		}
		if n > 1 {
			t.Errorf("ladder %s has %d `aveloxis start all` steps (a builder glued a start onto another step?)", version, n)
		}
	}
	if !recipe[db.ToolVersion] {
		t.Errorf("the current ladder %s must be in the recipe list above", db.ToolVersion)
	}
}

// A backgrounded psql must never prompt (final whole-PR review D3): a
// password prompt from a background job stops it (SIGTTIN), so the step
// reads as started while nothing runs and its log stays empty. -w makes a
// missing password an immediate error in the log; the step must say where
// the password comes from.
func TestBackgroundedPsqlNeverPrompts(t *testing.T) {
	seen := 0
	for v := range deployChecklists {
		steps, _ := deployChecklistFor(v)
		for _, s := range steps {
			cmd := strings.TrimSpace(s.cmd)
			if !strings.Contains(cmd, "psql") || !strings.HasSuffix(cmd, "&") {
				continue
			}
			seen++
			if !strings.Contains(cmd, "psql -w ") {
				t.Errorf("%s: a backgrounded psql must run with -w: %q", v, cmd)
			}
			if !strings.Contains(s.desc, "~/.pgpass") || !strings.Contains(s.desc, "PGPASSWORD") {
				t.Errorf("%s: the backgrounded psql step must say the password comes from ~/.pgpass or PGPASSWORD", v)
			}
		}
	}
	if seen == 0 {
		t.Fatal("no backgrounded psql step found; the scan is not seeing the ladders")
	}
}

// The 0.29.79 start note names the two lines the stamp clear logs; each
// quote must be that line's message at its level.
func TestV02979StartNoteQuotesRealLogLines(t *testing.T) {
	steps, _ := deployChecklistFor("0.29.79")
	var desc string
	for _, s := range steps {
		if s.cmd == "aveloxis start all" {
			desc = s.desc
		}
	}
	body := srctest.FuncBody(t, srctest.StripGoComments(srctest.Read(t, "internal/collector/facade.go")), "func (f *FacadeCollector) invalidateUnrecordedDaily(")
	for _, q := range []struct{ level, quote string }{
		{"Info", "daily commit counts marked incomplete"},
		{"Error", "could not clear the daily commit counts' completeness stamp"},
	} {
		if !strings.Contains(desc, q.quote) {
			t.Errorf("the 0.29.79 start note must quote %q", q.quote)
		}
		if !strings.Contains(body, "logger."+q.level+`("`+q.quote) {
			t.Errorf("invalidateUnrecordedDaily does not log %q at %s", q.quote, q.level)
		}
	}
}

// The 0.29.82 start note names the line the session-token hash migration
// logs; the quote must be that Info message.
func TestV02982StartNoteQuotesARealLogLine(t *testing.T) {
	steps, _ := deployChecklistFor("0.29.82")
	var desc string
	for _, s := range steps {
		if s.cmd == "aveloxis start all" {
			desc = s.desc
		}
	}
	const quote = "column added and its one-time stamp applied"
	if !strings.Contains(desc, "'"+quote+"'") {
		t.Fatalf("the 0.29.82 start note must quote %q", quote)
	}
	body := srctest.FuncBody(t, srctest.StripGoComments(srctest.Read(t, "internal/db/migrate.go")), "func addColumnWithOneTimeStamp(")
	if !strings.Contains(body, `logger.Info("`+quote+`"`) {
		t.Errorf("addColumnWithOneTimeStamp does not log %q at Info", quote)
	}
}

// The 0.29.82 ASVS review A4 (V7.4.2): the account-takeover remediation
// ends the account's sessions; since 0.29.82 it must also revoke the API
// tokens the account holds and the ones it granted (a token the intruder
// minted outlives a session delete).
func TestTakeoverRemediationRevokesAPITokens(t *testing.T) {
	steps, _ := deployChecklistFor("0.29.69")
	var desc string
	for _, s := range steps {
		if strings.Contains(s.desc, "end the account's sessions") {
			desc = s.desc
		}
	}
	if desc == "" {
		t.Fatal("the takeover remediation step is missing")
	}
	for _, want := range []string{
		"UPDATE aveloxis_ops.api_tokens SET revoked_at = NOW() WHERE user_id = N AND revoked_at IS NULL",
		"created_by = N",
	} {
		if !strings.Contains(desc, want) {
			t.Errorf("the takeover remediation must include %q", want)
		}
	}
}

// sessionDeleteRE is a delete of session tokens in any spelling.
var sessionDeleteRE = regexp.MustCompile(`(?i)delete\s+from\s+(aveloxis_ops\.)?user_session_tokens\b`)

// Copilot review 5476192626 on PR #228: a session delete must take the
// refresh_tokens rows that reference it (an Augur carry-over), or it fails
// on the foreign key. Every checklist text that deletes sessions, in every
// release's checklist, deletes them together.
func TestChecklistSessionDeletesTakeRefreshRows(t *testing.T) {
	examined := 0
	for version := range deployChecklists {
		steps, _ := deployChecklistFor(version)
		for _, s := range steps {
			for _, text := range []string{s.cmd, s.desc} {
				// v0.29.91: any spelling (case, spacing, without the schema
				// prefix), and EACH session delete carries its own refresh
				// delete — one refresh delete no longer excuses a second
				// session delete in the same step.
				sessions := len(sessionDeleteRE.FindAllString(text, -1))
				if sessions == 0 {
					continue
				}
				examined += sessions
				if refresh := strings.Count(text, "DELETE FROM aveloxis_ops.refresh_tokens WHERE user_session_token IN (SELECT token FROM gone)"); refresh < sessions {
					t.Fatalf("%s: %d session delete(s), %d with their refresh rows: %.200s", version, sessions, refresh, text)
				}
			}
		}
	}
	if examined == 0 {
		t.Fatal("no checklist deletes sessions; the takeover remediation should")
	}
	// L10 round 1 on 0.29.85: the operator docs too (api.md told operators
	// to delete user_session_tokens rows by hand). Every line that deletes
	// sessions carries the refresh-row delete.
	docsExamined := 0
	err := filepath.WalkDir("../../docs", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == "_build" {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".md") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		// One paragraph or list item at a time, its lines joined: an
		// instruction wraps across lines.
		var items []string
		for _, para := range strings.Split(string(b), "\n\n") {
			items = append(items, strings.Split(para, "\n- ")...)
		}
		for _, item := range items {
			line := strings.Join(strings.Fields(item), " ")
			low := strings.ToLower(line)
			if strings.Contains(low, "delete from aveloxis_ops.user_session_tokens") || strings.Contains(low, "delete rows from") && strings.Contains(low, "user_session_tokens") {
				docsExamined++
				if !strings.Contains(line, "DELETE FROM aveloxis_ops.refresh_tokens WHERE user_session_token IN (SELECT token FROM gone)") {
					t.Errorf("%s: a session delete without its refresh rows: %.200s", path, line)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if docsExamined == 0 {
		t.Fatal("no doc gives the session delete; api.md's Authentication section should")
	}
}
