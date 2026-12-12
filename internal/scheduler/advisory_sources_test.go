// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
)

type fakeSourceStore struct {
	mu       sync.Mutex
	due      map[string]bool
	dueErr   error
	asked    map[string]time.Duration
	failed   []string
	skipped  []string
	bounded  []string
	holdEnds map[string]bool
	// bounds: the bound each source's hold was measured against.
	bounds map[string]time.Duration
}

func (f *fakeSourceStore) AdvisorySourceDue(_ context.Context, source string, every time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.asked == nil {
		f.asked = map[string]time.Duration{}
	}
	f.asked[source] = every
	return f.due[source], f.dueErr
}

func (f *fakeSourceStore) NoteAdvisorySourceFailure(_ context.Context, source string) error {
	f.failed = append(f.failed, source)
	return nil
}

func (f *fakeSourceStore) NoteAdvisorySourceSkipped(_ context.Context, source string) error {
	f.skipped = append(f.skipped, source)
	return nil
}

func (f *fakeSourceStore) EndAdvisorySourceHoldAfter(_ context.Context, source string, bound time.Duration) (bool, error) {
	f.bounded = append(f.bounded, source)
	if f.bounds == nil {
		f.bounds = map[string]time.Duration{}
	}
	f.bounds[source] = bound
	return f.holdEnds[source], nil
}

// One pass over the sources: a source that is due is loaded, one that is
// not is left; a failure is noted for the backoff and does not stop the
// others; a file already applied counts as looked at; the hold's bound is
// applied to every source, due or not.
func TestAdvisorySourcePass(t *testing.T) {
	store := &fakeSourceStore{due: map[string]bool{"kev": true, "epss": true, "cve": false, "euvd": true}}
	var ran []string
	plan := func(source string, every time.Duration, out collector.EnrichOutcome, err error) advisorySourcePlan {
		return advisorySourcePlan{source: source, every: every, load: func(context.Context) (collector.EnrichOutcome, error) {
			ran = append(ran, source)
			return out, err
		}}
	}
	boom := &net.OpError{Op: "dial", Err: errors.New("refused")}
	plans := []advisorySourcePlan{
		plan("kev", 24*time.Hour, collector.EnrichOutcome{Source: "kev", Stamp: "v2"}, nil),
		plan("epss", 24*time.Hour, collector.EnrichOutcome{}, boom),
		plan("cve", 7*24*time.Hour, collector.EnrichOutcome{}, nil),
		plan("euvd", 24*time.Hour, collector.EnrichOutcome{Source: "euvd", Skipped: "the source's file is the one already applied", Stamp: "v1"}, nil),
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// One file was applied (kev): a failed load, a source that is not due
	// and a file already applied are not, and it is an applied file that
	// asks the package views to refresh.
	// The hold's bound is its own value, unlike every source's interval
	// here, so that a pass handing an interval (or nothing) for it shows.
	const holdBound = 36 * time.Hour
	if n := advisorySourcePass(context.Background(), store, logger, plans, holdBound); n != 1 {
		t.Errorf("the pass reports %d files applied, want 1", n)
	}
	// Review round 7: nothing held the bound handed to the store, and a
	// pass that handed 0 would end every first-load hold at once, which
	// is what lets a catalogue's first load through as a backlog.
	for _, source := range []string{"kev", "epss", "cve", "euvd"} {
		if got, measured := store.bounds[source]; !measured || got != holdBound {
			t.Errorf("%s: its first-load hold was measured against %v (measured %v), want the configured bound %v", source, got, measured, holdBound)
		}
	}

	if want := []string{"kev", "epss", "euvd"}; !reflect.DeepEqual(ran, want) {
		t.Errorf("loaded %v, want %v: the source that is not due is left, and a failure does not stop the next", ran, want)
	}
	if !reflect.DeepEqual(store.failed, []string{"epss"}) {
		t.Errorf("failures noted for %v, want epss", store.failed)
	}
	if !reflect.DeepEqual(store.skipped, []string{"euvd"}) {
		t.Errorf("skips noted for %v, want euvd", store.skipped)
	}
	if store.asked["cve"] != 7*24*time.Hour || store.asked["kev"] != 24*time.Hour {
		t.Errorf("intervals asked: %v", store.asked)
	}
	if want := []string{"kev", "epss", "cve", "euvd"}; !reflect.DeepEqual(store.bounded, want) {
		t.Errorf("the hold's bound was applied to %v, want every source %v", store.bounded, want)
	}

	// A source another process holds is neither a failure nor a look.
	store = &fakeSourceStore{due: map[string]bool{"kev": true}}
	advisorySourcePass(context.Background(), store, logger, []advisorySourcePlan{
		plan("kev", time.Hour, collector.EnrichOutcome{Source: "kev", Skipped: collector.EnrichBusy}, nil)}, time.Hour)
	if len(store.failed) != 0 || len(store.skipped) != 0 {
		t.Errorf("a busy source: failed %v skipped %v, want neither", store.failed, store.skipped)
	}
	// A shutdown mid-pass notes no failure and loads nothing further.
	ctx, cancel := context.WithCancel(context.Background())
	store = &fakeSourceStore{due: map[string]bool{"kev": true, "epss": true}}
	ran = nil
	advisorySourcePass(ctx, store, logger, []advisorySourcePlan{
		{source: "kev", every: time.Hour, load: func(context.Context) (collector.EnrichOutcome, error) {
			ran = append(ran, "kev")
			cancel()
			return collector.EnrichOutcome{}, context.Canceled
		}},
		plan("epss", time.Hour, collector.EnrichOutcome{}, nil)}, time.Hour)
	if !reflect.DeepEqual(ran, []string{"kev"}) || len(store.failed) != 0 {
		t.Errorf("after a shutdown: ran %v, failures %v", ran, store.failed)
	}
}

// A failed load is reported by the stage it stopped at (VA-3, round 1 of
// the chunk-2 review): "nothing was cleared" only for a load that stopped
// before its apply. The collector's half, that a lock lost after the apply
// (lostAt 2) carries ErrEnrichApplied and a failed apply
// ErrEnrichApplyStopped, is TestALoadStopsWhereItsSourceLockIsLost; here
// each stage's error reaches the loop's line, and every one is still a
// failure for the backoff.
func TestAdvisorySourceFailuresAreWordedByTheirStage(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := slog.New(slog.NewTextHandler(&lockedWriter{w: &buf, mu: &mu}, nil))
	errs := map[string]error{
		"kev":  &net.OpError{Op: "dial", Err: errors.New("refused")}, // before the apply
		"epss": fmt.Errorf("loading source epss: its apply stopped before it completed: %w", collector.ErrEnrichApplyStopped),
		"euvd": fmt.Errorf("source euvd: its lock could not be confirmed held after the apply: %w", collector.ErrEnrichApplied),
	}
	store := &fakeSourceStore{due: map[string]bool{"kev": true, "epss": true, "euvd": true}}
	var plans []advisorySourcePlan
	for _, source := range []string{"kev", "epss", "euvd"} {
		err := errs[source]
		plans = append(plans, advisorySourcePlan{source: source, every: time.Hour, load: func(context.Context) (collector.EnrichOutcome, error) {
			return collector.EnrichOutcome{}, err
		}})
	}
	if n := advisorySourcePass(context.Background(), store, logger, plans, time.Hour); n != 0 {
		t.Errorf("the pass reports %d files applied; every load failed", n)
	}
	if want := []string{"kev", "epss", "euvd"}; !reflect.DeepEqual(store.failed, want) {
		t.Errorf("failures noted for %v, want %v", store.failed, want)
	}
	mu.Lock()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	mu.Unlock()
	lineOf := func(source string) string {
		for _, l := range lines {
			if strings.Contains(l, "source="+source+" ") {
				return l
			}
		}
		t.Fatalf("no line for %s in:\n%s", source, strings.Join(lines, "\n"))
		return ""
	}
	if l := lineOf("kev"); !strings.Contains(l, "nothing was cleared") {
		t.Errorf("a load that stopped before its apply: %s; want it to say nothing was cleared", l)
	}
	for _, source := range []string{"epss", "euvd"} {
		if l := lineOf(source); strings.Contains(l, "nothing was cleared") || !strings.Contains(l, "clears included") {
			t.Errorf("%s stopped at or after its apply: %s; want the line to say what was applied stays, not that nothing was cleared", source, l)
		}
	}
	if l := lineOf("euvd"); !strings.Contains(l, "was applied") {
		t.Errorf("a load whose apply completed: %s; want it to say the file was applied", l)
	}
	if l := lineOf("epss"); !strings.Contains(l, "stopped before it completed") {
		t.Errorf("a load whose apply stopped: %s; want it to say so", l)
	}
}

// lockedWriter serialises a log handler's writes into one buffer.
type lockedWriter struct {
	w  *bytes.Buffer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// The knobs, from aveloxis.json to the plans the loop runs: which sources,
// how often, with which guard and working directory.
func TestAdvisorySourceKnobs(t *testing.T) {
	load := func(collection string) (*config.Config, error) {
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(`{"collection": `+collection+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		return config.Load(path)
	}
	names := func(plans []advisorySourcePlan) string {
		var out []string
		for _, p := range plans {
			out = append(out, p.source+"@"+p.every.String())
		}
		return strings.Join(out, " ")
	}
	cfg, err := load(`{}`)
	if err != nil {
		t.Fatal(err)
	}
	plans, opts := advisorySourcePlans(&cfg.Collection, nil, slog.Default(), "/work")
	if got, want := names(plans), "kev@24h0m0s epss@24h0m0s cve@168h0m0s"; got != want {
		t.Errorf("default plans: %s, want %s", got, want)
	}
	if opts.Guard != (db.ClearGuard{Share: 0.05, Min: 20}) || opts.WorkDir != "/work" {
		t.Errorf("default options: %+v", opts)
	}
	cfg, err = load(`{"exploited_catalogues": ["euvd", "kev"], "epss_scores": false, "cve_records_days": 0,
		"advisory_source_hours": 6, "source_clear_share_percent": 50, "source_clear_min": 3}`)
	if err != nil {
		t.Fatal(err)
	}
	plans, opts = advisorySourcePlans(&cfg.Collection, nil, slog.Default(), "")
	if got, want := names(plans), "kev@6h0m0s euvd@6h0m0s"; got != want {
		t.Errorf("configured plans: %s, want %s", got, want)
	}
	if opts.Guard != (db.ClearGuard{Share: 0.5, Min: 3}) {
		t.Errorf("configured guard: %+v", opts.Guard)
	}
	if cfg, err = load(`{"exploited_catalogues": []}`); err != nil || names(firstOf(advisorySourcePlans(&cfg.Collection, nil, slog.Default(), ""))) != "epss@24h0m0s cve@168h0m0s" {
		t.Errorf("an empty catalogue list: %v", err)
	}
	for _, bad := range []string{
		`{"exploited_catalogues": ["nvd"]}`, `{"exploited_catalogues": ["kev", "kev"]}`,
		`{"cve_records_days": -1}`, `{"cve_records_days": 91}`,
		`{"advisory_source_hours": 0}`, `{"advisory_source_hours": 169}`,
		`{"likely_upper_percent": 0}`, `{"likely_upper_percent": 101}`, `{"likely_lower_percent": -1}`,
		`{"likely_upper_percent": 5, "likely_lower_percent": 6}`,
		`{"source_clear_share_percent": 0}`, `{"source_clear_share_percent": 101}`, `{"source_clear_min": 0}`,
	} {
		if _, err := load(bad); err == nil {
			t.Errorf("%s was loaded", bad)
		}
	}
	// The band's boundary: lower equal to upper is a band of no width, and
	// is allowed.
	if cfg, err := load(`{"likely_upper_percent": 20, "likely_lower_percent": 20}`); err != nil {
		t.Errorf("lower equal to upper: %v", err)
	} else if u, l := cfg.Collection.LikelyBand(); u != 0.2 || l != 0.2 {
		t.Errorf("band %v %v", u, l)
	}
}

func firstOf(plans []advisorySourcePlan, _ collector.EnrichOptions) []advisorySourcePlan {
	return plans
}
