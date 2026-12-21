// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"log/slog"
	"sync"
	"time"
)

// jobSlots records each running job's start and current phase (worklist
// item 77, observation only): a 10-hour facade held a slot with nothing
// logged between "job started" and its end, and "job interrupted" did not
// say how long the job had run. The zero value is ready to use.
//
// 0.30.4 (worklist §20 item 3): each slot also keeps the time spent in each
// phase, for the job-complete line. The 5-minute samples showed where slot
// time goes in aggregate (15% in "prelim", which logged no duration); the
// per-job times say which jobs.
type jobSlots struct {
	mu sync.Mutex
	m  map[int64]*jobSlot // repo_id → slot
	// now is the clock (nil: time.Now), a seam for the phase-time test.
	now func() time.Time
}

type jobSlot struct {
	start time.Time
	phase string
	// phaseStart is when the current phase began; spent holds the time of
	// each phase already left, and order the phases in the order the job
	// first entered them.
	phaseStart time.Time
	spent      map[string]time.Duration
	order      []string
}

// phaseTime is one phase's total time in one job.
type phaseTime struct {
	phase string
	d     time.Duration
}

func (j *jobSlots) clock() time.Time {
	if j.now != nil {
		return j.now()
	}
	return time.Now()
}

func (j *jobSlots) beginAt(repoID int64, start time.Time) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.m == nil {
		j.m = make(map[int64]*jobSlot)
	}
	j.m[repoID] = &jobSlot{start: start, phase: "prelim", phaseStart: start,
		spent: map[string]time.Duration{}, order: []string{"prelim"}}
}

func (j *jobSlots) setPhase(repoID int64, phase string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if s, ok := j.m[repoID]; ok {
		now := j.clock()
		s.spent[s.phase] += now.Sub(s.phaseStart)
		if _, seen := s.spent[phase]; !seen { // the phase just left is in spent, so a repeat of it is seen
			s.order = append(s.order, phase)
		}
		s.phase, s.phaseStart = phase, now
	}
}

// phaseTimes is the time the job has spent in each phase so far, the current
// one counted up to now, in the order the job first entered them (nil when
// the job is not registered).
func (j *jobSlots) phaseTimes(repoID int64) []phaseTime {
	j.mu.Lock()
	defer j.mu.Unlock()
	s, ok := j.m[repoID]
	if !ok {
		return nil
	}
	now := j.clock()
	out := make([]phaseTime, 0, len(s.order))
	for _, p := range s.order {
		d := s.spent[p]
		if p == s.phase {
			d += now.Sub(s.phaseStart)
		}
		out = append(out, phaseTime{phase: p, d: d})
	}
	return out
}

func (j *jobSlots) end(repoID int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.m, repoID)
}

// elapsed is how long the job has run (0 when it is not registered).
func (j *jobSlots) elapsed(repoID int64) time.Duration {
	j.mu.Lock()
	defer j.mu.Unlock()
	if s, ok := j.m[repoID]; ok {
		return time.Since(s.start)
	}
	return 0
}

// log writes one INFO line: the active slots, how many are in each phase,
// and the oldest one — the head-of-line question (which job has held its
// slot longest, and doing what). Nothing when no job runs.
func (j *jobSlots) log(logger *slog.Logger) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(j.m) == 0 {
		return
	}
	perPhase := map[string]int{}
	var oldestID int64
	var oldest *jobSlot
	for id, s := range j.m {
		perPhase[s.phase]++
		if oldest == nil || s.start.Before(oldest.start) {
			oldestID, oldest = id, s
		}
	}
	phases := make([]any, 0, 2*len(perPhase))
	for p, n := range perPhase {
		phases = append(phases, slog.Int(p, n))
	}
	logger.Info("collection slots",
		"active", len(j.m),
		"oldest_repo_id", oldestID, "oldest_phase", oldest.phase,
		"oldest_age", time.Since(oldest.start).Round(time.Second),
		slog.Group("per_phase", phases...))
}
