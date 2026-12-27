// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// A release's note is put in front of the text its step already carried from
// the releases before it (withNoteOn). Until 0.30.4 nothing kept the two
// apart: a note that did not end in a space ran into the next one ("...
// Nothing to run by hand.0.30.3: ..."), in 104 of the 251 ladders built that
// way. Those ladders are released, and the text their operators saw is frozen
// (testdata/deploy_ladder_digests.txt), so they stay as they are. From 0.30.4
// on, a release's own note ends in white space.
func TestANoteSince0304IsKeptApartFromTheTextBeforeIt(t *testing.T) {
	const lastFrozen = "0.30.3"
	prev := deployChecklists[lastFrozen]
	if len(prev) == 0 {
		t.Fatalf("no ladder for %s: the release this rule starts after is gone from deployChecklists", lastFrozen)
	}
	examined := 0
	for _, vs := range deployStepsFrom(lastFrozen, false, db.ToolVersion) {
		for _, st := range vs.steps {
			for _, old := range prev {
				if old.cmd != st.cmd {
					continue
				}
				note, grew := noteInFrontOf(st.desc, old.desc)
				if !grew {
					continue
				}
				examined++
				if !endsInWhiteSpace(note) {
					t.Errorf("%s, step `%s`: the note runs into the text of the release before it (%q directly followed by %q) — end the note with a space",
						vs.version, st.cmd, lastRunes(note, 30), firstRunes(old.desc, 30))
				}
			}
		}
		prev = vs.steps
	}
	// The denominator: at least 0.30.4's own note on its start step.
	srctest.MinCount(t, "notes since 0.30.4 that were put in front of earlier text", examined, 1)
}

// noteInFrontOf reports the text a newer description has in front of an
// older one, and whether the newer one is the older one with text in front.
// A step whose description did not change, or that had none before, carries
// no boundary to judge.
func noteInFrontOf(newer, older string) (string, bool) {
	if older == "" || len(newer) <= len(older) || !strings.HasSuffix(newer, older) {
		return "", false
	}
	return newer[:len(newer)-len(older)], true
}

func endsInWhiteSpace(s string) bool {
	r, _ := utf8.DecodeLastRuneInString(s)
	return unicode.IsSpace(r)
}

func firstRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

func lastRunes(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[len(r)-n:])
	}
	return s
}

func TestNoteInFrontOfReadsOnlyAGrownDescription(t *testing.T) {
	for _, c := range []struct {
		newer, older, note string
		grew               bool
	}{
		{"1.0.1: new. old note", "old note", "1.0.1: new. ", true},
		{"1.0.1: new.old note", "old note", "1.0.1: new.", true},
		{"old note", "old note", "", false},             // unchanged
		{"1.0.1: first note", "", "", false},            // nothing before it
		{"old note 1.0.1: new.", "old note", "", false}, // the old text is not at the end
		{"another text", "old note", "", false},
	} {
		note, grew := noteInFrontOf(c.newer, c.older)
		if note != c.note || grew != c.grew {
			t.Errorf("noteInFrontOf(%q, %q) = %q, %v; want %q, %v", c.newer, c.older, note, grew, c.note, c.grew)
		}
	}
	for s, want := range map[string]bool{"by hand. ": true, "by hand.\n": true, "by hand.": false, "": false} {
		if got := endsInWhiteSpace(s); got != want {
			t.Errorf("endsInWhiteSpace(%q) = %v, want %v", s, got, want)
		}
	}
}
