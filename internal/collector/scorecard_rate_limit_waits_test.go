// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// The lines below are scorecard's own, as scorecard v5.6.0 wrote them to its
// standard error on a production host (the tail a failed attempt's error
// carries). The binary holds the two format strings
// "Rate limit exceeded. Waiting %s to retry..." and
// "Retry-After header set. Waiting %s to retry...", and after each sleep it
// writes the matching "... Retrying..." line.
const (
	scorecardPrimaryWaitLine   = `time="2026-12-19T22:24:48Z" level=info msg="Rate limit exceeded. Waiting 21m40.887956718s to retry..."`
	scorecardPrimaryWaitLine2  = `time="2026-12-19T23:30:18Z" level=info msg="Rate limit exceeded. Waiting 19m23.757970895s to retry..."`
	scorecardPrimaryRetryLine  = `time="2026-11-17T19:53:43Z" level=info msg="Rate limit exceeded. Retrying..."`
	scorecardPastResetWaitLine = `time="2026-11-17T19:53:43Z" level=info msg="Rate limit exceeded. Waiting -907.027916ms to retry..."`
	scorecardRetryAfterLine    = `time="2026-12-15T03:54:10Z" level=info msg="Retry-After header set. Waiting 1m0s to retry..."`
	scorecardRetryAfterDone    = `time="2026-12-15T03:55:10Z" level=info msg="Retry-After header set. Retrying..."`
)

func TestAnnouncesRateLimitWaitReadsScorecardsOwnLines(t *testing.T) {
	for _, tc := range []struct {
		name string
		line string
		want bool
	}{
		{"a wait for the primary limit's reset", scorecardPrimaryWaitLine, true},
		{"another, with a different length", scorecardPrimaryWaitLine2, true},
		{"a wait announced for a reset already past", scorecardPastResetWaitLine, true},
		{"a wait for a Retry-After header", scorecardRetryAfterLine, true},
		{"the line after the primary wait", scorecardPrimaryRetryLine, false},
		{"the line after the Retry-After wait", scorecardRetryAfterDone, false},
		{"another tool's words about a rate limit", "rate limit exceeded for installation", false},
		{"the phrase in another case", `msg="rate limit exceeded. waiting 5s to retry..."`, false},
		{"the phrase without its last space", `msg="Rate limit exceeded. Waiting"`, false},
		{"a failure that names the limit", `Skipping https://github.com/o/r: run: repo unreachable: GET https://api.github.com/repos/o/r: 403 API rate limit exceeded`, false},
		{"nothing", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := announcesRateLimitWait([]byte(tc.line)); got != tc.want {
				t.Errorf("announcesRateLimitWait(%q) = %v, want %v", tc.line, got, tc.want)
			}
		})
	}
}

// countWaits streams text through a counter in the given chunks.
func countWaits(chunks ...string) (count, held int) {
	c := &rateLimitWaitCounter{}
	for _, chunk := range chunks {
		n, err := c.Write([]byte(chunk))
		if n != len(chunk) || err != nil {
			return -1, -1 // a writer that refuses would stop the subprocess's copy
		}
		if len(c.carry) > held {
			held = len(c.carry)
		}
	}
	return c.Count(), held
}

func TestRateLimitWaitCounterCountsLines(t *testing.T) {
	const noise = "Starting [Maintained]\nFinished [Maintained]\n"
	for _, tc := range []struct {
		name string
		text string
		want int
	}{
		{"nothing written", "", 0},
		{"no wait", noise, 0},
		{"one wait", noise + scorecardPrimaryWaitLine + "\n", 1},
		{"one wait with no newline after it (the process was killed in its sleep)", noise + scorecardPrimaryWaitLine, 1},
		{"a wait and the line after it", scorecardPrimaryWaitLine + "\n" + scorecardPrimaryRetryLine + "\n", 1},
		{"two waits", scorecardPrimaryWaitLine + "\n" + scorecardPrimaryRetryLine + "\n" + scorecardPrimaryWaitLine2 + "\n", 2},
		{"both kinds", scorecardRetryAfterLine + "\n" + scorecardRetryAfterDone + "\n" + scorecardPrimaryWaitLine + "\n", 2},
		{"a reset already past is still an announcement", scorecardPastResetWaitLine + "\n" + scorecardPrimaryRetryLine + "\n", 1},
		{"CRLF line ends", scorecardPrimaryWaitLine + "\r\n" + scorecardRetryAfterLine + "\r\n", 2},
		{"the phrase twice on one line is one line", scorecardPrimaryWaitLine + " " + scorecardPrimaryWaitLine2 + "\n", 1},
		{"both phrases on one line are one line", scorecardPrimaryWaitLine + " " + scorecardRetryAfterLine + "\n", 1},
		{"a phrase broken by a newline is not the phrase", "Rate limit exceeded.\n Waiting 5s to retry...\n", 0},
		{"only the lines after", scorecardPrimaryRetryLine + "\n" + scorecardRetryAfterDone + "\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, _ := countWaits(tc.text); got != tc.want {
				t.Errorf("one write: counted %d, want %d", got, tc.want)
			}
			// The same text however the pipe cuts it: at every byte, and a
			// byte at a time.
			for cut := 0; cut <= len(tc.text); cut++ {
				if got, _ := countWaits(tc.text[:cut], tc.text[cut:]); got != tc.want {
					t.Fatalf("cut at byte %d: counted %d, want %d", cut, got, tc.want)
				}
			}
			bytewise := make([]string, 0, len(tc.text))
			for i := range len(tc.text) {
				bytewise = append(bytewise, tc.text[i:i+1])
			}
			if got, _ := countWaits(bytewise...); got != tc.want {
				t.Errorf("a byte at a time: counted %d, want %d", got, tc.want)
			}
		})
	}
}

// The counter holds a few bytes however much passes through it: less than
// one phrase, to join a phrase the pipe cut in two.
func TestRateLimitWaitCounterHoldsLessThanOnePhrase(t *testing.T) {
	longest := 0
	for _, phrase := range scorecardRateLimitWaitPhrases {
		if len(phrase) > longest {
			longest = len(phrase)
		}
	}
	if longest == 0 {
		t.Fatal("no phrase is defined")
	}
	megabyte := strings.Repeat("x", 1<<20)
	count, held := countWaits(megabyte, megabyte, "Rate limit exc", "eeded. Waiting 3s to retry...", megabyte, "\n", megabyte)
	if count != 1 {
		t.Errorf("a wait inside megabytes of one line: counted %d, want 1", count)
	}
	if held >= longest {
		t.Errorf("the counter held %d bytes between writes; want fewer than the longest phrase (%d)", held, longest)
	}
}

// An attempt's line carries the count, for a successful attempt and for a
// failed one alike, and 0 when scorecard announced none.
func TestScorecardAttemptLineCarriesTheRateLimitWaits(t *testing.T) {
	for _, tc := range []struct {
		name   string
		script string
		wantOK string
		want   string
	}{
		{"a successful attempt that waited twice",
			"echo '" + scorecardPrimaryWaitLine + "' >&2\necho '" + scorecardPrimaryRetryLine + "' >&2\necho '" + scorecardRetryAfterLine + "' >&2\nprintf '%s' '" + fakeScorecardJSON + "'",
			"ok=true", "rate_limit_waits=2"},
		{"a failed attempt that waited once",
			"echo '" + scorecardPrimaryWaitLine + "' >&2\nexit 1",
			"ok=false", "rate_limit_waits=1"},
		{"an attempt that did not wait",
			"echo 'Starting [Maintained]' >&2\nprintf '%s' '" + fakeScorecardJSON + "'",
			"ok=true", "rate_limit_waits=0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installFakeScorecard(t, tc.script)
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logBuf, nil))
			_, _ = RunScorecard(context.Background(), &fakeScorecardStore{}, 3, ScorecardOptions{
				RepoURL:       "https://github.com/o/r",
				RemotePrimary: true,
				GithubToken:   "tok1",
				Timeout:       10 * time.Second,
			}, logger)
			var line string
			for _, l := range strings.Split(logBuf.String(), "\n") {
				if strings.Contains(l, `msg="scorecard attempt"`) {
					line = l
				}
			}
			if !strings.Contains(line, tc.wantOK) || !strings.Contains(line, tc.want) {
				t.Errorf("the attempt line must carry %s and %s:\n%s", tc.wantOK, tc.want, logBuf.String())
			}
		})
	}
}

// A timed-out attempt in which scorecard had announced a wait: the line
// says both, so the sleep can be counted apart from the runs that hang with
// no word.
func TestScorecardTimedOutAttemptLineCarriesTheRateLimitWait(t *testing.T) {
	installFakeScorecard(t, "echo '"+scorecardPrimaryWaitLine+"' >&2\nsleep 30")
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	_, err := RunScorecard(context.Background(), &fakeScorecardStore{}, 3, ScorecardOptions{
		RepoURL:       "https://github.com/o/r",
		RemotePrimary: true,
		GithubToken:   "tok1",
		Timeout:       500 * time.Millisecond,
	}, logger)
	if err == nil {
		t.Fatal("the sleeping attempt must end at its time limit")
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "timed_out=true") || !strings.Contains(logs, "rate_limit_waits=1") {
		t.Errorf("the attempt line must say timed_out=true and rate_limit_waits=1:\n%s", logs)
	}
}

// The subprocess's standard error sink holds a fixed amount whatever is
// written to it, and still counts a wait line that falls in the part it
// does not keep: the count is taken as the text streams by, not from what
// is kept.
func TestScorecardStderrIsBoundedAndCountsWhatItDoesNotKeep(t *testing.T) {
	sink := newScorecardStderr()
	filler := strings.Repeat("Starting [Some-Check]\n", 100_000) // about 2 MiB
	for _, chunk := range []string{"first line\n", filler, scorecardPrimaryWaitLine + "\n", filler, scorecardRetryAfterLine + "\n", filler, "last line\n"} {
		if n, err := sink.Write([]byte(chunk)); n != len(chunk) || err != nil {
			t.Fatalf("the sink refused a write: %d of %d bytes, %v", n, len(chunk), err)
		}
	}
	if got := sink.RateLimitWaits(); got != 2 {
		t.Errorf("counted %d wait lines, want 2", got)
	}
	kept := sink.String()
	if len(kept) > 3*boundedCaptureBytes {
		t.Errorf("the sink kept %d bytes of about 6 MiB; want a head and a tail of %d bytes each", len(kept), boundedCaptureBytes)
	}
	if !strings.HasPrefix(kept, "first line") || !strings.HasSuffix(kept, "last line") {
		t.Errorf("the sink must keep the head and the tail of what was written")
	}
	if strings.Contains(kept, "Rate limit exceeded") {
		t.Fatal("the premise: the wait line is in the part that is not kept")
	}
}
