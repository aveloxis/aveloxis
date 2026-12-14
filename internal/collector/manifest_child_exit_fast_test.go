// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

//go:build race && (darwin || (linux && amd64))

package collector

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"runtime/debug"
	"strings"
	"syscall"
	"testing"
)

// runManifestChildIfAskedInATest is RunManifestChildIfAsked for this test
// binary under the race detector, without the detector's pause at exit.
//
// The detector's runtime sleeps a second before a process that still has
// other goroutines exits (GORACE atexit_sleep_ms, 1000 by default), so that
// they can finish and report. The child always has its watchdog running, its
// environment is empty by design (so GORACE cannot be given to it), and some
// three hundred children are started by this package's tests: five minutes of
// a ten-minute allowance spent asleep.
//
// So the child leaves without the pause (syscall.Exit runs no exit hook), and
// what the pause was for is kept another way: the detector writes a report to
// file descriptor 2 when it finds a race, descriptor 2 is a file of this
// process's while the child works, and a report in it makes the exit status
// 66 (the detector's own) with the report handed on. Anything else the child
// wrote there is handed on unchanged, with the status it chose.
//
// Only an exit by RETURNING from ManifestChildMain is shortened. A child that
// ends itself inside it (a limit, an orphan, another version) leaves through
// os.Exit as everywhere, pause included: it keeps the status it chose, and
// what it wrote to descriptor 2 before that, a race report included, stays
// in the held file and is not handed on. Nothing is changed there.
//
// A child that PANICS never returns either, in whichever goroutine. The
// runtime writes a crash to descriptor 2, the held file, and also to the
// file given to debug.SetCrashOutput: that is the real descriptor 2 here,
// so the parent's test reads "panic: ..." and the trace beside the exit
// status 2, as it does without the detector (review round 9: under the
// detector it read "exit status 2" and nothing else).
func runManifestChildIfAskedInATest() {
	if len(os.Args) != 2 || os.Args[1] != ManifestChildArg {
		return
	}
	runChildWithoutTheExitPause(func() int { return ManifestChildMain(os.Stdin, os.Stdout) }, RunManifestChildIfAsked)
}

// runChildWithoutTheExitPause is the body of runManifestChildIfAskedInATest,
// for any child main: fallback is the ordinary way, taken when the held file
// cannot be set up. It never returns. (A function of its own so that the
// crash hand-over can be driven by a child that panics: crashHandOverArg.)
func runChildWithoutTheExitPause(main func() int, fallback func()) {
	held, err := os.CreateTemp("", "aveloxis-child-stderr-")
	if err != nil {
		fallback() // no file to watch: the ordinary way, pause and all
		return
	}
	_ = os.Remove(held.Name())
	real, err := syscall.Dup(2)
	if err != nil || syscall.Dup2(int(held.Fd()), 2) != nil {
		fallback()
		return
	}
	// Not fatal when it fails: the child then works as it did, and a panic's
	// text is lost as it was.
	// (SetCrashOutput keeps a descriptor of its own, so the copy made for it
	// is closed at once and the one this function writes to is untouched.)
	if crash, err := syscall.Dup(real); err == nil {
		to := os.NewFile(uintptr(crash), "the parent's stderr")
		_ = debug.SetCrashOutput(to, debug.CrashOptions{})
		_ = to.Close()
	}
	code := main()
	said := make([]byte, 0, 4096)
	buf := make([]byte, 64<<10)
	for off := int64(0); len(said) < 1<<20; {
		n, rerr := held.ReadAt(buf, off)
		said = append(said, buf[:n]...)
		off += int64(n)
		if rerr != nil || n == 0 {
			break
		}
	}
	if len(said) > 0 {
		_, _ = syscall.Write(real, said)
	}
	if childReportedARace(said) {
		code = raceDetectorExitStatus
	}
	syscall.Exit(code)
}

// raceDetectorExitStatus is the status the detector gives a process in
// which it found a race (GORACE exitcode, 66 by default).
const raceDetectorExitStatus = 66

// childReportedARace: the detector's report is in what the child wrote.
func childReportedARace(stderr []byte) bool {
	return bytes.Contains(stderr, []byte("WARNING: DATA RACE"))
}

// crashHandOverArg makes this test binary a child that panics inside the
// shortened exit's hand-over (TestMain, runCrashHandOverChildIfAsked).
const crashHandOverArg = "manifest-crash-handover"

// runCrashHandOverChildIfAsked is that child: it panics where the manifest
// child's main would run.
func runCrashHandOverChildIfAsked() {
	if len(os.Args) != 2 || os.Args[1] != crashHandOverArg {
		return
	}
	runChildWithoutTheExitPause(func() int { panic("the child fell over") }, func() {
		panic("the child fell over (without the held file)")
	})
	os.Exit(0)
}

// A child that panics under the detector's shortened exit still shows its
// crash to the parent (review round 9; summary/70 5.11 group C: the
// debug.SetCrashOutput hand-over was unpinned): the runtime writes the
// crash to the held file, which a panic never hands on, and to the crash
// output, which is the parent's descriptor 2. The parent reads "panic:",
// the message and the exit status 2.
func TestAChildThatPanicsHandsItsCrashToTheParent(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	child := exec.Command(exe, crashHandOverArg)
	child.Stderr = &stderr
	err = child.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("the panicking child ended with %v, want exit status 2", err)
	}
	if !strings.Contains(stderr.String(), "panic: the child fell over") || strings.Contains(stderr.String(), "without the held file") {
		t.Errorf("the parent read %q; want the crash, handed over through the crash output", stderr.String())
	}
}
