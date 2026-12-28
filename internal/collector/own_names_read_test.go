// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The reading of declared package names (0.30.5): what the child reads, what
// crosses, what the parent refuses, and above all that the three passes of
// an analysis are what they were, with the key off and with it on.

// --- the request ---------------------------------------------------------

// A request that does not ask for the declared names is the 0.30.4 request,
// byte for byte. The two texts below are what the 0.30.4 tree (merge
// 50a0339b) encodes for these two requests: they were written out by a test
// run in a checkout of it, not typed from this tree's struct.
func TestARequestWithoutOwnNamesIsThe0304Request(t *testing.T) {
	full := manifestRequest{Version: "0.30.4", Build: "b.1", Passes: manifestPassesAll, Dir: "/clone", RepoID: 7,
		DevBuildDeps: true, GitHubActionsDeps: false, PomSource: true, RemotePomLimit: 5, CPULimitNanos: 11, HeapLimitBytes: 22, ParentPID: 33}
	zero := manifestRequest{Passes: []string{manifestPassNames, manifestPassLockfiles}}
	for _, c := range []struct {
		req  manifestRequest
		want string
	}{
		{full, `{"t":"request","request":{"version":"0.30.4","build":"b.1","passes":["names","declarations","lockfiles"],"dir":"/clone","repo_id":7,"dev_build_deps":true,"github_actions_deps":false,"pom_source":true,"remote_pom_limit":5,"cpu_limit_nanos":11,"heap_limit_bytes":22,"parent_pid":33}}`},
		{zero, `{"t":"request","request":{"version":"","passes":["names","lockfiles"],"dir":"","repo_id":0,"dev_build_deps":false,"github_actions_deps":false,"pom_source":false,"remote_pom_limit":0,"cpu_limit_nanos":0,"heap_limit_bytes":0,"parent_pid":0}}`},
	} {
		body, err := encodeManifestFrame(&manifestFrame{T: frameRequest, Request: &c.req})
		if err != nil {
			t.Fatal(err)
		}
		if string(body) != c.want {
			t.Errorf("a request that does not ask for the declared names is not the 0.30.4 request:\n got %s\nwant %s", body, c.want)
		}
		// Asked for, it differs by the one field, at the end.
		asking := c.req
		asking.OwnNames = true
		body, err = encodeManifestFrame(&manifestFrame{T: frameRequest, Request: &asking})
		if err != nil {
			t.Fatal(err)
		}
		if want := strings.TrimSuffix(c.want, "}}") + `,"own_names":true}}`; string(body) != want {
			t.Errorf("a request that asks for the declared names:\n got %s\nwant %s", body, want)
		}
	}
	// The passes an analysis asks for are the three of 0.30.4, and the
	// reading of the names is not one of them.
	if !reflect.DeepEqual(manifestPassesAll, []string{"names", "declarations", "lockfiles"}) {
		t.Errorf("the passes of an analysis are %v", manifestPassesAll)
	}
	for _, p := range manifestPassesAll {
		if p == manifestPassOwnNames {
			t.Error("the reading of the declared names is listed as a pass: it follows the passes, and is asked for by its own field")
		}
	}
}

// --- the passes, with and without ---------------------------------------

// ownNamesClone is a clone that reaches every part of the three passes'
// results and every count of the reading: a Maven build read whole with a
// fetched parent, one that is not whole, npm with a lockfile, a manifest
// that does not parse, lockfiles read and failed, and the name-bearing
// manifests of the reading at the root, one directory down and deeper.
func ownNamesClone() (files map[string]string, src *mapPomSource) {
	remote := &manifest.RemotePom{Group: "far", Artifact: "away", Version: "3", Properties: map[string]string{"junit.version": "5.10.0"}, ServedBy: "repo.example"}
	return map[string]string{
		"package.json":     `{"name":"@scope/root","dependencies":{"left-pad":"^1.3.0"}}`,
		"yarn.lock":        "left-pad@^1.3.0:\n  version \"1.3.0\"\n",
		"requirements.txt": "requests==2.31.0\n",
		"build.gradle":     "group = 'org.example'\n",
		"web/package.json": `{"name":"web","dependencies":{"react":"18.0.0"}}`,
		"web/Cargo.toml":   "[package]\nname = \"web-core\"\nversion = \"0.1.0\"\n",
		"bad/package.json": "{this is not JSON",
		"bad/Pipfile.lock": "{not json",
		// A build read whole from the clone's files: a root one directory
		// down and a module.
		"lib/pom.xml":      `<project><groupId>l</groupId><artifactId>lib</artifactId><version>1</version><packaging>pom</packaging><modules><module>core</module></modules></project>`,
		"lib/core/pom.xml": `<project><parent><groupId>l</groupId><artifactId>lib</artifactId><version>1</version></parent><artifactId>lib-core</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>2</version></dependency></dependencies></project>`,
		// A build whose parent is NOT in the clone: the declarations pass
		// reads it whole with the parent the analysis fetches; the reading
		// of the names, which asks for nothing, does not.
		"svc/pom.xml": `<project><parent><groupId>far</groupId><artifactId>away</artifactId><version>3</version><relativePath/></parent><groupId>t</groupId><artifactId>svc</artifactId><version>1</version><packaging>pom</packaging>
<modules><module>api</module><module>impl</module></modules></project>`,
		"svc/api/pom.xml":  `<project><parent><groupId>t</groupId><artifactId>svc</artifactId><version>1</version></parent><artifactId>svc-api</artifactId><dependencies><dependency><groupId>org.junit</groupId><artifactId>junit</artifactId><version>${junit.version}</version></dependency></dependencies></project>`,
		"svc/impl/pom.xml": `<project><parent><groupId>t</groupId><artifactId>svc</artifactId><version>1</version></parent><artifactId>svc-impl</artifactId></project>`,
		// A build that is not whole: its module is not there.
		"half/pom.xml":       `<project><groupId>h</groupId><artifactId>half</artifactId><version>1</version><packaging>pom</packaging><modules><module>gone</module><module>there</module></modules></project>`,
		"half/there/pom.xml": `<project><parent><groupId>h</groupId><artifactId>half</artifactId><version>1</version></parent><artifactId>half-there</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`,
		// A pom on its own, deep: a tree of one.
		"docs/examples/one/pom.xml": `<project><groupId>d</groupId><artifactId>example</artifactId><version>1</version></project>`,
		// Deeper manifests of other kinds, one with no name reader.
		"a/b/c/Cargo.toml":        "[package]\nname = \"deep-crate\"\n",
		"a/b/mix.exs":             "defmodule Deep.MixProject do\nend\n",
		"a/b/setup.py":            "setup(name=NAME)\n",
		"recipes/x/y/meta.yaml":   "package:\n  name: {{ name }}\n",
		"vendor/dep/package.json": `{"name":"vendored"}`,
		// A directory the NAME walk skips and the declarations walk enters:
		// the reading of the declared names goes by the declarations' rule.
		"__pycache__/pkg/setup.cfg":   "[metadata]\nname = cached\n",
		"node_modules/m/package.json": `{"name":"installed"}`,
		// The clone's own repository directory: entered by no walk, and no
		// directory of the root as a forge lists it.
		".git/HEAD": "ref: refs/heads/main\n",
	}, &mapPomSource{poms: map[string]*manifest.RemotePom{"far:away:3": remote}, other: manifest.RemoteNotFound}
}

// passesOf is what an analysis holds of a run's three passes, in a form two
// runs can be compared in: the order of a result's items is not part of it.
type passesOf struct {
	Names      manifestNames
	Decl       *manifestDeclared
	Locks      string
	Failed     []model.ManifestFailure
	Present    map[string]bool
	Listed     bool
	Finished   map[string]bool
	RootErr    map[string]string
	PassFail   map[string]string
	PassErrs   map[string]string
	LogDropped int
}

func passesOfRun(t *testing.T, run *manifestRun, runErr error) passesOf {
	t.Helper()
	p := passesOf{Names: run.names, Present: run.present, Listed: run.presentKnown, Finished: run.finished,
		RootErr: map[string]string{}, PassFail: map[string]string{}, PassErrs: map[string]string{}, LogDropped: run.logDropped}
	if run.decl != nil {
		p.Decl = normalDeclared(run.decl)
		sort.Slice(p.Decl.Failed, func(i, j int) bool { return p.Decl.Failed[i].Path < p.Decl.Failed[j].Path })
	}
	if run.locks != nil {
		set := sortedLockfiles(*run.locks)
		var b strings.Builder
		for _, l := range set.Parsed {
			fmt.Fprintf(&b, "%s %+v\n", l.Path, *l.Result)
		}
		p.Locks = b.String()
		p.Failed = append([]model.ManifestFailure(nil), set.Failed...)
		sort.Slice(p.Failed, func(i, j int) bool { return p.Failed[i].Path < p.Failed[j].Path })
	}
	for pass, err := range run.rootErr {
		p.RootErr[pass] = err.Error()
	}
	for pass, err := range run.passFail {
		p.PassFail[pass] = err.Error()
	}
	for _, pass := range manifestPassesAll {
		if err := run.passErr(pass, runErr); err != nil {
			p.PassErrs[pass] = err.Error()
		}
	}
	return p
}

// The three passes of one clone are the same with the reading of the names
// asked for and without: their results, what each pass's error is, the poms
// asked of the parent, and every line logged.
func TestTheReadingOfTheNamesLeavesThePassesAsTheyAre(t *testing.T) {
	files, _ := ownNamesClone()
	dir := writeClone(t, files)
	run := func(own bool) (passesOf, []string, []string, *manifestRun) {
		_, src := ownNamesClone()
		rec := &recorded{}
		r, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, RepoID: 9, RemotePomLimit: 5, OwnNames: own}, testLimits(), src, rec.logger())
		if err != nil {
			t.Fatalf("own names %v: the run failed: %v", own, err)
		}
		t.Cleanup(r.close)
		return passesOfRun(t, r, err), rec.lines, src.asked, r
	}
	off, offLog, offAsked, offRun := run(false)
	on, onLog, onAsked, onRun := run(true)
	if !reflect.DeepEqual(on, off) {
		t.Errorf("the passes differ with the declared names asked for:\n with %+v\n without %+v", on, off)
	}
	if !reflect.DeepEqual(onLog, offLog) {
		t.Errorf("the log differs with the declared names asked for:\n with %q\n without %q", onLog, offLog)
	}
	if !reflect.DeepEqual(onAsked, offAsked) || len(offAsked) == 0 {
		t.Errorf("the poms asked of the parent differ: with %q, without %q", onAsked, offAsked)
	}
	// What must be there for the comparison to mean anything: every pass
	// finished and holds something, and something was logged.
	if len(off.Names) == 0 || off.Decl == nil || len(off.Decl.Deps) < 4 || len(off.Decl.Failed) != 1 || off.Locks == "" || len(off.Failed) != 1 || len(off.PassErrs) != 0 || len(offLog) == 0 {
		t.Fatalf("the clone does not reach every part of the passes: %+v, log %q", off, offLog)
	}
	// Without: nothing of the reading. With: the reading, whole.
	if offRun.ownNames != nil || offRun.ownNamesErr != nil || offRun.ownNamesCPU != 0 {
		t.Errorf("a run that was not asked for the names holds %+v, %v", offRun.ownNames, offRun.ownNamesErr)
	}
	if onRun.ownNames == nil || onRun.ownNamesErr != nil {
		t.Fatalf("a run that was asked for the names: %+v, %v", onRun.ownNames, onRun.ownNamesErr)
	}
}

// inProcessChildHeap is the heap a child run inside the test process may
// use beyond what the process holds when it starts: the gibibyte these runs
// have always asked for.
const inProcessChildHeap = 1 << 30

// inProcessChildLimits are the two limits of a request whose child is run
// INSIDE the test process (ManifestChildMain called by a test) and not as a
// process of its own.
//
// The child's watchdog judges the PROCESS: every manifestWatchEvery it
// compares the process's whole CPU time and heap with the request's limits,
// and ends the process (os.Exit) past either. In a child of its own that is
// the child. Here it is the test binary, with every test of the package in
// it: a run of the whole package has used more than any fixed CPU limit
// long before the test that runs the child (under the race detector
// certainly), and the binary then dies at the watchdog's first look if the
// child is still running, with FAIL for the package and no test named.
// Whether it is still running is a matter of the machine's speed alone
// (review round 3: milliseconds on the Mac it was written on, and at the
// look on a two-core runner under the race detector).
//
// So neither limit may be one the process can be past for a reason that is
// not the child's:
//
//   - CPU: the largest value there is. What a CPU limit is for (a hostile
//     clone, in a serve) is not there to protect in a test over its own
//     fixture, and no sum of what the process has spent, a margin and a
//     slow machine has to be right. A child that never ends is ended by the
//     test binary's own timeout, which names the test.
//   - heap: what the process holds NOW, and the room the child is given
//     beyond it. An absolute limit would also count everything the tests
//     before this one left, and would shrink the room of the child's reads
//     (cloneReadRoom) by it.
//
// Neither limit is in any frame the child writes for these fixtures: the
// frames' comparisons do not see them.
func inProcessChildLimits() (cpuLimitNanos, heapLimitBytes int64) {
	return math.MaxInt64, processHeapBytes() + inProcessChildHeap
}

// runChildInProcess runs the real child inside this process on one request
// and returns what it wrote. The request is given this program's version and
// the limits of a child that shares its process (inProcessChildLimits):
// whatever limits it came with are not used.
func runChildInProcess(t *testing.T, req manifestRequest) *bytes.Buffer {
	t.Helper()
	req.Version = manifestParentVersion
	req.CPULimitNanos, req.HeapLimitBytes = inProcessChildLimits()
	var in, out bytes.Buffer
	if err := writeManifestFrame(&in, &manifestFrame{T: frameRequest, Request: &req}); err != nil {
		t.Fatal(err)
	}
	if status := ManifestChildMain(&in, &out); status != manifestExitOK {
		t.Fatalf("the child ended with status %d", status)
	}
	return &out
}

// The limits of a child that shares the test process are out of the
// process's reach (review round 3). CPU: the watchdog ends the process when
// its CPU time is past the limit, so the limit must be further off than the
// process can get before the test binary's own deadline ends it, which is
// at most that long on every processor; with no deadline, nothing but the
// largest value is. Heap: the limit rises with what the process holds, so
// what the tests before this one left is not counted against the child.
func TestTheLimitsOfAChildInTheTestProcessAreOutOfTheProcesssReach(t *testing.T) {
	cpu, _ := inProcessChildLimits()
	reach := time.Duration(math.MaxInt64)
	if deadline, has := t.Deadline(); has {
		reach = processCPUTime() + time.Until(deadline)*time.Duration(runtime.NumCPU())
	}
	if time.Duration(cpu) < reach {
		t.Errorf("the CPU limit of a child in the test process is %s; this process has used %s and can reach %s before its deadline on %d processors: the child's watchdog could end the test binary",
			time.Duration(cpu), processCPUTime().Round(time.Millisecond), reach.Round(time.Second), runtime.NumCPU())
	}
	// The heap limit, before and after the process comes to hold a block
	// of a sixteenth of the child's room: it rises by the block, to within
	// half of it. A fixed limit does not move. Each reading follows TWO
	// collections, so that what is held is what is in use: what an earlier
	// test left in a sync.Pool (encoding/json's buffers, tens of megabytes
	// after a large document) is only moved aside by one collection and is
	// freed by the next, and would otherwise be in the first reading and
	// gone from the second (review round 4).
	collect := func() {
		runtime.GC()
		runtime.GC()
	}
	collect()
	_, before := inProcessChildLimits()
	block := make([]byte, inProcessChildHeap/16)
	for i := 0; i < len(block); i += os.Getpagesize() {
		block[i] = 1
	}
	collect()
	_, after := inProcessChildLimits()
	runtime.KeepAlive(block)
	if rose := after - before; rose < int64(len(block))/2 || before <= inProcessChildHeap {
		t.Errorf("the heap limit of a child in the test process was %d, and %d once the process held %d bytes more (it rose by %d): it does not follow what the process holds, so the child's watchdog could end the test binary for what other tests left", before, after, len(block), rose)
	}
	// And every run that shares the process is under them (review round 4:
	// the function was held, and nothing held its three callers to it, nor
	// the runner to using it for a request that comes with limits of its
	// own). What a child was given can be read back: it sets the process's
	// soft memory limit to a fixed share of its heap limit and leaves it
	// set. Under these limits that is the share of what the process held
	// PLUS the child's room, so more than the share of the room alone; a
	// child under a fixed gibibyte leaves exactly that share, and one under
	// a request's own byte leaves nothing.
	files, _ := ownNamesClone()
	dir := writeClone(t, files)
	fixed := int64(inProcessChildHeap) / manifestSoftHeapDen * manifestSoftHeapNum
	for _, run := range []struct {
		name string
		run  func()
	}{
		{"the frames pin's child", func() { _ = manifestFramesText(t) }},
		{"the child of the frames with no names asked for", func() { _ = childFrames(t, manifestRequest{Passes: manifestPassesAll, Dir: dir, RepoID: 9}) }},
		{"the child of the frames with the names asked for", func() {
			_ = childFrames(t, manifestRequest{Passes: manifestPassesAll, Dir: dir, RepoID: 9, OwnNames: true})
		}},
		{"a child whose request comes with a limit of one nanosecond and one byte", func() {
			out := runChildInProcess(t, manifestRequest{Passes: []string{manifestPassNames}, Dir: dir, CPULimitNanos: 1, HeapLimitBytes: 1})
			if out.Len() == 0 {
				t.Error("the child that shares the process wrote nothing")
			}
		}},
	} {
		debug.SetMemoryLimit(math.MaxInt64) // so that what is read back is this child's
		run.run()
		if left := debug.SetMemoryLimit(-1); left <= fixed || left == math.MaxInt64 {
			t.Errorf("%s left the process a soft memory limit of %d bytes: it was not run under the limits of a child that shares its process (those leave more than %d, the share of the child's room alone)", run.name, left, fixed)
		}
	}
}

// childFrames runs the real child inside this process on one request and
// returns the frames it wrote, decoded, with what a frame says of the cost
// of a pass set to nothing (it differs between any two runs).
func childFrames(t *testing.T, req manifestRequest) []*manifestFrame {
	t.Helper()
	out := runChildInProcess(t, req)
	var frames []*manifestFrame
	for {
		f, _, err := readManifestFrame(out)
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatal(err)
		}
		if f.Done != nil {
			f.Done.CPUNanos, f.Done.HeapPeakBytes, f.Done.MaxRSSBytes = 0, 0, 0
		}
		if f.Part != nil {
			// A map's order: the name pass sends its counts in none.
			sort.Slice(f.Part.Names, func(i, j int) bool {
				a, b := f.Part.Names[i], f.Part.Names[j]
				return a.Language+"\x00"+a.Name < b.Language+"\x00"+b.Name
			})
			for _, list := range [][]model.LibyearDep{f.Part.Deps, f.Part.Unused} {
				sort.SliceStable(list, func(i, j int) bool { return fmt.Sprintf("%+v", list[i]) < fmt.Sprintf("%+v", list[j]) })
			}
		}
		frames = append(frames, f)
	}
}

// On the wire: a child that is not asked for the names writes the frames of
// its three passes and nothing after them; a child that is asked writes the
// same frames, in the same order, and after the third done frame one piece
// and one done frame.
func TestTheChildsFramesForThePassesAreTheSameAndTheNamesFollowThem(t *testing.T) {
	files, _ := ownNamesClone()
	dir := writeClone(t, files)
	req := manifestRequest{Passes: manifestPassesAll, Dir: dir, RepoID: 9}
	off := childFrames(t, req)
	req.OwnNames = true
	on := childFrames(t, req)
	if last := off[len(off)-1]; last.T != frameDone || last.Done.Pass != manifestPassLockfiles {
		t.Fatalf("a child not asked for the names ends with a %q frame of the pass %q", last.T, last.Done.Pass)
	}
	dones := 0
	for _, f := range off {
		if f.T == frameDone {
			dones++
		}
		if f.Part != nil && f.Part.OwnNames != nil {
			t.Error("a child not asked for the names sent them")
		}
	}
	if dones != len(manifestPassesAll) {
		t.Fatalf("a child not asked for the names sent %d done frames", dones)
	}
	if len(on) != len(off)+2 {
		t.Fatalf("a child asked for the names sent %d frames, and %d without: want two more", len(on), len(off))
	}
	for i := range off {
		if !reflect.DeepEqual(on[i], off[i]) {
			t.Errorf("frame %d differs with the names asked for:\n with %+v\n without %+v", i, on[i], off[i])
		}
	}
	piece, done := on[len(on)-2], on[len(on)-1]
	if piece.T != framePart || piece.Part == nil || piece.Part.OwnNames == nil || !reflect.DeepEqual(*piece.Part, manifestPart{OwnNames: piece.Part.OwnNames}) {
		t.Errorf("the frame after the passes is not one piece of the names and nothing else: %+v", piece)
	}
	if done.T != frameDone || done.Done.Pass != manifestPassOwnNames || done.Done.RootError != "" {
		t.Errorf("the last frame does not end the reading of the names: %+v", done)
	}
}

// --- what the reading reads ----------------------------------------------

// tallyOf is a reading's tally as "type reach state evidence" -> count.
func tallyOf(lines []manifestWireOwnTally) map[string]int {
	out := map[string]int{}
	for _, l := range lines {
		out[l.Type+" "+l.Reach+" "+l.State+" "+l.Evidence] += l.N
	}
	return out
}

// Each manifest of a clone lands in its count: at the root, one directory
// down and deeper; a module of a Maven build the reading read whole, a pom
// of a build it did not (a parent outside the clone, a module that is not
// there), a pom on its own; a type with no name reader; a name that is not
// read; a file over the size limit; a symbolic link; and what lies under a
// directory no walk enters is in no count but the directories'.
func TestEachManifestOfACloneLandsInItsCount(t *testing.T) {
	files, src := ownNamesClone()
	dir := writeClone(t, files)
	// Over the size limit: a gibibyte that is a hole, named as a manifest.
	sparse(t, filepath.Join(dir, "big", "package.json"), 1<<30)
	// Symbolic links, to a file and to a directory: neither is followed.
	if err := os.Symlink(filepath.Join(dir, "package.json"), filepath.Join(dir, "web", "composer.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "web"), filepath.Join(dir, "linked")); err != nil {
		t.Fatal(err)
	}
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5, OwnNames: true}, testLimits(), src, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || run.ownNames == nil {
		t.Fatalf("the reading: %v, %v", err, run.ownNamesErr)
	}
	t.Cleanup(run.close)
	read := run.ownNames

	want := map[string]int{
		"npm root named root":                                 1, // package.json
		"maven root no_reader root":                           1, // build.gradle
		"npm first_level named standalone":                    1, // web/package.json
		"cargo first_level named standalone":                  1, // web/Cargo.toml
		"npm first_level no_name standalone":                  1, // bad/package.json: not JSON
		"npm first_level too_large standalone":                1, // big/package.json
		"maven first_level named maven_module":                1, // lib/pom.xml: the root of a build of two, read whole
		"maven deeper named maven_module":                     1, // lib/core/pom.xml
		"maven first_level named maven_module_tree_not_whole": 2, // svc/pom.xml (its parent is outside the clone); half/pom.xml (a module is not there)
		"maven deeper named maven_module_tree_not_whole":      3, // svc/api, svc/impl, half/there
		"maven deeper named standalone":                       1, // docs/examples/one/pom.xml: a tree of one
		"cargo deeper named standalone":                       1, // a/b/c/Cargo.toml
		"elixir deeper no_reader standalone":                  1, // a/b/mix.exs
		"pypi deeper no_name standalone":                      1, // a/b/setup.py: setup(name=NAME)
		"conda deeper named standalone":                       1, // recipes/x/y/meta.yaml: the template text, as the worker's reader gives it
		"pypi deeper named standalone":                        1, // __pycache__/pkg/setup.cfg: the declarations walk enters that directory, and so does this
	}
	if got := tallyOf(read.tally); !reflect.DeepEqual(got, want) {
		t.Errorf("the tally:\n got %v\nwant %v", got, want)
	}
	listed := map[string]string{}
	for p, l := range read.listed {
		listed[p] = l.State + " " + l.Evidence
	}
	wantListed := map[string]string{
		"package.json": "named root", "build.gradle": "no_reader root",
		"web/package.json": "named standalone", "web/Cargo.toml": "named standalone", "bad/package.json": "no_name standalone",
		"big/package.json": "too_large standalone", "lib/pom.xml": "named maven_module",
		"svc/pom.xml": "named maven_module_tree_not_whole", "half/pom.xml": "named maven_module_tree_not_whole",
	}
	if !reflect.DeepEqual(listed, wantListed) {
		t.Errorf("the manifests listed for the comparison:\n got %v\nwant %v", listed, wantListed)
	}
	// The digest is of the name as the worker's reader gives it.
	for p, name := range map[string]string{"package.json": "@scope/root", "web/Cargo.toml": "web-core", "svc/pom.xml": "t:svc", "half/pom.xml": "h:half", "lib/pom.xml": "l:lib"} {
		if got := read.listed[p].Digest; got != ownNameDigest(name) {
			t.Errorf("%s: the digest sent is not the digest of %q", p, name)
		}
	}
	if read.symlinks != 1 || read.skippedDirs != 3 || read.walkErrors != 0 || read.notListed != 0 || read.pathsNotStorable != 0 {
		t.Errorf("symbolic links %d (want 1: web/composer.json; the linked directory is named as no manifest), directories not entered %d (want 3: vendor, node_modules, .git), unreadable entries %d, not listed %d, paths not storable %d",
			read.symlinks, read.skippedDirs, read.walkErrors, read.notListed, read.pathsNotStorable)
	}
	if read.modules != ownModulesMeasured || read.mavenTrees != 1 || read.mavenTreesNotWhole != 2 {
		t.Errorf("the Maven trees: %q, %d of more than one pom read whole and %d not; want measured, 1 (lib) and 2 (svc, half)", read.modules, read.mavenTrees, read.mavenTreesNotWhole)
	}
	// The root's directories, for the worker's listing limits: twelve (the
	// linked one is a link, not a directory; vendor and node_modules, which
	// no walk enters, are directories of the root all the same; the clone's
	// own .git is not one a forge lists), and three entries in the
	// largest the walk entered (web: two manifests and a link; svc: a pom
	// and two directories).
	if read.firstLevelDirs != 12 || read.firstLevelEntriesMax != 3 {
		t.Errorf("%d directories at the root and %d entries in the largest; want 12 and 3", read.firstLevelDirs, read.firstLevelEntriesMax)
	}
	if read.deepExample == "" || strings.Count(read.deepExample, "/") < 2 {
		t.Errorf("the example of a deeper manifest is %q", read.deepExample)
	}
	if run.ownNamesCPU < 0 {
		t.Errorf("the reading's CPU time is %s", run.ownNamesCPU)
	}
}

// The reading settles the Maven trees ITSELF, after the passes: a child that
// was not asked for the declarations at all (the pom source could not be
// made) counts the same modules. And a clone with no Maven dependency at
// all, whose trees the Maven reader does not read, has its poms counted as
// "not measured", never as standalone.
func TestTheReadingSettlesTheMavenTreesItselfAndSaysWhenItCannot(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	files, src := ownNamesClone()
	dir := writeClone(t, files)
	all, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5, OwnNames: true}, testLimits(), src, quiet)
	if err != nil || all.ownNames == nil {
		t.Fatalf("the reading after three passes: %v, %v", err, all.ownNamesErr)
	}
	t.Cleanup(all.close)
	two, err := runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassNames, manifestPassLockfiles}, Dir: dir, OwnNames: true}, testLimits(), nil, quiet)
	if err != nil || two.ownNames == nil {
		t.Fatalf("the reading without the declarations pass: %v, %v", err, two.ownNamesErr)
	}
	t.Cleanup(two.close)
	if !reflect.DeepEqual(tallyOf(two.ownNames.tally), tallyOf(all.ownNames.tally)) || two.ownNames.modules != ownModulesMeasured || two.ownNames.mavenTrees != 1 || two.ownNames.mavenTreesNotWhole != 2 {
		t.Errorf("the reading depends on the passes that came before it:\n without the declarations %v (%s, %d, %d)\n with them %v",
			tallyOf(two.ownNames.tally), two.ownNames.modules, two.ownNames.mavenTrees, two.ownNames.mavenTreesNotWhole, tallyOf(all.ownNames.tally))
	}

	// No Maven dependency declared anywhere: the settling reads no tree.
	dir = writeClone(t, map[string]string{
		"pom.xml":        `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><modules><module>m</module></modules></project>`,
		"m/pom.xml":      `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>m</artifactId></project>`,
		"m/build.gradle": "group = 'x'\n",
	})
	run2, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, OwnNames: true}, testLimits(), nil, quiet)
	if err != nil || run2.ownNames == nil {
		t.Fatalf("the reading of a build that declares nothing: %v, %v", err, run2.ownNamesErr)
	}
	t.Cleanup(run2.close)
	got := tallyOf(run2.ownNames.tally)
	want := map[string]int{"maven root named root": 1, "maven first_level named maven_not_measured": 1, "maven first_level no_reader standalone": 1}
	if run2.ownNames.modules != ownModulesNotSettled || run2.ownNames.mavenTrees+run2.ownNames.mavenTreesNotWhole != 0 || !reflect.DeepEqual(got, want) {
		t.Errorf("a build that declares no dependency: trees %q, tally %v; want %q and %v (the Gradle file beside the pom is of the pom's type and is standalone)", run2.ownNames.modules, got, ownModulesNotSettled, want)
	}
}

// The reading's Maven walk reads what the declarations pass reads, and no
// more: a pom behind a symbolic link, under a directory no walk enters or
// at a path that cannot be stored, and a build file that is no pom, give it
// no declaration. Here they hold the clone's only Maven dependencies, so
// the Maven reader, handed none, reads no tree; reading any one of them
// would settle the trees.
func TestTheReadingsMavenWalkReadsWhatTheDeclarationsPassReads(t *testing.T) {
	withDep := func(artifact string) string {
		return `<project><groupId>d</groupId><artifactId>` + artifact + `</artifactId><version>1</version><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`
	}
	outside := filepath.Join(writeClone(t, map[string]string{"pom.xml": withDep("outside")}), "pom.xml")
	files := map[string]string{
		"pom.xml":           `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>m</module></modules></project>`,
		"m/pom.xml":         `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>m</artifactId></project>`,
		"vendor/x/pom.xml":  withDep("vendored"),
		"a\x01b/pom.xml":    withDep("unstorable"),
		"g/build.gradle":    "dependencies {\n  implementation 'org.x:lib:1'\n}\n",
		"g/settings.gradle": "rootProject.name = 'g'\n",
	}
	dir := writeClone(t, files)
	if err := os.Mkdir(filepath.Join(dir, "linked"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "linked", "pom.xml")); err != nil {
		t.Fatal(err)
	}
	got, err := ownNamesMavenTrees(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.state != ownModulesNotSettled || got.wholeTrees+got.notWholeTrees != 0 {
		t.Errorf("the reading's Maven walk read a declaration it must not: %+v; want the trees not settled", got)
	}
	// The premise, each way round: the Gradle file does declare a Maven
	// dependency, and a pom the walk may read settles the trees.
	walk := manifest.NewWalk(dir, nil)
	gradle := walk.Read(filepath.Join(dir, "g", "build.gradle"), manifest.Options{})
	walk.Close()
	if len(gradle.Deps) != 1 || gradle.Deps[0].Manager != "maven" {
		t.Fatalf("premise: the Gradle file declares one Maven dependency: %+v", gradle.Deps)
	}
	files["m/pom.xml"] = strings.Replace(files["m/pom.xml"], "</project>", `<dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`, 1)
	if got, err := ownNamesMavenTrees(writeClone(t, files)); err != nil || got.state != ownModulesMeasured || got.wholeTrees != 1 {
		t.Errorf("with a dependency in a pom the walk reads: %+v, %v; want the trees measured, one read whole", got, err)
	}
	// A clone that is not there is an error, never "no tree".
	var root *errManifestRoot
	if got, err := ownNamesMavenTrees(filepath.Join(dir, "gone")); got != nil || !errors.As(err, &root) {
		t.Errorf("a clone that is not there: %+v, %v", got, err)
	}
}

// ownNamesFieldMentions counts, in one Go source whose comments are taken
// out, the identifier OwnNames (the request's field and the piece's field
// are both spelled so) by the declaration it stands in: "name" for a
// function, "Type.name" for a method, "(package level)" for a type, a
// variable or a constant. An identifier that only contains the word
// (serveOwnNames) is another identifier, and a string is not one.
func ownNamesFieldMentions(t *testing.T, src string) map[string]int {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("the source does not parse: %v", err)
	}
	out := map[string]int{}
	for _, decl := range file.Decls {
		where := "(package level)"
		if fn, isFunc := decl.(*ast.FuncDecl); isFunc {
			where = fn.Name.Name
			if fn.Recv != nil && len(fn.Recv.List) == 1 {
				recv := fn.Recv.List[0].Type
				if star, pointer := recv.(*ast.StarExpr); pointer {
					recv = star.X
				}
				if id, named := recv.(*ast.Ident); named {
					where = id.Name + "." + where
				}
			}
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			if id, isIdent := n.(*ast.Ident); isIdent && id.Name == "OwnNames" {
				out[where]++
			}
			return true
		})
	}
	return out
}

// "Nothing runs and nothing is kept for the reading during the passes" is
// decided by where the request's field is read, so that is what is pinned:
// EVERY mention of the field's name in the package, by the declaration it
// stands in, against a reviewed list. The request's field is read in three
// places (where the request is built, the child's gate after its last pass,
// the parent's decision to wait for the reading once the passes are
// complete) and nowhere else: not where the child sets up its limits, its
// read room and its watchdog (ManifestChildMain), not in the parent's
// exchange for the passes (manifestConverse) nor before it. A new mention
// anywhere fails here and is reviewed: review round 1's Medium was a pass
// that kept a list for the reading, and round 2 showed that a child
// lowering its read room, a longer clock, a larger CPU limit or a looser
// hold on the pieces "for a request that asks" passed every other test.
func TestTheRequestsFieldIsReadInThreePlacesAndNowhereElse(t *testing.T) {
	// By declaration, over the whole package (a declaration is found
	// wherever it is moved to; no file is named).
	want := map[string]int{
		"(package level)":             2, // the two declarations of the wire: the request's field (a bool) and the piece's (the reading's result)
		"AnalysisCollector.readClone": 1, // 1 of 3: the request is built with the key's value
		"manifestChild.serve":         1, // 2 of 3: the child's gate, after its loop over the passes
		"manifestChild.serveOwnNames": 1, // the piece the reading is sent in
		"runManifestChild":            1, // 3 of 3: measuring, once the passes are complete
		"manifestConverseOwnNames":    4, // the piece of the reading, after the passes: that it is there, that it is alone in its frame (twice in that comparison), and its check
		"manifestCheck.part":          1, // a piece of a PASS that carries names is refused
	}
	got := map[string]int{}
	for _, src := range srctest.PackageFiles(t, "internal/collector", 40) {
		for where, n := range ownNamesFieldMentions(t, srctest.StripGoComments(src)) {
			got[where] += n
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the field's name is mentioned here:\n %v\nand the reviewed list is:\n %v\nA mention that is new was not reviewed: the passes must do nothing, and keep nothing, for a request that asks for the names.", got, want)
	}
	// The parent's one read of it comes after its exchange for the passes
	// has returned, in the statement that also asks whether they are
	// complete.
	run := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func runManifestChild("))
	converse, measuring := strings.Index(run, "manifestConverse(req,"), strings.Index(run, "measuring := req.OwnNames && complete")
	if converse < 0 || measuring < converse {
		t.Errorf("runManifestChild reads the request's field in `measuring := req.OwnNames && complete`, after manifestConverse has returned: it does not (the exchange at %d, the statement at %d)", converse, measuring)
	}
	// The counter itself, on planted text.
	planted := `package p

// OwnNames in a comment is not counted: the caller takes comments out.
type request struct{ OwnNames bool }

var asked = request{OwnNames: true}

func start(req *request) {
	if req.OwnNames { // the round-2 shape: the child's start reads the field
		lower()
	}
	r := req
	_ = r.OwnNames // under another name of the request
	serveOwnNames()
	_ = "OwnNames"
}

func (c *child) serve(req *request) { _ = req.OwnNames }

func (c child) other() {}
`
	if got, want := ownNamesFieldMentions(t, srctest.StripGoComments(planted)), map[string]int{"(package level)": 2, "start": 2, "child.serve": 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("the counter on planted text: %v, want %v", got, want)
	}
}

// Two builds of the clone that the reading cannot read whole (each names a
// module that is not there), one of them reaching across directories: every
// pom of both is "a module of a tree not whole", and none is standalone.
// Real files, through the reading.
func TestThePomsOfTwoBuildsNotReadWholeAreNeverStandalone(t *testing.T) {
	const dep = `<dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies>`
	dir := writeClone(t, map[string]string{
		"a/pom.xml":   `<project><groupId>t</groupId><artifactId>a</artifactId><version>1</version><packaging>pom</packaging><modules><module>../z</module><module>gone</module></modules>` + dep + `</project>`,
		"z/pom.xml":   `<project><parent><groupId>t</groupId><artifactId>a</artifactId><version>1</version><relativePath>../a/pom.xml</relativePath></parent><artifactId>z</artifactId></project>`,
		"b/pom.xml":   `<project><groupId>t</groupId><artifactId>b</artifactId><version>1</version><packaging>pom</packaging><modules><module>m</module><module>gone</module></modules>` + dep + `</project>`,
		"b/m/pom.xml": `<project><parent><groupId>t</groupId><artifactId>b</artifactId><version>1</version></parent><artifactId>bm</artifactId></project>`,
		"one/pom.xml": `<project><groupId>t</groupId><artifactId>one</artifactId><version>1</version></project>`,
	})
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"maven first_level named maven_module_tree_not_whole": 3, "maven deeper named maven_module_tree_not_whole": 1, "maven first_level named standalone": 1}
	if got.Modules != ownModulesMeasured || got.MavenTrees != 0 || got.MavenTreesNotWhole != 2 || !reflect.DeepEqual(tallyOf(got.Tally), want) {
		t.Errorf("two builds not read whole: trees %q, %d whole, %d not, tally %v; want measured, 0, 2 and %v", got.Modules, got.MavenTrees, got.MavenTreesNotWhole, tallyOf(got.Tally), want)
	}
	if _, err := checkOwnNames(got); err != nil {
		t.Errorf("the parent refuses that reading: %v", err)
	}
}

// An entry the reading's walks cannot look at (a directory that cannot be
// read) ends neither of them: the Maven walk passes over it and the trees
// are settled from the rest, the names' walk counts it and reads the rest.
// What it is still counts where it stands: an unreadable directory of the
// root is a directory of the root (the worker's listing has it), and an
// unreadable entry of a first directory is an entry of that directory.
func TestAnEntryTheWalksCannotLookAtIsCountedAndPassedOver(t *testing.T) {
	dir := writeClone(t, map[string]string{
		"pom.xml":             `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>m</module></modules></project>`,
		"m/pom.xml":           `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>m</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`,
		"a/package.json":      `{"name":"a"}`,
		"a/x.txt":             "x\n",
		"a/sub/package.json":  `{"name":"deep"}`,
		"locked/package.json": `{"name":"locked"}`,
		"listed/package.json": `{"name":"listed"}`,
		"b/go.mod":            "module example.org/b\n",
	})
	// Root has every permission: the directories are locked only where the
	// permission bits deny a read. Two cannot be read at all. The third can
	// be listed and not searched, so its entry is one the walk is told of
	// and cannot look at: it is handed over with its error and nothing
	// else.
	denied := os.Geteuid() != 0
	if denied {
		for d, mode := range map[string]os.FileMode{filepath.Join(dir, "locked"): 0o000, filepath.Join(dir, "a", "sub"): 0o000, filepath.Join(dir, "listed"): 0o444} {
			if err := os.Chmod(d, mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(d, 0o755) })
		}
	}
	trees, err := ownNamesMavenTrees(dir)
	if err != nil || trees.state != ownModulesMeasured || trees.wholeTrees != 1 || trees.evidence("m/pom.xml") != ownEvidenceMavenModule {
		t.Fatalf("the Maven trees with two directories that cannot be read: %+v, %v; want them settled from the rest, one build read whole", trees, err)
	}
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatalf("the reading with two directories that cannot be read: %v; want it made of the rest", err)
	}
	// a, b, listed, locked, m: five directories of the root, readable or
	// not. The largest first directory is a, with three entries, one of
	// which cannot be read.
	if got.FirstLevelDirs != 5 || got.FirstLevelEntriesMax != 3 {
		t.Errorf("first directories %d, the most entries in one %d; want 5 (the one that cannot be read is a directory of the root) and 3 (the entry that cannot be read is an entry)", got.FirstLevelDirs, got.FirstLevelEntriesMax)
	}
	wantErrors := 0
	want := map[string]int{"maven root named root": 1, "maven first_level named maven_module": 1, "npm first_level named standalone": 3, "npm deeper named standalone": 1, "go first_level named standalone": 1}
	if denied {
		wantErrors = 3                               // locked, a/sub, and the entry of listed
		want["npm first_level named standalone"] = 1 // locked/package.json and listed/package.json were not seen
		delete(want, "npm deeper named standalone")  // nor a/sub/package.json
	}
	if got.WalkErrors != wantErrors || !reflect.DeepEqual(tallyOf(got.Tally), want) {
		t.Errorf("entries that could not be looked at %d, tally %v; want %d and %v", got.WalkErrors, tallyOf(got.Tally), wantErrors, want)
	}
	if _, err := checkOwnNames(got); err != nil {
		t.Errorf("the parent refuses that reading: %v", err)
	}
}

// The limit on what the reading keeps of the Maven trees is the one the
// reading's own walk is asked with: a clone whose builds cost more than it
// has every pom below the root counted "not measured", with the reason.
func TestTheReadingsMavenTreesAreKeptWithinTheirLimit(t *testing.T) {
	dir := writeClone(t, map[string]string{
		"pom.xml":       `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>app</module></modules></project>`,
		"app/pom.xml":   `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>app</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`,
		"lone/pom.xml":  `<project><groupId>o</groupId><artifactId>lone</artifactId><version>1</version></project>`,
		"lone2/pom.xml": `<project><groupId>o</groupId><artifactId>lone2</artifactId><version>1</version></project>`,
	})
	// What the one build's two paths cost: their text and a string header
	// each. The poms on their own are no part of it.
	cost := len("pom.xml") + len("app/pom.xml") + 2*int(reflect.TypeFor[string]().Size())
	saved := ownNamesTreesLimit
	t.Cleanup(func() { ownNamesTreesLimit = saved })
	for limit, want := range map[int]map[string]int{
		cost:     {"maven root named root": 1, "maven first_level named maven_module": 1, "maven first_level named standalone": 2},
		cost - 1: {"maven root named root": 1, "maven first_level named maven_not_measured": 3},
	} {
		ownNamesTreesLimit = limit
		got, err := readOwnNames(dir)
		if err != nil {
			t.Fatal(err)
		}
		state := ownModulesMeasured
		if limit < cost {
			state = ownModulesOver
		}
		if got.Modules != state || !reflect.DeepEqual(tallyOf(got.Tally), want) {
			t.Errorf("at a limit of %d bytes (the build's paths cost %d): trees %q, tally %v; want %q and %v", limit, cost, got.Modules, tallyOf(got.Tally), state, want)
		}
		if _, err := checkOwnNames(got); err != nil {
			t.Errorf("at a limit of %d bytes the parent refuses the reading: %v", limit, err)
		}
	}
	if saved != int(manifestPartTarget) {
		t.Errorf("the reading keeps %d bytes of the Maven trees' paths; a piece of a result is %d", saved, manifestPartTarget)
	}
}

// Nothing of the reading is in the passes: the child's request field is
// read in ONE place, after the last pass, and the passes' own functions and
// the child's state hold nothing for it. (Until review round 1 of 0.30.5
// the declarations pass kept the Maven trees' paths for the reading, and
// that memory moved what the lockfile pass could read.) The frames of the
// passes are driven equal, with the field on and off, by
// TestTheChildsFramesForThePassesAreTheSameAndTheNamesFollowThem; this
// holds the code to having no place where they could differ.
func TestThePassesHoldNothingForTheReadingOfTheNames(t *testing.T) {
	// mentions is asked of source whose comments are taken out.
	mentions := func(src string) bool {
		return strings.Contains(src, "OwnNames") || strings.Contains(src, "ownNames") || strings.Contains(src, "KeepMavenTrees")
	}
	for _, sig := range []string{
		"func (c *manifestChild) serveNames(", "func (c *manifestChild) serveDeclarations(", "func (c *manifestChild) serveLockfiles(",
		"func readManifestNames(", "func readManifestDeclarations(", "func walkLockfiles(", "func presentLockfiles(",
		"func manifestWatchdog(", "func (w *manifestPartWriter) add(", "func (w *manifestPartWriter) flush(",
	} {
		if mentions(srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", sig))) {
			t.Errorf("%s mentions the reading of the declared names: a pass does nothing for it and keeps nothing for it", sig)
		}
	}
	// The one place: serve, after the loop over the passes.
	serve := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (c *manifestChild) serve("))
	loopEnd, gate := strings.Index(serve, "break"), strings.Index(serve, "if req.OwnNames && c.failed == nil {")
	if strings.Count(serve, "OwnNames") != 2 || gate < 0 || loopEnd < 0 || gate < loopEnd || !strings.Contains(serve[gate:], "c.serveOwnNames(req)") {
		t.Errorf("serve reads the request's field once, after its loop over the passes, and calls the reading there: it does not")
	}
	// The child's state: the five fields of 0.30.4, and no place to keep
	// anything between a pass and the reading.
	childFile := ""
	for _, src := range srctest.PackageFiles(t, "internal/collector", 40) {
		if src = srctest.StripGoComments(src); strings.Contains(src, "\ntype manifestChild struct {") {
			childFile = src
		}
	}
	fields := strings.Fields(srctest.StripGoComments(srctest.TypeBody(t, childFile, "manifestChild")))
	if got, want := strings.Join(fields, " "), "type manifestChild struct { in *bufio.Reader out *bufio.Writer mu sync.Mutex failed error heapPeak atomic.Int64 }"; got != want {
		t.Errorf("the child's state is %q; want %q: nothing is kept across the passes", got, want)
	}
	// The check itself, on planted text.
	for name, c := range map[string]struct {
		src  string
		want bool
	}{
		"a pass that keeps the trees":      {"func f() { walk.KeepMavenTrees(1, 2) }", true},
		"a pass that reads the field":      {"func f() { if req.OwnNames { x() } }", true},
		"a pass that sets the child state": {"func f() { c.ownNamesKept = y }", true},
		"only in a comment":                {"func f() {\n\t// req.OwnNames, KeepMavenTrees\n\tx()\n}", false},
		"a pass as it is":                  {"func f() { got, err := readManifestDeclarations(dir, opts, src, n, logger, id) }", false},
	} {
		if got := mentions(srctest.StripGoComments(c.src)); got != c.want {
			t.Errorf("%s: the check says %v, want %v", name, got, c.want)
		}
	}
}

// A hostile Maven shape in the reading: thousands of module poms under
// paths as long as a name may be, more than the reading keeps of them. The
// reading reads them all again, after the passes; it ends in the contained
// way (here it arrives, and says the list was too large, with every pom
// below the root "not measured"), and the three passes are what they are
// for an analysis that did not ask for the names.
func TestAHostileMavenBuildInTheReadingIsContained(t *testing.T) {
	const modules = 4200
	name := func(i int) string { return fmt.Sprintf("%s%06d", strings.Repeat("m", 234), i) }
	var list strings.Builder
	files := map[string]string{}
	for i := 0; i < modules; i++ {
		list.WriteString("<module>" + name(i) + "</module>")
		body := `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>m` + fmt.Sprint(i) + `</artifactId>`
		if i == 0 {
			body += `<dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies>`
		}
		files[name(i)+"/pom.xml"] = body + `</project>`
	}
	files["pom.xml"] = `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules>` + list.String() + `</modules></project>`
	// What the build's paths would cost to keep: more than the limit.
	if cost := modules * (len(name(0)+"/pom.xml") + int(reflect.TypeFor[string]().Size())); cost <= ownNamesTreesLimit {
		t.Fatalf("premise: the build's paths cost %d bytes to keep, and the reading keeps %d", cost, ownNamesTreesLimit)
	}
	dir := writeClone(t, files)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	// The CPU limit is the product's own default, not the thirty seconds of
	// the other child tests: what is held here is what the reading makes of
	// the shape, under the limit a serve would give it. A limit of this
	// test's own was a second thing to fit, and under the race detector on
	// a slow runner the nearest thing to fail (review round 4: a fifth of
	// thirty seconds on the fastest machine it ran on).
	limits := testLimits()
	limits.CPU = ManifestLimits{}.effective().CPU
	req := manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5}
	off, offErr := runManifestChild(context.Background(), req, limits, nil, quiet)
	if offErr != nil {
		t.Fatalf("premise: the passes read this build inside %s of CPU: %v", limits.CPU, offErr)
	}
	t.Cleanup(off.close)
	req.OwnNames = true
	on, onErr := runManifestChild(context.Background(), req, limits, nil, quiet)
	if onErr != nil {
		t.Fatalf("the run failed with the names asked for: %v (the child's CPU limit was %s; its passes used %s with no names asked for)", onErr, limits.CPU, off.cpu.Round(time.Millisecond))
	}
	t.Cleanup(on.close)
	// How near its limit the child was: in every failure below, and in the
	// log of a run with -v.
	cost := fmt.Sprintf("the child's CPU limit was %s; its passes used %s with no names asked for and %s with them, and the reading %s more",
		limits.CPU, off.cpu.Round(time.Millisecond), on.cpu.Round(time.Millisecond), on.ownNamesCPU.Round(time.Millisecond))
	t.Log(cost)
	if got, want := passesOfRun(t, on, onErr), passesOfRun(t, off, offErr); !reflect.DeepEqual(got, want) {
		t.Errorf("the passes differ with the names asked for (%s)", cost)
	}
	if len(off.decl.Deps) != 1 || off.decl.Parsed != modules+1 {
		t.Errorf("premise: the declarations pass read every pom: %d read, %d dependencies", off.decl.Parsed, len(off.decl.Deps))
	}
	read := on.ownNames
	if read == nil {
		// Whether the reading ARRIVES inside the limit is the machine's
		// speed, and under the race detector that is the detector's and the
		// runner's, several times over. Stopped by its limit with the
		// passes whole, as they are by now, the hostile build is contained
		// too, and that is all the race run holds it to; the run without
		// the detector (its own step in CI) holds it to arriving, with what
		// it then says.
		var stopped *errManifestChild
		if manifestRaceEnabled && errors.As(on.ownNamesErr, &stopped) && (stopped.Attempt == model.InventoryAttemptReadCPULimit || stopped.Attempt == model.InventoryAttemptReadTimedOut) {
			t.Logf("under the race detector the reading was stopped by its limit, which contains it; the run without the detector judges what it says when it arrives: %v", on.ownNamesErr)
			return
		}
		t.Fatalf("the reading did not arrive: %v (%s)", on.ownNamesErr, cost)
	}
	got := tallyOf(read.tally)
	if read.modules != ownModulesOver || read.mavenTrees+read.mavenTreesNotWhole != 0 ||
		got["maven root named root"] != 1 || got["maven first_level named maven_not_measured"] != modules || len(got) != 2 {
		t.Errorf("trees %q (%d, %d), tally %v; want the list too large and every module pom not measured", read.modules, read.mavenTrees, read.mavenTreesNotWhole, got)
	}
	if read.firstLevelDirs != modules || read.firstLevelEntriesMax != 1 {
		t.Errorf("%d directories at the root, %d entries in the largest; want %d and 1", read.firstLevelDirs, read.firstLevelEntriesMax, modules)
	}
}

// What the reading makes of the trees the Maven reader hands it: the poms
// of the trees read whole and of those not, and the reason when it has none.
func TestWhatTheReadingMakesOfTheMavenTrees(t *testing.T) {
	var m ownNamesModules
	m.take(manifest.MavenTreesKept{Settled: true, Trees: []manifest.MavenTreePoms{
		{Root: "z/pom.xml", Poms: []string{"z/a/pom.xml", "z/pom.xml"}, Whole: true},
		{Root: "b/pom.xml", Poms: []string{"b/extra.xml", "b/m/pom.xml", "b/pom.xml"}, Whole: true},
		{Root: "n/pom.xml", Poms: []string{"n/pom.xml", "n/x/pom.xml"}},
	}})
	if m.state != ownModulesMeasured || m.wholeTrees != 2 || m.notWholeTrees != 1 || !sort.StringsAreSorted(m.whole) || len(m.whole) != 5 || !sort.StringsAreSorted(m.notWhole) || len(m.notWhole) != 2 {
		t.Fatalf("kept %+v; want measured, two trees read whole with their five poms in order, and one not whole with its two", m)
	}
	for p, want := range map[string]string{
		"z/a/pom.xml": ownEvidenceMavenModule, "z/pom.xml": ownEvidenceMavenModule, "b/extra.xml": ownEvidenceMavenModule, "b/m/pom.xml": ownEvidenceMavenModule, "b/pom.xml": ownEvidenceMavenModule,
		"n/pom.xml": ownEvidenceMavenModuleNotWhole, "n/x/pom.xml": ownEvidenceMavenModuleNotWhole,
		"one/pom.xml": ownEvidenceStandalone, "z/b/pom.xml": ownEvidenceStandalone, "": ownEvidenceStandalone, "z": ownEvidenceStandalone, "zz/pom.xml": ownEvidenceStandalone,
	} {
		if got := m.evidence(p); got != want {
			t.Errorf("evidence(%q) = %q, want %q", p, got, want)
		}
	}
	// Two trees not read whole. The trees come in the order of their roots
	// and each tree's poms in byte order, which together is not one sorted
	// list: without the reading's own sort, a pom of the second tree is not
	// found and is counted standalone (review round 2).
	var two ownNamesModules
	two.take(manifest.MavenTreesKept{Settled: true, Trees: []manifest.MavenTreePoms{
		{Root: "a/pom.xml", Poms: []string{"a/pom.xml", "z/pom.xml"}},
		{Root: "b/pom.xml", Poms: []string{"b/m/pom.xml", "b/pom.xml"}},
	}})
	if two.notWholeTrees != 2 || two.wholeTrees != 0 || !sort.StringsAreSorted(two.notWhole) {
		t.Errorf("two trees not whole: kept %+v; want both, their four poms in one order", two)
	}
	for _, p := range []string{"a/pom.xml", "z/pom.xml", "b/m/pom.xml", "b/pom.xml"} {
		if got := two.evidence(p); got != ownEvidenceMavenModuleNotWhole {
			t.Errorf("two trees not whole: evidence(%q) = %q, want %q", p, got, ownEvidenceMavenModuleNotWhole)
		}
	}
	for state, kept := range map[string]manifest.MavenTreesKept{
		ownModulesOver:       {Settled: true, Over: true},
		ownModulesNotSettled: {},
		ownModulesMeasured:   {Settled: true},
	} {
		var m ownNamesModules
		if m.take(kept); m.state != state || len(m.whole)+len(m.notWhole) != 0 || m.wholeTrees+m.notWholeTrees != 0 {
			t.Errorf("%+v: kept %+v; want the state %q and nothing kept", kept, m, state)
		}
		// With the trees not known a pom is "not measured", never standalone.
		if want := map[bool]string{true: ownEvidenceStandalone, false: ownEvidenceMavenNotMeasured}[state == ownModulesMeasured]; m.evidence("a/pom.xml") != want {
			t.Errorf("%s: a pom below the root is %q, want %q", state, m.evidence("a/pom.xml"), want)
		}
	}
	// The reading asks for builds: trees of two poms or more.
	if ownNamesBuildPoms != 2 {
		t.Errorf("the reading asks the Maven reader for trees of %d poms or more", ownNamesBuildPoms)
	}
}

// --- hostile shapes ------------------------------------------------------

// Thousands of first directories, each with a manifest: the list for the
// comparison is cut at one piece, the rest is counted, the piece fits a
// frame many times over, and the reading arrives.
func TestTheListOfTheNamesIsCutAtOnePiece(t *testing.T) {
	const dirs = 5000
	files := map[string]string{"package.json": `{"name":"root"}`}
	for i := 0; i < dirs; i++ {
		files[fmt.Sprintf("d%05d/package.json", i)] = fmt.Sprintf(`{"name":"pkg-%d"}`, i)
	}
	dir := writeClone(t, files)
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Listed)+got.NotListed != dirs+1 || got.NotListed == 0 || len(got.Listed) < 500 {
		t.Fatalf("%d listed and %d not listed of %d manifests; want the list cut, and the rest counted", len(got.Listed), got.NotListed, dirs+1)
	}
	body, err := encodeManifestFrame(&manifestFrame{T: framePart, Part: &manifestPart{OwnNames: got}})
	if err != nil {
		t.Fatal(err)
	}
	// One piece, and one item past it at most: far inside a frame.
	if int64(len(body)) > 2*manifestPartTarget || int64(len(body)) > manifestFrameLimit/8 {
		t.Errorf("the piece is %d bytes; a piece is cut at %d and a frame holds %d", len(body), manifestPartTarget, manifestFrameLimit)
	}
	if len(got.Tally) != 2 || tallyOf(got.Tally)["npm first_level named standalone"] != dirs {
		t.Errorf("the tally counts every manifest, listed or not: %+v", got.Tally)
	}
	// And through the real child and the parent's check.
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, OwnNames: true}, testLimits(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || run.ownNames == nil || run.ownNames.notListed != got.NotListed || len(run.ownNames.listed) != len(got.Listed) {
		t.Fatalf("through the child: %v, %v", err, run.ownNamesErr)
	}
	run.close()
	// The root's manifest is listed although the walk met the directories
	// first: each reach has its own half of the piece.
	if l, ok := run.ownNames.listed["package.json"]; !ok || l.Digest != ownNameDigest("root") {
		t.Errorf("the root manifest is not listed (%v): the first directories crowded it out", ok)
	}
	// The comparison says what it could not compare, and calls no stored
	// row "not in the clone" that may be among the ones not listed.
	last := fmt.Sprintf("d%05d/package.json", dirs-1)
	if _, isListed := run.ownNames.listed[last]; isListed {
		t.Fatalf("premise: %s is listed, so the list was not cut before it", last)
	}
	c := compareOwnNames(run.ownNames, []db.ManifestRow{{ManifestPath: last, ManifestType: "npm", PackageNameDeclared: fmt.Sprintf("pkg-%d", dirs-1)}, {ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: "root"}})
	if c.workerOnlyNotCompared != 1 || c.workerOnlyNotInClone != 0 || c.agree != 1 || c.analysisNotCompared != got.NotListed {
		t.Errorf("with the list cut: not compared %d (want 1), not in the clone %d (want 0), agree %d (want 1: the root), named and not compared %d (want %d)",
			c.workerOnlyNotCompared, c.workerOnlyNotInClone, c.agree, c.analysisNotCompared, got.NotListed)
	}
}

// What an item costs the list is the charge a pass's piece makes for one:
// its path and digest at four bytes for three, and the item overhead. Root
// manifests whose charge is exactly 512 bytes use the root's half of the
// piece up in 1,024 items exactly; the manifest after that is not listed.
// (An item is listed while room is left, so the one that uses the room up
// is listed and the next is not: at room 0 nothing more is.)
func TestTheListIsCutByTheChargeOfItsItemsAndExactlyThere(t *testing.T) {
	// A path of 128 bytes and a digest of 64: (128+64)*4/3 + 256 = 512.
	const pathLen, charge = 128, 512
	if got := (pathLen+ownNameDigestLen)*4/3 + manifestItemOverhead; got != charge || int(manifestPartTarget)/2%charge != 0 {
		t.Fatalf("premise: an item of this test is charged %d bytes, and the root's half of the piece is %d", got, manifestPartTarget/2)
	}
	fit := int(manifestPartTarget) / 2 / charge
	files := map[string]string{}
	for i := 0; i < fit+2; i++ {
		name := fmt.Sprintf("%0*d.gemspec", pathLen-len(".gemspec"), i)
		files[name] = "Gem::Specification.new do |s|\n  s.name = 'x'\nend\n"
	}
	got, err := readOwnNames(writeClone(t, files))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Listed) != fit || got.NotListed != 2 {
		t.Errorf("%d manifests listed and %d not; want %d listed (the root's half of the piece, at %d bytes an item) and 2 not", len(got.Listed), got.NotListed, fit, charge)
	}
	for _, l := range got.Listed {
		if len(l.Path) != pathLen || len(l.Digest) != ownNameDigestLen {
			t.Fatalf("premise: a listed item has a path of %d bytes and a digest of %d", len(l.Path), len(l.Digest))
		}
	}
}

// How large the reading's ONE piece can be. Its list is cut by a charge,
// not by its encoded size, and JSON writes some bytes of a path as six: the
// piece of a clone built for that is several pieces of a pass's size, under
// five, and under a third of a frame. A list whose paths were not charged
// would be larger than that.
func TestTheNamesPieceStaysFarInsideAFrame(t *testing.T) {
	dir := writeClone(t, nil)
	gemspec := []byte("Gem::Specification.new do |s|\n  s.name = 'x'\nend\n")
	// Paths of the bytes JSON writes as six: '<' and '&'.
	for i := 0; i < 2200; i++ {
		sub := filepath.Join(dir, fmt.Sprintf("%s%04d", strings.Repeat("&", 200), i))
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, strings.Repeat("<", 240)+".gemspec"), gemspec, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2200; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("%s%04d.gemspec", strings.Repeat("<", 235), i)), gemspec, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	body, err := encodeManifestFrame(&manifestFrame{T: framePart, Part: &manifestPart{OwnNames: got}})
	if err != nil {
		t.Fatal(err)
	}
	if got.NotListed == 0 || len(got.Listed) < 1000 {
		t.Fatalf("premise: the list was cut: %d listed, %d not", len(got.Listed), got.NotListed)
	}
	if int64(len(body)) <= manifestPartTarget {
		t.Fatalf("premise: this clone's piece (%d bytes) is larger than a pass's (%d): its paths are written at six bytes a byte", len(body), manifestPartTarget)
	}
	if int64(len(body)) > 5*manifestPartTarget || int64(len(body)) > manifestFrameLimit/3 {
		t.Errorf("the piece is %d bytes: more than five pieces of a pass (%d) or a third of a frame (%d)", len(body), 5*manifestPartTarget, manifestFrameLimit/3)
	}
	if _, err := checkOwnNames(got); err != nil {
		t.Errorf("the parent refuses what the child read: %v", err)
	}
}

// The example of a deeper manifest is one whose path can be stored as it
// is: when the first deep named manifest lies at a path that cannot, the
// next that can is the example, and the parent takes the reading.
func TestTheDeepExampleIsAPathThatCanBeStored(t *testing.T) {
	dir := writeClone(t, map[string]string{
		"a\x01b/x/y/package.json": `{"name":"first-and-unstorable"}`,
		"b/x/y/package.json":      `{"name":"second"}`,
	})
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.DeepExample != "b/x/y/package.json" || tallyOf(got.Tally)["npm deeper named standalone"] != 2 {
		t.Errorf("the example is %q and the tally %v; want the second deep manifest, and both counted", got.DeepExample, got.Tally)
	}
	if _, err := checkOwnNames(got); err != nil {
		t.Errorf("the parent refuses the reading: %v", err)
	}
	// With none that can be stored there is no example, and the reading
	// still arrives.
	only, err := readOwnNames(writeClone(t, map[string]string{"a\x01b/x/y/package.json": `{"name":"n"}`}))
	if err != nil || only.DeepExample != "" {
		t.Fatalf("a clone whose one deep manifest is at an unstorable path: example %q, %v", only.DeepExample, err)
	}
	if _, err := checkOwnNames(only); err != nil {
		t.Errorf("the parent refuses the reading: %v", err)
	}
}

// A manifest whose declared name is megabytes long costs the piece the
// sixty-four bytes of a digest, and the digest is the name's.
func TestANameOfMegabytesCrossesAsItsDigest(t *testing.T) {
	long := strings.Repeat("n", 3<<20)
	dir := writeClone(t, map[string]string{
		"package.json":   `{"name":"` + long + `"}`,
		"sub/Cargo.toml": "[package]\nname = \"" + long + "x\"\n",
		"sub/go.mod":     "module " + long + "\n",
	})
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, OwnNames: true}, testLimits(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || run.ownNames == nil {
		t.Fatalf("the reading: %v, %v", err, run.ownNamesErr)
	}
	t.Cleanup(run.close)
	for p, name := range map[string]string{"package.json": long, "sub/Cargo.toml": long + "x", "sub/go.mod": long} {
		l := run.ownNames.listed[p]
		if l.State != ownNameNamed || l.Digest != ownNameDigest(name) || len(l.Digest) != ownNameDigestLen {
			t.Errorf("%s: state %q, a digest of %d bytes that is the name's: %v", p, l.State, len(l.Digest), l.Digest == ownNameDigest(name))
		}
	}
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	body, err := encodeManifestFrame(&manifestFrame{T: framePart, Part: &manifestPart{OwnNames: got}})
	if err != nil || len(body) > 4096 {
		t.Errorf("three names of three megabytes each cross in %d bytes (%v)", len(body), err)
	}
	// Equal names have equal digests and different names different ones;
	// the comparison is of nothing else.
	c := compareOwnNames(run.ownNames, []db.ManifestRow{
		{ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: long},
		{ManifestPath: "sub/Cargo.toml", ManifestType: "cargo", PackageNameDeclared: long},
		{ManifestPath: "sub/go.mod", ManifestType: "go", PackageNameDeclared: long},
	})
	if c.agree != 2 || c.differ != 1 {
		t.Errorf("agree %d, differ %d; want 2 and 1 (the crate's name is one byte longer)", c.agree, c.differ)
	}
}

// A name the store would not hold as it is (a zero byte, bytes that are not
// UTF-8) is counted so, and is no name for the comparison: the worker's row
// for the same file has none either.
func TestANameTheStoreWouldNotHoldIsNoName(t *testing.T) {
	dir := writeClone(t, map[string]string{
		"package.json":     `{"name":"a\u0000b"}`,
		"sub/Cargo.toml":   "[package]\nname = \"\xff\xfe\"\n",
		"sub/package.json": `{"name":"fine"}`,
	})
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	states := map[string]string{}
	for _, l := range got.Listed {
		states[l.Path] = l.State + "/" + fmt.Sprint(l.Digest != "")
	}
	want := map[string]string{"package.json": ownNameNotStorable + "/false", "sub/Cargo.toml": ownNameNotStorable + "/false", "sub/package.json": ownNameNamed + "/true"}
	if !reflect.DeepEqual(states, want) {
		t.Errorf("states %v, want %v", states, want)
	}
	if _, err := checkOwnNames(got); err != nil {
		t.Errorf("the parent refuses the reading: %v", err)
	}
}

// A manifest at a path that cannot be stored as it is, is counted and not
// listed; a file that cannot be read is counted as that.
func TestAManifestAtAPathThatCannotBeStoredIsCountedAndNotListed(t *testing.T) {
	dir := writeClone(t, map[string]string{"ok/package.json": `{"name":"ok"}`})
	odd := filepath.Join(dir, "odd\x01dir")
	if err := os.MkdirAll(odd, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(odd, "package.json"), []byte(`{"name":"odd"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	unreadable := filepath.Join(dir, "ok", "Cargo.toml")
	if err := os.WriteFile(unreadable, []byte("[package]\nname = \"x\"\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	got, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.PathsNotStorable != 1 || len(got.Listed) != 2 || tallyOf(got.Tally)["npm first_level named standalone"] != 2 {
		t.Errorf("paths not storable %d, listed %d, tally %v; want 1, 2 and both package.json files counted", got.PathsNotStorable, len(got.Listed), got.Tally)
	}
	if os.Geteuid() != 0 && tallyOf(got.Tally)["cargo first_level unreadable standalone"] != 1 {
		t.Errorf("a file that cannot be opened is not counted as unreadable: %v", got.Tally)
	}
	read, err := checkOwnNames(got)
	if err != nil {
		t.Fatalf("the parent refuses the reading: %v", err)
	}
	// A stored row is not called "not in the clone" while a manifest was
	// left out of the list.
	c := compareOwnNames(read, []db.ManifestRow{{ManifestPath: "odd?dir/package.json", ManifestType: "npm", PackageNameDeclared: "odd"}})
	if c.workerOnlyNotCompared != 1 || c.workerOnlyNotInClone != 0 || c.analysisNotCompared != 1 {
		t.Errorf("not compared %d, not in the clone %d, named and not compared %d; want 1, 0, 1", c.workerOnlyNotCompared, c.workerOnlyNotInClone, c.analysisNotCompared)
	}
}

// A pipe named as a manifest is counted as unreadable and never opened: a
// read of a pipe nobody writes to does not return.
func TestAPipeNamedAsAManifestIsNotOpened(t *testing.T) {
	dir := writeClone(t, map[string]string{"web/package.json": `{"name":"web"}`})
	if err := syscall.Mkfifo(filepath.Join(dir, "package.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	// And one named as a pom, which the reading's Maven walk meets first.
	if err := syscall.Mkfifo(filepath.Join(dir, "web", "pom.xml"), 0o600); err != nil {
		t.Fatal(err)
	}
	type result struct {
		got *manifestWireOwnNames
		err error
	}
	done := make(chan result, 1)
	go func() {
		got, err := readOwnNames(dir)
		done <- result{got, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		if got := tallyOf(r.got.Tally); got["npm root unreadable root"] != 1 || got["npm first_level named standalone"] != 1 || got["maven first_level unreadable maven_not_measured"] != 1 {
			t.Errorf("the tally with pipes named package.json and pom.xml: %v; want each counted as unreadable, and the file beside them read", got)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the reading did not return: it opened the pipe")
	}
}

// A child stopped INSIDE a pass, or refused for what it sent in one, ends
// exactly as it does for an analysis that did not ask for the names: the
// same error, the same passes kept or not, and nothing of the names. The
// stand-ins are the ones the passes' own tests use.
func TestAChildThatFailsInAPassEndsTheSameWithTheNamesAskedFor(t *testing.T) {
	dir := writeClone(t, map[string]string{"package.json": `{"dependencies":{"a":"1"}}`})
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	limits := ManifestLimits{CPU: 20 * time.Second, HeapBytes: 8 << 20}
	modes := []string{"oversized", "truncated", "not-json", "garbage-first", "unknown-field", "outside", "absolute", "unknown-manager", "unknown-kind", "counts",
		"too-much", "silent", "wrong-frame", "names-in-declarations", "crash", "partial-then-die", "wrong-pass-ended",
		"one-pass-of-three", "two-passes-then-the-memory-limit", "three-passes-then-rubbish",
		"lock-outside", "lock-twice", "lock-count", "lock-with-declarations", "lockfiles-in-declarations", "r7-path-dot", "r7-reason"}
	type ending struct {
		Err, Attempt string
		Stale        bool
		Passes       passesOf
		Own          bool
	}
	// A crashed child's own words hold addresses of its process, which no
	// two processes share: they are not part of how the run ended.
	addresses := regexp.MustCompile(`0x[0-9a-f]+`)
	end := func(mode string, own bool) ending {
		misbehaving(t, mode)
		run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5, OwnNames: own}, limits, &mapPomSource{other: manifest.RemoteNotFound}, quiet)
		e := ending{}
		if err != nil {
			e.Err = addresses.ReplaceAllString(err.Error(), "0x")
			var child *errManifestChild
			if errors.As(err, &child) {
				e.Attempt, e.Stale = child.Attempt, child.Stale
			}
		}
		if run != nil {
			e.Passes = passesOfRun(t, run, err)
			for pass, text := range e.Passes.PassErrs {
				e.Passes.PassErrs[pass] = addresses.ReplaceAllString(text, "0x")
			}
			e.Own = run.ownNames != nil || run.ownNamesErr != nil || run.ownNamesCPU != 0
			run.close()
		}
		return e
	}
	failed := 0
	for _, mode := range modes {
		off, on := end(mode, false), end(mode, true)
		if !reflect.DeepEqual(on, off) {
			t.Errorf("%s: the run ends otherwise with the names asked for:\n with %+v\n without %+v", mode, on, off)
		}
		if off.Err == "" {
			t.Errorf("%s: premise: the stand-in did not fail a pass", mode)
			continue
		}
		failed++
		if on.Own {
			t.Errorf("%s: a run that failed in a pass holds something of the names", mode)
		}
	}
	if failed != len(modes) || len(modes) < 25 {
		t.Errorf("%d of %d stand-ins failed in a pass", failed, len(modes))
	}
}

// A clone whose root cannot be read has no reading: an error, not a reading
// of nothing.
func TestAMissingCloneIsNoReadingOfTheNames(t *testing.T) {
	gone := filepath.Join(t.TempDir(), "gone")
	if got, err := readOwnNames(gone); got != nil || err == nil {
		t.Fatalf("a clone that is not there: %+v, %v", got, err)
	}
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: gone, OwnNames: true}, testLimits(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	var root *errManifestRoot
	if err != nil || run.ownNames != nil || !errors.As(run.ownNamesErr, &root) {
		t.Errorf("through the child: run error %v, names %+v, their error %v; want no run error (the passes say their own) and the root error for the names", err, run.ownNames, run.ownNamesErr)
	}
	for _, pass := range manifestPassesAll {
		if !errors.As(run.passErr(pass, err), &root) {
			t.Errorf("the %s pass of a clone that is not there: %v", pass, run.passErr(pass, err))
		}
	}
}

// --- the limits ----------------------------------------------------------

// heavyRecipesForTheNamesOnly is how many directories hold the recipe in
// the clone of the test below, whose CPU limit must lie far above what the
// three passes cost and far below what the reading costs. Each directory
// adds a walk to the passes and a parse of three megabytes to the reading,
// and the race detector slows the parse about three and a half times and
// the walk hardly at all, so under it a third of the directories keep the
// reading as far past the limit and bring the passes further inside it.
// Measured on the machine this was written on, the real child's CPU:
//
//	1,000 directories, no detector:   passes 0.09 s, the reading 12 s
//	  300 directories, the detector:  passes 0.07 s, the reading 13 s
//
// against the limit of two seconds: more than twenty times the passes and
// a sixth of the reading, both ways. A slower machine moves both figures up
// together, so the passes have the wide side; the test logs the passes'
// figure against the limit, and prints it when it fails.
func heavyRecipesForTheNamesOnly() int {
	if manifestRaceEnabled {
		return 300
	}
	return 1000
}

// heavyForTheNamesOnly is a clone whose three passes cost next to nothing
// and whose reading of the names costs seconds of CPU: one conda recipe of
// some megabytes of short lines, which no pass reads (it is no dependency
// manifest), linked into many directories.
func heavyForTheNamesOnly(t *testing.T, links int) string {
	t.Helper()
	dir := writeClone(t, map[string]string{
		"package.json":     `{"name":"root","dependencies":{"left-pad":"^1.3.0"}}`,
		"yarn.lock":        "left-pad@^1.3.0:\n  version \"1.3.0\"\n",
		"requirements.txt": "requests==2.31.0\n",
	})
	heavy := filepath.Join(dir, "meta.yaml")
	if err := os.WriteFile(heavy, bytes.Repeat([]byte("a:\n"), 1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < links; i++ {
		sub := filepath.Join(dir, fmt.Sprintf("r%04d", i))
		if err := os.Mkdir(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(heavy, filepath.Join(sub, "meta.yaml")); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// The reading of the names killed by the CPU limit: the three passes stand,
// exactly as from a child that was not asked, the run has no error, and the
// names have the limit's.
func TestTheNamesStoppedAtTheCPULimitLeaveThePassesWhole(t *testing.T) {
	recipes := heavyRecipesForTheNamesOnly()
	dir := heavyForTheNamesOnly(t, recipes)
	limits := ManifestLimits{CPU: 2 * time.Second, HeapBytes: 512 << 20}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	req := manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5}

	off, offErr := runManifestChild(context.Background(), req, limits, nil, quiet)
	if offErr != nil {
		t.Fatalf("premise: the three passes of this clone (%d directories) do not fit the CPU limit of %s: %v", recipes, limits.CPU, offErr)
	}
	t.Cleanup(off.close)
	req.OwnNames = true
	began := time.Now()
	on, onErr := runManifestChild(context.Background(), req, limits, nil, quiet)
	if onErr != nil {
		t.Fatalf("the run failed with the names asked for: %v; want no error: the passes are whole (the child's CPU limit was %s; its passes used %s with no names asked for)",
			onErr, limits.CPU, off.cpu.Round(time.Millisecond))
	}
	t.Cleanup(on.close)
	// How far inside the limit the passes were, and, when the reading was
	// not stopped, what it cost: in every failure below, and in the log of
	// a run with -v.
	cost := fmt.Sprintf("%d directories; the child's CPU limit was %s; its passes used %s with no names asked for and %s with them; a reading that arrived used %s",
		recipes, limits.CPU, off.cpu.Round(time.Millisecond), on.cpu.Round(time.Millisecond), on.ownNamesCPU.Round(time.Millisecond))
	t.Log(cost)
	var child *errManifestChild
	if on.ownNames != nil || !errors.As(on.ownNamesErr, &child) || child.Attempt != model.InventoryAttemptReadCPULimit {
		// The margin first, and not the reading itself: one that arrived
		// lists a thousand manifests.
		t.Fatalf("%s. The names arrived: %v; their error: %v (after %s by the clock); want none, and the CPU limit", cost, on.ownNames != nil, on.ownNamesErr, time.Since(began).Round(time.Millisecond))
	}
	if !strings.Contains(on.ownNamesErr.Error(), "collection.manifest_read_cpu_seconds allows (2s)") || !strings.Contains(on.ownNamesErr.Error(), "declared package names") {
		t.Errorf("the error does not say what was being read and under which setting: %v", on.ownNamesErr)
	}
	if got, want := passesOfRun(t, on, onErr), passesOfRun(t, off, offErr); !reflect.DeepEqual(got, want) {
		t.Errorf("the passes differ after the names were stopped:\n with %+v\n without %+v", got, want)
	}
}

// --- a child that misbehaves while it reads the names ---------------------

// ownNamesMisbehave makes the stand-in child (manifest_child_test.go) send
// three whole passes and then do one wrong thing, named by mode, where the
// reading of the names goes. It does not return for a mode of its own.
func ownNamesMisbehave(mode, dir string, frame func(*manifestFrame), raw func(uint32, string), end func(manifestDone)) {
	if !strings.HasPrefix(mode, "own-") {
		return
	}
	names := func() {
		frame(&manifestFrame{T: framePart, Part: &manifestPart{Names: []manifestNameCount{{"Python", "requests", 2}}}})
		end(manifestDone{LockfilesListed: true})
	}
	rest := func() {
		frame(&manifestFrame{T: framePart, Part: &manifestPart{Deps: []model.LibyearDep{{Name: "n", Manager: "npm", ManifestPath: "package.json"}}}})
		end(manifestDone{Found: 1, Parsed: 1})
		// The child's CPU time when its passes were done.
		end(manifestDone{CPUNanos: 7})
	}
	piece := func(o *manifestWireOwnNames) { frame(&manifestFrame{T: framePart, Part: &manifestPart{OwnNames: o}}) }
	done := func(d manifestDone) {
		d.Pass = manifestPassOwnNames
		frame(&manifestFrame{T: frameDone, Done: &d})
	}
	digest := ownNameDigest("n")
	good := func() *manifestWireOwnNames {
		return &manifestWireOwnNames{Modules: ownModulesNotSettled,
			Listed: []manifestWireOwnName{{Path: "package.json", State: ownNameNamed, Digest: digest, Evidence: ownEvidenceRoot}},
			Tally:  []manifestWireOwnTally{{Type: "npm", Reach: ownReachRoot, State: ownNameNamed, Evidence: ownEvidenceRoot, N: 1}}}
	}
	if mode == "own-in-a-pass" {
		// The names sent while a pass is read: the protocol of the PASSES is
		// broken, and nothing is kept.
		piece(good())
		names()
		rest()
		os.Exit(0)
	}
	names()
	rest()
	switch mode {
	case "own-good":
		piece(good())
		done(manifestDone{CPUNanos: 12})
	case "own-good-then-cpu":
		piece(good())
		done(manifestDone{})
		os.Exit(manifestExitCPU)
	case "own-cpu":
		os.Exit(manifestExitCPU)
	case "own-memory":
		os.Exit(manifestExitMemory)
	case "own-silent":
	case "own-crash":
		os.Stderr.WriteString("panic: in the names\n")
		os.Exit(3)
	case "own-partial-then-cpu":
		piece(good())
		os.Exit(manifestExitCPU)
	case "own-rubbish":
		raw(9, "not json!")
	case "own-oversized":
		raw(uint32(manifestFrameLimit)+1, "x")
	case "own-wrong-frame":
		frame(&manifestFrame{T: framePom, Pom: &manifestPomAsk{Group: "g", Artifact: "a", Version: "1"}})
	case "own-log":
		frame(&manifestFrame{T: frameLog, Log: &manifestLog{Level: int(slog.LevelWarn), Msg: "a line from the names"}})
		piece(good())
		done(manifestDone{})
	case "own-two-pieces":
		piece(good())
		piece(good())
		done(manifestDone{})
	case "own-with-declarations":
		frame(&manifestFrame{T: framePart, Part: &manifestPart{OwnNames: good(), Deps: []model.LibyearDep{{Name: "n", Manager: "npm", ManifestPath: "package.json"}}}})
		done(manifestDone{})
	case "own-done-without-a-piece":
		done(manifestDone{})
	case "own-done-of-a-pass":
		piece(good())
		frame(&manifestFrame{T: frameDone, Done: &manifestDone{Pass: manifestPassLockfiles}})
	case "own-root-error":
		done(manifestDone{RootError: "lstat /clone: no such file or directory"})
	case "own-hang":
		piece(good())
		// Said to the test through the clone's directory: the passes are
		// done and the reading is where this child stays.
		_ = os.WriteFile(filepath.Join(dir, ownNamesHangMarker), nil, 0o600)
		time.Sleep(time.Hour)
	case "own-rubbish-then-hang":
		raw(9, "not json!")
		time.Sleep(time.Hour)
	default:
		o := good()
		switch mode {
		case "own-path-outside":
			o.Listed[0].Path = "../package.json"
		case "own-path-absolute":
			o.Listed[0].Path = "/etc/package.json"
		case "own-path-dot":
			// A spelling of a path inside the clone that the passes do not
			// write, consistent in everything else.
			o.Listed[0].Path, o.Listed[0].Evidence = "./package.json", ownEvidenceStandalone
			o.Tally[0].Reach, o.Tally[0].Evidence = ownReachFirst, ownEvidenceStandalone
		case "own-path-not-text":
			o.Listed[0].Path, o.Listed[0].Evidence = "we\x01b/package.json", ownEvidenceStandalone
			o.Tally[0].Reach, o.Tally[0].Evidence = ownReachFirst, ownEvidenceStandalone
		case "own-root-evidence-below-the-root":
			o.Listed[0].Path = "web/package.json"
			o.Tally[0].Reach = ownReachFirst
		case "own-path-deep":
			o.Listed[0].Path, o.Listed[0].Evidence = "a/b/package.json", ownEvidenceStandalone
			o.Tally[0].Reach, o.Tally[0].Evidence = ownReachDeep, ownEvidenceStandalone
		case "own-path-not-a-manifest":
			o.Listed[0].Path = "README.md"
		case "own-path-not-a-manifest-unread":
			// The one thing a file that is no manifest could say of itself
			// and pass the list's own rules: the tally has no line for it.
			o.Listed[0] = manifestWireOwnName{Path: "README.md", State: ownNameNoReader, Evidence: ownEvidenceRoot}
		case "own-state-of-a-listed-one":
			// A state that is not one, on a listed manifest alone.
			o.Listed[0].State, o.Listed[0].Digest = "made_up", ""
		case "own-path-twice":
			o.Listed = append(o.Listed, o.Listed[0])
			o.Tally[0].N = 2
		case "own-state":
			o.Listed[0].State, o.Tally[0].State = "made_up", "made_up"
		case "own-digest-missing":
			o.Listed[0].Digest = ""
		case "own-digest-not-one":
			o.Listed[0].Digest = strings.Repeat("Z", ownNameDigestLen)
		case "own-digest-short":
			o.Listed[0].Digest = digest[:10]
		case "own-digest-without-a-name":
			o.Listed[0].State, o.Tally[0].State = ownNameNoName, ownNameNoName
		case "own-no-reader-of-a-read-type":
			o.Listed[0].State, o.Listed[0].Digest, o.Tally[0].State = ownNameNoReader, "", ownNameNoReader
		case "own-evidence":
			o.Listed[0].Evidence, o.Tally[0].Evidence = "made_up", "made_up"
		case "own-evidence-not-the-roots":
			o.Listed[0].Evidence, o.Tally[0].Evidence = ownEvidenceStandalone, ownEvidenceStandalone
		case "own-module-of-no-pom":
			o.Modules, o.MavenTrees = ownModulesMeasured, 1
			o.Listed[0].Path, o.Listed[0].Evidence = "web/package.json", ownEvidenceMavenModule
			o.Tally[0].Reach, o.Tally[0].Evidence = ownReachFirst, ownEvidenceMavenModule
		case "own-module-with-no-tree":
			o.Modules = ownModulesMeasured
			o.Listed[0] = manifestWireOwnName{Path: "web/pom.xml", State: ownNameNamed, Digest: digest, Evidence: ownEvidenceMavenModule}
			o.Tally[0] = manifestWireOwnTally{Type: "maven", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceMavenModule, N: 1}
		case "own-module-not-measured":
			o.Listed[0] = manifestWireOwnName{Path: "web/pom.xml", State: ownNameNamed, Digest: digest, Evidence: ownEvidenceMavenModule}
			o.Tally[0] = manifestWireOwnTally{Type: "maven", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceMavenModule, N: 1}
		case "own-pom-standalone-not-measured":
			o.Listed[0] = manifestWireOwnName{Path: "web/pom.xml", State: ownNameNamed, Digest: digest, Evidence: ownEvidenceStandalone}
			o.Tally[0] = manifestWireOwnTally{Type: "maven", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceStandalone, N: 1}
		case "own-modules-state":
			o.Modules = "made_up"
		case "own-trees-not-measured":
			o.MavenTrees = 3
		case "own-trees-not-whole-not-measured":
			o.MavenTreesNotWhole = 3
		case "own-module-not-whole-with-no-such-tree":
			// A pom of a tree not read whole, in a reading that says it
			// has no such tree.
			o.Modules, o.MavenTrees = ownModulesMeasured, 1
			o.Listed[0] = manifestWireOwnName{Path: "web/pom.xml", State: ownNameNamed, Digest: digest, Evidence: ownEvidenceMavenModuleNotWhole}
			o.Tally[0] = manifestWireOwnTally{Type: "maven", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceMavenModuleNotWhole, N: 1}
		case "own-module-not-whole-of-no-pom":
			o.Modules, o.MavenTreesNotWhole = ownModulesMeasured, 1
			o.Listed[0].Path, o.Listed[0].Evidence = "web/package.json", ownEvidenceMavenModuleNotWhole
			o.Tally[0].Reach, o.Tally[0].Evidence = ownReachFirst, ownEvidenceMavenModuleNotWhole
		case "own-first-level-count-negative":
			o.FirstLevelDirs = -1
		case "own-first-level-entries-negative":
			o.FirstLevelEntriesMax = -1
		case "own-trees-not-whole-negative":
			o.Modules, o.MavenTreesNotWhole = ownModulesMeasured, -1
		case "own-tally-type":
			o.Tally[0].Type = "made_up"
		case "own-tally-reach":
			// A reach that is not one, on a line consistent in everything
			// else: a manifest not at the root, standalone, not listed.
			o.Tally = append(o.Tally, manifestWireOwnTally{Type: "npm", Reach: "made_up", State: ownNameNamed, Evidence: ownEvidenceStandalone, N: 1})
			o.NotListed = 1
		case "own-tally-zero":
			o.Tally[0].N = 0
		case "own-tally-negative":
			o.Tally = append(o.Tally, manifestWireOwnTally{Type: "cargo", Reach: ownReachDeep, State: ownNameNamed, Evidence: ownEvidenceStandalone, N: -1})
		case "own-tally-twice":
			o.Tally = append(o.Tally, o.Tally[0])
		case "own-tally-overflow":
			o.Tally[0].N = int(^uint(0) >> 1)
			o.Tally = append(o.Tally, manifestWireOwnTally{Type: "cargo", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceStandalone, N: int(^uint(0) >> 1)})
		case "own-listed-not-counted":
			o.Tally[0].Type = "cargo"
		case "own-more-listed-than-counted":
			o.Listed = append(o.Listed, manifestWireOwnName{Path: "composer.json", State: ownNameNamed, Digest: digest, Evidence: ownEvidenceRoot})
		case "own-counts-do-not-add":
			o.NotListed = 4
		case "own-not-storable-does-not-add":
			o.PathsNotStorable = 1
		case "own-count-negative":
			o.Symlinks = -1
		case "own-example-not-deep":
			o.DeepExample = "web/package.json"
		case "own-example-outside":
			o.DeepExample = "../../a/package.json"
		case "own-example-not-a-manifest":
			o.DeepExample = "a/b/README.md"
		default:
			os.Exit(91) // a mode this function does not have
		}
		piece(o)
		done(manifestDone{})
	}
	os.Exit(0)
}

// Whatever becomes of the reading of the names, a child that had finished
// its three passes leaves them whole and the run without an error: they are
// what an analysis that did not ask for the names holds from the same child.
// The names have their own error, and it says what happened.
func TestWhateverEndsTheReadingOfTheNamesLeavesThePassesWhole(t *testing.T) {
	dir := writeClone(t, nil)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	limits := ManifestLimits{CPU: 20 * time.Second, HeapBytes: 8 << 20}
	req := manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5, OwnNames: true}

	// What the same child leaves an analysis that did not ask.
	misbehaving(t, "own-silent")
	notAsking := req
	notAsking.OwnNames = false
	plain, plainErr := runManifestChild(context.Background(), notAsking, limits, nil, quiet)
	if plainErr != nil || plain.ownNames != nil || plain.ownNamesErr != nil {
		t.Fatalf("premise: the stand-in's three passes, not asked for the names: %v", plainErr)
	}
	want := passesOfRun(t, plain, plainErr)
	if len(want.PassErrs) != 0 || want.Names["Python"]["requests"] != 2 || len(want.Decl.Deps) != 1 {
		t.Fatalf("premise: the stand-in's three passes: %+v", want)
	}

	cases := map[string]struct {
		says    string
		attempt string
		root    bool
	}{
		"own-cpu":                                {"used more CPU time than collection.manifest_read_cpu_seconds allows (20s)", model.InventoryAttemptReadCPULimit, false},
		"own-partial-then-cpu":                   {"used more CPU time", model.InventoryAttemptReadCPULimit, false},
		"own-memory":                             {"held more memory than collection.manifest_read_memory_mb allows (8 MiB)", model.InventoryAttemptReadMemoryLimit, false},
		"own-silent":                             {"ended without the declared package names", model.InventoryAttemptReadFailed, false},
		"own-crash":                              {"failed while it read the declared package names: exit status 3; it wrote: panic: in the names", model.InventoryAttemptReadFailed, false},
		"own-rubbish":                            {"declared package names were refused: a frame is not what this protocol sends", model.InventoryAttemptReadFailed, false},
		"own-oversized":                          {"declared package names were refused: a frame is larger than the limit", model.InventoryAttemptReadFailed, false},
		"own-wrong-frame":                        {`it sent a "pom" frame, which a child does not send while it reads the declared names`, model.InventoryAttemptReadFailed, false},
		"own-log":                                {`it sent a "log" frame`, model.InventoryAttemptReadFailed, false},
		"own-two-pieces":                         {`it sent a "part" frame`, model.InventoryAttemptReadFailed, false},
		"own-with-declarations":                  {`it sent a "part" frame`, model.InventoryAttemptReadFailed, false},
		"own-done-without-a-piece":               {"ended the reading of the declared names without sending them", model.InventoryAttemptReadFailed, false},
		"own-done-of-a-pass":                     {`it sent a "done" frame`, model.InventoryAttemptReadFailed, false},
		"own-root-error":                         {"no such file or directory", "", true},
		"own-path-outside":                       {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-path-absolute":                      {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-path-deep":                          {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-path-dot":                           {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-path-not-text":                      {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-root-evidence-below-the-root":       {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-path-not-a-manifest":                {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-path-not-a-manifest-unread":         {"more manifests are listed than the tally counts", model.InventoryAttemptReadFailed, false},
		"own-state-of-a-listed-one":              {"more manifests are listed than the tally counts", model.InventoryAttemptReadFailed, false},
		"own-path-twice":                         {"or not once", model.InventoryAttemptReadFailed, false},
		"own-state":                              {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-digest-missing":                     {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-digest-not-one":                     {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-digest-short":                       {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-digest-without-a-name":              {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-no-reader-of-a-read-type":           {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-evidence":                           {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-evidence-not-the-roots":             {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-module-of-no-pom":                   {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-module-with-no-tree":                {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-module-not-measured":                {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-pom-standalone-not-measured":        {"is not one the reading lists", model.InventoryAttemptReadFailed, false},
		"own-modules-state":                      {"Maven trees' state is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-trees-not-measured":                 {"Maven trees' state is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-trees-not-whole-not-measured":       {"Maven trees' state is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-module-not-whole-with-no-such-tree": {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-module-not-whole-of-no-pom":         {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-first-level-count-negative":         {"is not a count", model.InventoryAttemptReadFailed, false},
		"own-first-level-entries-negative":       {"is not a count", model.InventoryAttemptReadFailed, false},
		"own-trees-not-whole-negative":           {"is not a count", model.InventoryAttemptReadFailed, false},
		"own-tally-type":                         {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-tally-reach":                        {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-tally-zero":                         {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-tally-negative":                     {"tally is not one the reading gives", model.InventoryAttemptReadFailed, false},
		"own-tally-twice":                        {"or not once", model.InventoryAttemptReadFailed, false},
		"own-tally-overflow":                     {"does not add up to a count", model.InventoryAttemptReadFailed, false},
		"own-listed-not-counted":                 {"more manifests are listed than the tally counts", model.InventoryAttemptReadFailed, false},
		"own-more-listed-than-counted":           {"more manifests are listed than the tally counts", model.InventoryAttemptReadFailed, false},
		"own-counts-do-not-add":                  {"counts do not add up", model.InventoryAttemptReadFailed, false},
		"own-not-storable-does-not-add":          {"counts do not add up", model.InventoryAttemptReadFailed, false},
		"own-count-negative":                     {"is not a count", model.InventoryAttemptReadFailed, false},
		"own-example-not-deep":                   {"example of a deeper manifest is not one", model.InventoryAttemptReadFailed, false},
		"own-example-outside":                    {"example of a deeper manifest is not one", model.InventoryAttemptReadFailed, false},
		"own-example-not-a-manifest":             {"example of a deeper manifest is not one", model.InventoryAttemptReadFailed, false},
	}
	for mode, c := range cases {
		misbehaving(t, mode)
		run, err := runManifestChild(context.Background(), req, limits, nil, quiet)
		if err != nil {
			t.Errorf("%s: the run has the error %v; want none: the passes are whole", mode, err)
			continue
		}
		if got := passesOfRun(t, run, err); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the passes are not what the child that was not asked left:\n got %+v\nwant %+v", mode, got, want)
		}
		var child *errManifestChild
		var root *errManifestRoot
		switch {
		case run.ownNames != nil || run.ownNamesErr == nil:
			t.Errorf("%s: the names are %+v with the error %v; want none and a reason", mode, run.ownNames, run.ownNamesErr)
		case !strings.Contains(run.ownNamesErr.Error(), c.says):
			t.Errorf("%s: the names' error is %q; want it to say %q", mode, run.ownNamesErr, c.says)
		case c.root && !errors.As(run.ownNamesErr, &root):
			t.Errorf("%s: the names' error is not the root's: %v", mode, run.ownNamesErr)
		case !c.root && (!errors.As(run.ownNamesErr, &child) || child.Attempt != c.attempt):
			t.Errorf("%s: the names' error is %v; want a reading that ended %q", mode, run.ownNamesErr, c.attempt)
		}
		run.close()
	}

	// The names that arrive whole stand, whatever ended the child after
	// them, as a pass that finished does.
	for _, mode := range []string{"own-good", "own-good-then-cpu"} {
		misbehaving(t, mode)
		run, err := runManifestChild(context.Background(), req, limits, nil, quiet)
		if err != nil || run.ownNames == nil || run.ownNamesErr != nil || len(run.ownNames.listed) != 1 {
			t.Errorf("%s: run error %v, names %+v, their error %v; want the names", mode, err, run.ownNames, run.ownNamesErr)
			continue
		}
		// What the reading cost is the child's CPU time at its end less its
		// time when the passes were done; the passes' own figure is theirs.
		if mode == "own-good" && (run.ownNamesCPU != 5 || run.cpu != 7) {
			t.Errorf("%s: the reading's CPU time is %d ns and the passes' %d ns; the child said 12 at the end and 7 when the passes were done", mode, run.ownNamesCPU, run.cpu)
		}
		if got := passesOfRun(t, run, err); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the passes differ: %+v", mode, got)
		}
		run.close()
	}

	// The names sent INSIDE a pass break the passes' own protocol, as any
	// frame a pass does not send: nothing is kept, with the key on or off.
	misbehaving(t, "own-in-a-pass")
	for _, own := range []bool{true, false} {
		r := req
		r.OwnNames = own
		run, err := runManifestChild(context.Background(), r, limits, nil, quiet)
		if err == nil || run.anyFinished() || !strings.Contains(err.Error(), "a pass sent declared package names") {
			t.Errorf("names inside a pass (asked for %v): error %v, finished %v; want the run refused and nothing kept", own, err, run.anyFinished())
		}
	}
}

// ownNamesHangMarker is the file the stand-in that stays in the reading
// leaves in the clone's directory when its passes are done.
const ownNamesHangMarker = "the-stand-in-is-in-the-reading"

// The parent's clock stopping the child while it reads the names is the
// names' failure; a child that is refused there is ended at once; a shutdown
// at that moment is a shutdown, and says nothing.
//
// No part of this rests on how fast the machine is (review round 1: a fixed
// 300 ms for a child to be started and send three passes failed under
// load). The clock's allowance is raised until the stand-in's passes fit
// inside it, and the shutdown waits for the stand-in to say it is in the
// reading.
func TestTheClockAndAShutdownWhileTheNamesAreRead(t *testing.T) {
	savedAllow, savedEvery := manifestWallAllowance, manifestWallCheckEvery
	manifestWallCheckEvery = 50 * time.Millisecond
	t.Cleanup(func() { manifestWallAllowance, manifestWallCheckEvery = savedAllow, savedEvery })
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	var child *errManifestChild
	// underTheClock runs the stand-in with a clock allowance that is
	// doubled for as long as again says the clock came too soon.
	const longest = 2 * time.Minute
	underTheClock := func(mode string, first time.Duration, again func(run *manifestRun, err error) bool) (*manifestRun, error) {
		t.Helper()
		for allowance := first; ; allowance *= 2 {
			manifestWallAllowance = func(time.Duration) time.Duration { return allowance }
			misbehaving(t, mode)
			run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: writeClone(t, nil), RemotePomLimit: 5, OwnNames: true}, testLimits(), nil, quiet)
			if allowance >= longest || !again(run, err) {
				return run, err
			}
			run.close()
		}
	}

	// The clock in the reading. Too soon: the clock came inside a pass, and
	// the run has the clock's error.
	run, err := underTheClock("own-hang", 300*time.Millisecond, func(_ *manifestRun, err error) bool { return err != nil })
	if err != nil || !errors.As(run.ownNamesErr, &child) || child.Attempt != model.InventoryAttemptReadTimedOut || run.ownNames != nil {
		t.Fatalf("a child that hangs in the names: run error %v, names' error %v; want no run error and the clock for the names", err, run.ownNamesErr)
	}
	for _, pass := range manifestPassesAll {
		if e := run.passErr(pass, err); e != nil {
			t.Errorf("the %s pass after the clock stopped the names: %v", pass, e)
		}
	}
	run.close()

	// A child that sends what the reading does not send is ended there and
	// then, not left for the clock: the names' error is the refusal, never
	// the clock's. Too soon: the clock came first, inside a pass or before
	// the rubbish was read.
	run, err = underTheClock("own-rubbish-then-hang", 5*time.Second, func(run *manifestRun, err error) bool {
		return err != nil || (errors.As(run.ownNamesErr, &child) && child.Attempt == model.InventoryAttemptReadTimedOut)
	})
	if err != nil || run.ownNamesErr == nil || !strings.Contains(run.ownNamesErr.Error(), "were refused") {
		t.Fatalf("a child that sends rubbish for the names and stays: run error %v, names' error %v; want the names refused, and the child ended for it", err, run.ownNamesErr)
	}
	run.close()

	// A shutdown while the names are read: once the stand-in says it is in
	// the reading, and not a moment sooner.
	dir := writeClone(t, nil)
	misbehaving(t, "own-hang")
	manifestWallAllowance = func(time.Duration) time.Duration { return time.Hour }
	ctx, cancel := context.WithCancel(context.Background())
	inTheReading := make(chan bool, 1)
	go func() {
		for began := time.Now(); time.Since(began) < longest; time.Sleep(10 * time.Millisecond) {
			if _, err := os.Stat(filepath.Join(dir, ownNamesHangMarker)); err == nil {
				inTheReading <- true
				cancel()
				return
			}
		}
		inTheReading <- false
		cancel()
	}()
	run, err = runManifestChild(ctx, manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: 5, OwnNames: true}, testLimits(), nil, quiet)
	if !<-inTheReading {
		t.Fatalf("the stand-in did not reach the reading in %s", longest)
	}
	if !errors.Is(err, context.Canceled) || run != nil {
		t.Errorf("a shutdown while the names were read: run %v, error %v; want no run and the context's own error", run != nil, err)
	}
}

// A panic while the reading's frames are handled is the reading's failure,
// as a frame the parent refuses is: recovered, logged once at ERROR with the
// repository, the child ended, the passes handed on, the run without an
// error.
func TestAPanicWhileTheNamesFramesAreHandledIsContained(t *testing.T) {
	saved := ownNamesCheck
	ownNamesCheck = func(*manifestWireOwnNames) (*ownNamesRead, error) { panic("planted where the piece is checked") }
	t.Cleanup(func() { ownNamesCheck = saved })
	misbehaving(t, "own-good")
	var log bytes.Buffer
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: writeClone(t, nil), RepoID: 88, RemotePomLimit: 5, OwnNames: true},
		ManifestLimits{CPU: 20 * time.Second, HeapBytes: 8 << 20}, nil, slog.New(slog.NewJSONHandler(&log, nil)))
	if err != nil || run == nil {
		t.Fatalf("the panic left the reading: run %v, error %v; want the run and no error", run != nil, err)
	}
	t.Cleanup(run.close)
	var child *errManifestChild
	if run.ownNames != nil || !errors.As(run.ownNamesErr, &child) || !strings.Contains(run.ownNamesErr.Error(), "handling the reading's frames panicked: planted where the piece is checked") {
		t.Errorf("the names: %+v, %v; want none, and an error that says the handling panicked", run.ownNames, run.ownNamesErr)
	}
	for _, pass := range manifestPassesAll {
		if e := run.passErr(pass, err); e != nil {
			t.Errorf("the %s pass after the panic: %v", pass, e)
		}
	}
	if run.names["Python"]["requests"] != 2 || len(run.decl.Deps) != 1 {
		t.Errorf("the passes' results after the panic: %v, %+v", run.names, run.decl)
	}
	lines := jsonLines(t, &log)
	if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["name"] != ownNamesReadingLabel || lines[0]["repo_id"] != 88.0 || !strings.Contains(fmt.Sprint(lines[0]["panic"]), "planted") {
		t.Errorf("logged %v; want ONE ERROR line of the recovered panic, with the reading's name, the repository and the panic's value", lines)
	}
}

// A run that reads every pass says so in ONE Debug line, with the passes'
// own names, whether or not the declared names were asked for after them.
func TestAReaderThatFinishedSaysSoOnceWithOrWithoutTheNames(t *testing.T) {
	dir := writeClone(t, map[string]string{"package.json": `{"name":"root","dependencies":{"a":"1"}}`})
	for _, own := range []bool{false, true} {
		var log bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))
		run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, RepoID: 3, RemotePomLimit: 5, OwnNames: own}, testLimits(), nil, logger)
		if err != nil {
			t.Fatal(err)
		}
		run.close()
		var finished []map[string]any
		for _, line := range jsonLines(t, &log) {
			if line["msg"] == "manifest reader finished" {
				finished = append(finished, line)
			}
		}
		if len(finished) != 1 || finished[0]["level"] != "DEBUG" || finished[0]["passes"] != "names,declarations,lockfiles" || finished[0]["repo_id"] != 3.0 {
			t.Errorf("names asked for %v: the reader's finished lines are %v; want one Debug line naming the three passes", own, finished)
		}
	}
}

// --- the parent's check, on values ---------------------------------------

// The check takes what the reading sends, for every shape of it, and the
// reading it returns holds what was sent.
func TestTheParentTakesAReadingTheChildSends(t *testing.T) {
	d := ownNameDigest("x")
	w := &manifestWireOwnNames{
		Modules: ownModulesMeasured, MavenTrees: 2, MavenTreesNotWhole: 1, NotListed: 1, PathsNotStorable: 1, Symlinks: 3, SkippedDirs: 4, WalkErrors: 5,
		FirstLevelDirs: 60, FirstLevelEntriesMax: 1200,
		DeepExample: "a/b/pom.xml",
		Listed: []manifestWireOwnName{
			{Path: "pom.xml", State: ownNameNamed, Digest: d, Evidence: ownEvidenceRoot},
			{Path: "build.gradle.kts", State: ownNameNoReader, Evidence: ownEvidenceRoot},
			{Path: "m/pom.xml", State: ownNameNamed, Digest: d, Evidence: ownEvidenceMavenModule},
			{Path: "x/pom.xml", State: ownNameNoName, Evidence: ownEvidenceStandalone},
			{Path: "y/pom.xml", State: ownNameNamed, Digest: d, Evidence: ownEvidenceMavenModuleNotWhole},
			{Path: "x/widget.gemspec", State: ownNameTooLarge, Evidence: ownEvidenceStandalone},
			{Path: "x/DESCRIPTION", State: ownNameUnreadable, Evidence: ownEvidenceStandalone},
			{Path: "x/meta.yaml", State: ownNameNotStorable, Evidence: ownEvidenceStandalone},
		},
		Tally: []manifestWireOwnTally{
			{Type: "maven", Reach: ownReachRoot, State: ownNameNamed, Evidence: ownEvidenceRoot, N: 1},
			{Type: "maven", Reach: ownReachRoot, State: ownNameNoReader, Evidence: ownEvidenceRoot, N: 1},
			{Type: "maven", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceMavenModule, N: 2},
			{Type: "maven", Reach: ownReachFirst, State: ownNameNoName, Evidence: ownEvidenceStandalone, N: 1},
			{Type: "maven", Reach: ownReachFirst, State: ownNameNamed, Evidence: ownEvidenceMavenModuleNotWhole, N: 1},
			{Type: "maven", Reach: ownReachDeep, State: ownNameNoName, Evidence: ownEvidenceMavenModuleNotWhole, N: 3},
			{Type: "rubygems", Reach: ownReachFirst, State: ownNameTooLarge, Evidence: ownEvidenceStandalone, N: 2},
			{Type: "cran", Reach: ownReachFirst, State: ownNameUnreadable, Evidence: ownEvidenceStandalone, N: 1},
			{Type: "conda", Reach: ownReachFirst, State: ownNameNotStorable, Evidence: ownEvidenceStandalone, N: 1},
			{Type: "maven", Reach: ownReachDeep, State: ownNameNamed, Evidence: ownEvidenceMavenModule, N: 40},
			{Type: "npm", Reach: ownReachDeep, State: ownNameNamed, Evidence: ownEvidenceStandalone, N: 7},
		},
	}
	read, err := checkOwnNames(w)
	if err != nil {
		t.Fatalf("a reading the child sends is refused: %v", err)
	}
	if len(read.listed) != 8 || len(read.tally) != 11 || read.mavenTreesNotWhole != 1 || read.firstLevelDirs != 60 || read.firstLevelEntriesMax != 1200 || read.notListed != 1 || read.pathsNotStorable != 1 || read.symlinks != 3 || read.skippedDirs != 4 || read.walkErrors != 5 ||
		read.deepExample != "a/b/pom.xml" || read.modules != ownModulesMeasured || read.mavenTrees != 2 || read.listed["m/pom.xml"].Digest != d {
		t.Errorf("the reading held is not what was sent: %+v", read)
	}
	// An empty clone's reading, for each state of the Maven trees.
	for _, state := range ownModulesStates {
		if _, err := checkOwnNames(&manifestWireOwnNames{Modules: state}); err != nil {
			t.Errorf("the reading of a clone with no manifest (trees %q) is refused: %v", state, err)
		}
	}
	// Every digest the child writes is one the parent takes; no other text is.
	for _, name := range []string{"", "x", strings.Repeat("y", 1<<16)} {
		if !isOwnNameDigest(ownNameDigest(name)) {
			t.Errorf("the digest of a name of %d bytes is not taken as one", len(name))
		}
	}
	for _, not := range []string{"", d[:63], d + "0", strings.ToUpper(d), strings.Repeat("g", ownNameDigestLen), d[:63] + " "} {
		if isOwnNameDigest(not) {
			t.Errorf("%q is taken as a digest", not)
		}
	}
	// The vocabularies are the constants', each once.
	for what, list := range map[string][]string{"states": ownNameStates, "reaches": ownNameReaches, "evidences": ownNameEvidences, "tree states": ownModulesStates} {
		seen := map[string]bool{}
		for _, v := range list {
			if v == "" || seen[v] {
				t.Errorf("the %s hold %q twice, or an empty one", what, v)
			}
			seen[v] = true
		}
	}
	if len(ownNameStates) != 6 || len(ownNameReaches) != 3 || len(ownNameEvidences) != 5 || len(ownModulesStates) != 3 {
		t.Errorf("the vocabularies changed size: %d states, %d reaches, %d evidences, %d tree states", len(ownNameStates), len(ownNameReaches), len(ownNameEvidences), len(ownModulesStates))
	}
}
