// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
)

// The Gradle reader's one way to the file system (reviews 49 to 51). Every
// file and directory the reader opens, stats, lists or walks is reached
// through one os.Root on the clone's root (Go's own in-root resolution: the
// kernel follows links, with its own ELOOP and ENOTDIR and ".." as it
// defines it, and os.Root refuses any name or link that leaves the root,
// without opening or looking at anything outside). A path that goes out
// of the clone and comes back in is refused, so is an absolute link: the
// file is not read (review 51's decision; the hand-written walks of rounds
// 49-50 each brought a new defect). os.Root follows at most 8 links on a
// call (rootMaxSymlinks, Go's src/os/root.go). A directory reached through
// a link is opened from the clone's root in ONE call (and is not kept
// open), and a name looked up in it is one more call: a path follows at
// most 16 links, under every
// kernel's limit (32 on macOS, 40 on Linux), and a longer chain is refused,
// never another file (review 52, F1). A path longer than the platform's
// PATH_MAX is refused (review 52, F4). Only a name that is not there is
// absent: an error other than a refusal by these rules (a descriptor
// limit, a permission) leaves the build unread, never a file taken to be
// missing (review 52; SR-5). Every call is charged to the work bound, one
// that follows a link at the price of the walk os.Root will make
// (gradleWalkPriced; review 53). Nothing else in the reader touches the
// file system (TestTheGradleReaderTouchesFilesOnlyThroughItsResolver).

// gFS is a reading's way to the clone's files: the root, the directories
// kept open as roots, the files named by identity.
type gFS struct {
	root    *os.Root
	rootErr error
	// dirRoots are directories of the clone that lookups landed on, kept
	// open as roots (gradleDirRoot), oldest first in dirRootOrder; held
	// counts, for each directory a kept one is or is under, the kept ones
	// at or below it: the directories the kernel holds for them
	// (gradleRootCacheMax).
	dirRoots     map[string]*os.Root
	dirRootOrder []string
	held         map[string]int
	// charge is the evaluation's work bound: every step the resolver
	// makes is charged to it (gradleSteps; review 52, F3); nil outside an
	// evaluation, and then the steps are charged to outside, which has the
	// same bound for the whole reading (review 53, H1: the walk up from a
	// build file to its build, stage A, a file's status).
	charge  func(n int) bool
	outside int
	// walked is what the walks for nested script plugins have spent of
	// the reading's own budget for them (gradleWalkLimit), and nested
	// their answers by directory (includedNestedScript).
	walked int
	nested map[string]bool
	// ids and idBuckets: the files gradleFileID has named.
	ids       []os.FileInfo
	idBuckets map[gFileBucket][]int
}

// gradleOSRoot is the clone's root, opened once per reading.
func (t *gradleTree) gradleOSRoot() (*os.Root, bool) {
	if t.fs.root == nil && t.fs.rootErr == nil {
		t.gradleCharge(gradleSteps(0, 0))
		t.fs.root, t.fs.rootErr = os.OpenRoot(t.root)
		if t.fs.rootErr == nil {
			gradleNoteEscapes(t.fs.root)
		}
	}
	return t.fs.root, t.fs.rootErr == nil
}

// gradleEscapes holds os.Root's error for a path that leaves it (its
// errPathEscapes, unexported), derived by asking a root for ".." (os.Root
// refuses that before any call: Go's src/os/root_openat.go, doInRoot) and
// kept as the error itself, so a refusal is known by identity, never by its
// text (review 53, M3). Atomic: readings run on several workers at once,
// and each derives the same error.
var gradleEscapes atomic.Pointer[error]

// gradleNoteEscapes derives gradleEscapes from r, when it is not yet.
func gradleNoteEscapes(r *os.Root) {
	if gradleEscapes.Load() != nil {
		return
	}
	_, err := r.Lstat("..")
	var pe *os.PathError
	if errors.As(err, &pe) {
		e := pe.Err
		gradleEscapes.Store(&e)
	}
}

// gradleEscapesErr is the derived escape error, nil before any root.
func gradleEscapesErr() error {
	if p := gradleEscapes.Load(); p != nil {
		return *p
	}
	return nil
}

// gradleRel is path relative to the clone's root, as os.Root takes it
// ("." for the root); false when path is not under the root as written.
func (t *gradleTree) gradleRel(path string) (string, bool) {
	rel, err := filepath.Rel(t.root, filepath.Clean(path))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", false
	}
	return rel, true
}

// gradleOSPathMax is the platform's PATH_MAX (with its terminating NUL):
// 1024 on macOS (sys/syslimits.h), 4096 on Linux (include/uapi/linux/
// limits.h). A longer path is ENAMETOOLONG to the kernel; os.Root opens
// name by name and would not say so (review 52, F4).
func gradleOSPathMax() int {
	if runtime.GOOS == "linux" {
		return 4096
	}
	return 1024
}

// errGradlePathTooLong: the path is longer than PATH_MAX.
var errGradlePathTooLong = errors.New("the path is longer than the platform's PATH_MAX")

// gradleCharge charges n (gradleSteps) to the evaluation's work bound, or
// outside an evaluation to the reading's (the same bound): false past it,
// and then the resolver makes no call (the build is refused whole,
// errGradleBuildTooCostly).
func (t *gradleTree) gradleCharge(n int) bool {
	if t.fs.charge != nil {
		return t.fs.charge(n)
	}
	t.fs.outside += n
	return !t.gradleOutsideOver()
}

// gradleOutsideOver: the resolver's calls made outside an evaluation have
// spent the work bound; every build file read after it is refused.
func (t *gradleTree) gradleOutsideOver() bool {
	return t.fs.outside > gradleEvalWorkLimit
}

// gradlePricedCallSteps: a call os.Root makes through a link is priced by
// walking it first as os.Root will (gradleWalkPriced): each step is the
// walk's Lstat and OpenRoot and then os.Root's own openat of it.
const gradlePricedCallSteps = 3

// gradleWalk* are what gradleWalkPriced found: os.Root may be asked (the
// path resolves, or os.Root stops on an error of its own, which it will
// give), the bound is spent, or os.Root refuses the path by its rules (it
// leaves base, an absolute or empty link target, more than 8 links, more
// than 255 steps after more than 8 restarts).
type gradleWalkVerdict int

const (
	gradleWalkAsk gradleWalkVerdict = iota
	gradleWalkOver
	gradleWalkRefused
)

// errGradleLinkRefused: a path os.Root refuses by its rules, found when
// the walk was priced (gradleWalkPriced), and not asked.
var errGradleLinkRefused = errors.New("refused by os.Root's rules: it leaves the clone, a link's target is absolute or empty, or more than 8 links")

// gradleWalkPriced charges, before os.Root resolves name from base (base
// depth directories below the clone's root), every step os.Root will take
// in it: it follows doInRoot (Go's src/os/root_openat.go) name by name, a
// link's target spliced in where the link was (at most rootMaxSymlinks, 8),
// a ".." a restart from base, a link that changes a name already walked a
// restart too, and stops where os.Root stops (a name that leaves base, an
// error, more than 255 steps after more than 8 restarts). A link's target,
// its links in turn and the restarts are what the requested path's own
// names do not show (review 53, L1). It prices; it decides nothing about
// which file a path names (review 54, F1: the read itself may follow up to
// 16 links in two calls, the walk 8 in one). With the verdict, the depth
// below the clone's root the path resolves to, for the price of what is
// done there next (review 55: a number for cost, never a path); 0 when
// it does not resolve.
func (t *gradleTree) gradleWalkPriced(base *os.Root, depth int, name string) (gradleWalkVerdict, int) {
	return t.gradleWalkPricedBy(base, depth, name, t.gradleCharge)
}

// gradleWalkPricedBy is gradleWalkPriced charging charge: the walk for
// nested script plugins prices a link it follows to its own budget
// (gradleWalkListed, gradleWalkSpend), never to the evaluation's work bound
// (the whole-branch review of 0.29.315 to 0.29.328, round 11, B11-1).
func (t *gradleTree) gradleWalkPricedBy(base *os.Root, depth int, name string, charge func(int) bool) (gradleWalkVerdict, int) {
	parts := gradleSplitInRoot(name, nil, nil)
	if parts == nil {
		return gradleWalkRefused, 0 // os.Root refuses it before any call
	}
	cur := base
	defer func() {
		if cur != base {
			_ = cur.Close()
		}
	}()
	descend := func(next *os.Root) {
		if cur != base {
			_ = cur.Close()
		}
		cur = next
	}
	i, steps, restarts, links := 0, 0, 0, 0
	for i < len(parts) {
		steps++
		if steps > 255 && restarts > 8 {
			return gradleWalkRefused, 0 // os.Root gives up here (ENAMETOOLONG)
		}
		if parts[i] == ".." {
			restarts++
			end := i + 1
			for end < len(parts) && parts[end] == ".." {
				end++
			}
			if end-i > i {
				return gradleWalkRefused, 0 // it leaves base
			}
			parts = append(parts[:i-(end-i):i-(end-i)], parts[end:]...)
			if len(parts) == 0 {
				parts = []string{"."}
			}
			i = 0
			descend(base)
			continue
		}
		if !charge(gradlePricedCallSteps * gradleSteps(depth+i, depth+i+1)) {
			return gradleWalkOver, 0
		}
		fi, err := cur.Lstat(parts[i])
		if err != nil {
			return gradleWalkAsk, 0 // os.Root stops at the same name
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			links++
			if links > 8 {
				return gradleWalkRefused, 0 // ELOOP
			}
			target, err := cur.Readlink(parts[i])
			if err != nil {
				return gradleWalkAsk, 0
			}
			next := gradleSplitInRoot(target, parts[:i], parts[i+1:])
			if next == nil {
				return gradleWalkRefused, 0 // an absolute or empty target
			}
			if len(next) < i || !slicesEqual(parts[:i], next[:i]) {
				i = 0
				descend(base)
			}
			parts = next
			continue
		}
		if i == len(parts)-1 {
			return gradleWalkAsk, depth + len(parts)
		}
		if !fi.IsDir() {
			return gradleWalkAsk, 0 // ENOTDIR from os.Root
		}
		next, err := cur.OpenRoot(parts[i])
		if err != nil {
			return gradleWalkAsk, 0
		}
		descend(next)
		i++
	}
	return gradleWalkAsk, depth + len(parts)
}

// gradleWalkErr is gradleAt's answer for a priced walk that is not to be
// made: nil when os.Root is to be asked.
func gradleWalkErr(v gradleWalkVerdict) error {
	switch v {
	case gradleWalkOver:
		return errGradleBuildTooCostly
	case gradleWalkRefused:
		return errGradleLinkRefused
	}
	return nil
}

// gradleSplitInRoot is os.Root's split of s (splitPathInRoot, Go's
// src/os/root.go): its names between prefix and suffix, "." dropped but at
// the end; nil for an empty or absolute s, which os.Root refuses.
func gradleSplitInRoot(s string, prefix, suffix []string) []string {
	if s == "" || os.IsPathSeparator(s[0]) {
		return nil
	}
	parts := append([]string(nil), prefix...)
	i, j := 0, 1
	for {
		if j < len(s) && !os.IsPathSeparator(s[j]) {
			j++
			continue
		}
		parts = append(parts, s[i:j])
		for j < len(s) && os.IsPathSeparator(s[j]) {
			j++
		}
		if j == len(s) {
			break
		}
		if parts[len(parts)-1] == "." {
			parts = parts[:len(parts)-1]
		}
		i = j
	}
	if len(suffix) > 0 && len(parts) > 0 && parts[len(parts)-1] == "." {
		parts = parts[:len(parts)-1]
	}
	return append(parts, suffix...)
}

// slicesEqual: a and b hold the same names.
func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if a[k] != b[k] {
			return false
		}
	}
	return true
}

// gradleStepTokens and gradleStepDepthTokens price one step of os.Root's
// walk (an openat of one name, and a close) in the work bound's unit, a
// token walked (gradleEvalWorkMax: 26 tokens a microsecond). Measured
// 2026-12-02 on an Apple M5 Max (Mac17,6, macOS, darwin/arm64, go1.27.4):
// os.Root's Stat of a file and OpenRoot of a directory at the end of a
// chain 1, 30, 120 and 200 directories deep, 2,000 calls each, two runs
// (30 deep: 304-334 us a call; 120: 2,159-2,563; 200: 4,989-5,859). A
// price of a + b*k per step into a directory k deep, solved through the
// 30- and 200-deep means, is 7.5 + 0.2k microseconds (it predicts 120 deep
// within 4% and 1 deep within 15%) (the kernel's cost of a step grows with the depth, so a
// whole path costs its depth squared), that is 196 + 5k tokens.
const (
	gradleStepTokens      = 196
	gradleStepDepthTokens = 5
)

// gradleSteps is the charge of the steps from a directory from deep down
// to one to deep (the steps into depths from+1 .. to).
func gradleSteps(from, to int) int {
	if to <= from {
		return gradleStepTokens
	}
	return gradleStepTokens*(to-from) + gradleStepDepthTokens*(to*(to+1)-from*(from+1))/2
}

// gradleDepth is the number of names in rel ("." is 0).
func gradleDepth(rel string) int {
	if rel == "." || rel == "" {
		return 0
	}
	return strings.Count(rel, string(filepath.Separator)) + 1
}

// gradleNoRelease is the release of a kept root: nothing to do.
func gradleNoRelease() {}

// Close closes the clone's root and every directory kept open (review 52:
// the walk's owner closes the reading when it is done).
func (t *gradleTree) Close() {
	for rel, r := range t.fs.dirRoots {
		_ = r.Close()
		delete(t.fs.dirRoots, rel)
	}
	t.fs.dirRootOrder, t.fs.held = nil, nil
	if t.fs.root != nil {
		_ = t.fs.root.Close()
		t.fs.root = nil
	}
	t.fs.rootErr = errGradleTreeClosed
}

// errGradleTreeClosed: the reading was closed.
var errGradleTreeClosed = errors.New("the Gradle reading was closed")

// gradleRootCacheMax bounds the directories the kept roots hold: a kept
// directory is an open file, and the kernel holds every directory above it
// while it is open (a vnode on macOS, a dentry on Linux, each holding its
// parent). On macOS those come from one table for the whole machine
// (kern.maxvnodes, 263,168 on the machine measured): 2,034 directories
// held open 120 deep, or 4,069 held 60 deep, ran it out, and every process
// on the machine got ENFILE ("too many open files in system"; review 52's
// round, 2026-12-02: 3,000 projects 120 deep, each kept, did it). So the
// bound counts the directories held, each once, not the roots: a quarter
// of the descriptors the process may hold (Go raises the soft limit to the
// hard one at start), at most 4096, at least 64.
var gradleRootCacheMax = func() int {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		return 64
	}
	n := rl.Cur / 4
	switch {
	case n > 4096:
		return 4096
	case n < 64:
		return 64
	}
	return int(n)
}()

// gradleDirRoot is an os.Root on the clone's directory rel, whether the
// way to it goes through a symbolic link, and the release the caller calls
// when it is done with the root. A directory lookups land on is kept open
// (gradleRootCacheMax, the oldest closed): a lookup of a name in a deep
// directory is one step from its directory's root, not a walk of the whole
// path again (review 51). Only the directories lookups land on are kept,
// not every directory on the way (review 52, F3). It is opened from the
// nearest kept directory above it, name by name; when a name on the way is
// a link, it is opened from the clone's root in ONE call (review 52, F1:
// each OpenRoot counts its links afresh, so a path through several chains
// was followed past the kernel's limit) and is not kept (the directories
// it holds are where the link leads, which the reader does not know).
// Every step is charged to the work bound (gradleSteps). nil when a step
// is refused or the bound is spent: the caller then asks the clone's root.
func (t *gradleTree) gradleDirRoot(rel string) (*os.Root, bool, func()) {
	r, _, linked, release := t.gradleDirRootAt(rel)
	return r, linked, release
}

// gradleDirRootAt is gradleDirRoot with the depth below the clone's root
// the directory is at: its names', or, reached through a link, where the
// link leads (gradleWalkPriced), to price what is done in it (review 55).
func (t *gradleTree) gradleDirRootAt(rel string) (*os.Root, int, bool, func()) {
	root, ok := t.gradleOSRoot()
	if !ok {
		return nil, 0, false, gradleNoRelease
	}
	if rel == "." || rel == "" {
		return root, 0, false, gradleNoRelease
	}
	if r, ok := t.fs.dirRoots[rel]; ok {
		return r, gradleDepth(rel), false, gradleNoRelease
	}
	var names []string
	anc := rel
	base := root
	for anc != "." && anc != "" {
		if r, ok := t.fs.dirRoots[anc]; ok {
			base = r
			break
		}
		names = append(names, filepath.Base(anc))
		anc = filepath.Dir(anc)
	}
	depth := gradleDepth(anc)
	var opened []*os.Root
	closeOpened := func() {
		for _, o := range opened {
			_ = o.Close()
		}
	}
	cur := anc
	for k := len(names) - 1; k >= 0; k-- {
		depth++
		// An Lstat and an OpenRoot, each one step at this depth.
		if !t.gradleCharge(2 * gradleSteps(depth-1, depth)) {
			closeOpened()
			return nil, 0, false, gradleNoRelease
		}
		fi, err := base.Lstat(names[k])
		if err != nil || fi.Mode()&os.ModeSymlink != 0 {
			closeOpened()
			return t.gradleDirRootWhole(root, rel)
		}
		next, err := base.OpenRoot(names[k])
		if err != nil {
			closeOpened()
			return nil, 0, false, gradleNoRelease
		}
		if cur == "." || cur == "" {
			cur = names[k]
		} else {
			cur = filepath.Join(cur, names[k])
		}
		// A directory on the way is kept too (review 53, H1: the walk up
		// from a build file asks every directory above it, and each was
		// opened again from the clone's root): it is above the one the
		// lookup lands on, so it holds no directory more (gradleRootCacheMax).
		if k > 0 && !t.keepDirRoot(cur, next) {
			opened = append(opened, next)
		}
		base = next
	}
	closeOpened()
	if t.keepDirRoot(rel, base) {
		return base, gradleDepth(rel), false, gradleNoRelease
	}
	return base, gradleDepth(rel), false, func() { _ = base.Close() }
}

// gradleDirRootWhole opens rel from the clone's root in one call (at most
// rootMaxSymlinks links), priced first (gradleWalkPriced), not kept: the
// caller's release closes it.
func (t *gradleTree) gradleDirRootWhole(root *os.Root, rel string) (*os.Root, int, bool, func()) {
	v, depth := t.gradleWalkPriced(root, 0, rel)
	if v != gradleWalkAsk {
		return nil, 0, true, gradleNoRelease
	}
	r, err := root.OpenRoot(rel)
	if err != nil {
		return nil, 0, true, gradleNoRelease
	}
	return r, depth, true, func() { _ = r.Close() }
}

// keepDirRoot keeps an open directory root, closing the oldest while the
// directories the kept ones hold (each counted once) are over the bound;
// false (not kept) when rel alone holds more than the bound.
func (t *gradleTree) keepDirRoot(rel string, r *os.Root) bool {
	if gradleDepth(rel) > gradleRootCacheMax {
		return false
	}
	if t.fs.dirRoots == nil {
		t.fs.dirRoots, t.fs.held = map[string]*os.Root{}, map[string]int{}
	}
	t.fs.dirRoots[rel] = r
	t.fs.dirRootOrder = append(t.fs.dirRootOrder, rel)
	for a := rel; a != "." && a != ""; a = filepath.Dir(a) {
		t.fs.held[a]++
	}
	for len(t.fs.held) > gradleRootCacheMax && len(t.fs.dirRootOrder) > 1 {
		old := t.fs.dirRootOrder[0]
		t.fs.dirRootOrder = t.fs.dirRootOrder[1:]
		if or, ok := t.fs.dirRoots[old]; ok {
			_ = or.Close()
			delete(t.fs.dirRoots, old)
			for a := old; a != "." && a != ""; a = filepath.Dir(a) {
				if t.fs.held[a]--; t.fs.held[a] <= 0 {
					delete(t.fs.held, a)
				}
			}
		}
	}
	return true
}

// gradleAt runs op on path's last name in its directory's root, or, when
// that root refuses it for a reason other than a missing name (a link
// that leaves the directory, a directory that cannot be opened as a root),
// on the whole path in the clone's root: the answer is the clone root's,
// found from the nearest directory where that cannot differ. A name that
// is not there in its directory (Lstat agrees) is not there.
func (t *gradleTree) gradleAt(path string, op func(r *os.Root, name string) error) error {
	rel, ok := t.gradleRel(path)
	if !ok {
		return fs.ErrNotExist
	}
	if len(filepath.Join(t.root, rel))+1 > gradleOSPathMax() {
		return errGradlePathTooLong
	}
	root, ok := t.gradleOSRoot()
	if !ok {
		return t.fs.rootErr
	}
	if rel == "." {
		if !t.gradleCharge(gradleSteps(0, 0)) {
			return errGradleBuildTooCostly
		}
		return op(root, ".")
	}
	dr, at, _, release := t.gradleDirRootAt(filepath.Dir(rel))
	defer release()
	if dr != nil {
		depth := at + 1 // the name's step is taken where the directory is
		name := filepath.Base(rel)
		if !t.gradleCharge(gradleSteps(depth-1, depth)) {
			return errGradleBuildTooCostly
		}
		fi, lerr := dr.Lstat(name)
		if lerr != nil {
			return lerr // not there in its directory (or it cannot be asked)
		}
		ask := true
		if fi.Mode()&os.ModeSymlink != 0 {
			// os.Root follows the link inside dr: priced first. A link
			// that leaves dr is asked of the clone's root below.
			switch v, _ := t.gradleWalkPriced(dr, depth-1, name); v {
			case gradleWalkOver:
				return errGradleBuildTooCostly
			case gradleWalkRefused:
				ask = false
			}
		} else if !t.gradleCharge(gradleSteps(depth-1, depth)) {
			return errGradleBuildTooCostly
		}
		if ask {
			err := op(dr, name)
			if err == nil || errors.Is(err, errGradleNotADir) {
				return err
			}
		}
	}
	// From the clone's root, the whole path: priced first.
	if v, _ := t.gradleWalkPriced(root, 0, rel); v != gradleWalkAsk {
		return gradleWalkErr(v)
	}
	return op(root, rel)
}

// errGradleNotADir: a directory was asked for and the name is a file (a
// file named gradle, a src/main/groovy that is a file): not there as a
// directory, an answer, never a refusal (review 53, M1).
var errGradleNotADir = errors.New("not a directory")

// gradleRefused: err is neither a name that is not there, nor the work
// bound (which refuses the build whole by itself), nor a refusal by the
// reader's own rules (gradleRuleRefusal): a descriptor limit, a
// permission, an I/O error. Such a read leaves the build unread, never a
// file taken to be missing (review 52; SR-5).
func gradleRefused(err error) bool {
	return err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errGradleBuildTooCostly) && !errors.Is(err, errGradleNotADir) && !gradleRuleRefusal(err)
}

// gradleRuleRefusal: err is the resolver refusing a path by its rules,
// the same every time for the same tree: a path that leaves the clone
// (os.Root's own error for it, gradleEscapes, by identity; pinned by
// TestTheRuleRefusalsAreKnown), more links than are followed (ELOOP), a
// name under a file (ENOTDIR), a path longer than PATH_MAX. Such a file is
// not read, and the callers that must say Gradle may read it ask
// gradleExists, which takes it to be there (the script it is unread, its
// names unknown: reviews 49-51).
func gradleRuleRefusal(err error) bool {
	return errors.Is(err, errGradlePathTooLong) || errors.Is(err, errGradleLinkRefused) || errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) ||
		errors.Is(err, syscall.ENAMETOOLONG) || (gradleEscapesErr() != nil && errors.Is(err, gradleEscapesErr()))
}

// gradleStat is os.Root's Stat of path: links followed by the kernel
// inside the clone. false for a path that is not there, and for anything
// else the kernel or os.Root refuses; a refusal that is not the
// resolver's own rule (gradleRefused: a descriptor limit, a permission) is
// noted unread, so the build is not read (SR-5, review 52).
func (t *gradleTree) gradleStat(path string) (os.FileInfo, bool) {
	fi, err := t.gradleStatErr(path)
	return fi, err == nil
}

// gradleStatErr is gradleStat, with the stat's error.
func (t *gradleTree) gradleStatErr(path string) (os.FileInfo, error) {
	var fi os.FileInfo
	err := t.gradleAt(path, func(r *os.Root, name string) error {
		var err error
		fi, err = gradleStatHook(r, name)
		return err
	})
	if gradleRefused(err) {
		t.noteUnread(path, "could not be reached: "+err.Error())
	}
	return fi, err
}

// gradleStatHook is os.Root.Stat; a test puts an error in its place.
var gradleStatHook = func(r *os.Root, name string) (os.FileInfo, error) { return r.Stat(name) }

// gradleFile: a regular file inside the clone (a link inside it followed,
// as Gradle follows it: review 46, H14). The path is the caller's: every
// later use of it goes through the root again.
func (t *gradleTree) gradleFile(path string) (string, bool) {
	if fi, ok := t.gradleStat(path); ok && fi.Mode().IsRegular() {
		return path, true
	}
	return "", false
}

// gradleDirInClone: a directory (or a link to one) inside the clone.
func (t *gradleTree) gradleDirInClone(dir string) bool {
	fi, ok := t.gradleStat(dir)
	return ok && fi.IsDir()
}

// gradleExists: path is there, or something on the way refuses it other
// than a missing name (it leads out of the clone, loops): Gradle may read
// what the reader may not.
func (t *gradleTree) gradleExists(path string) bool {
	if _, ok := t.gradleRel(path); !ok {
		return true
	}
	err := t.gradleAt(path, func(r *os.Root, name string) error {
		_, err := r.Stat(name)
		return err
	})
	return err == nil || !errors.Is(err, fs.ErrNotExist)
}

// gradleViaLink: the path to the file goes through a symbolic link (its
// last name, or a directory on the way). Only then is a file's identity
// asked: Gradle takes two paths for two files, a hard link included
// (review 52, F2).
func (t *gradleTree) gradleViaLink(path string) bool {
	rel, ok := t.gradleRel(path)
	if !ok {
		return false
	}
	if dir := filepath.Dir(rel); dir != "." {
		dr, linked, release := t.gradleDirRoot(dir)
		release()
		if dr == nil || linked {
			return true
		}
	}
	return t.gradleIsLink(path)
}

// gradleIsLink: path's last name is itself a link (Lstat through the root).
func (t *gradleTree) gradleIsLink(path string) bool {
	var fi os.FileInfo
	err := t.gradleAt(path, func(r *os.Root, name string) error {
		var err error
		fi, err = r.Lstat(name)
		return err
	})
	return err == nil && fi.Mode()&os.ModeSymlink != 0
}

// gradleFileID is the identity of the file at path (the same file under
// two spellings, through links, has one): "" when it cannot be stat'ed.
func (t *gradleTree) gradleFileID(path string) string {
	fi, ok := t.gradleStat(path)
	if !ok {
		return ""
	}
	key := gFileBucket{fi.Size(), fi.ModTime().UnixNano(), fi.Mode()}
	for _, k := range t.fs.idBuckets[key] {
		if os.SameFile(fi, t.fs.ids[k]) {
			return "f" + strconv.Itoa(k)
		}
	}
	if t.fs.idBuckets == nil {
		t.fs.idBuckets = map[gFileBucket][]int{}
	}
	t.fs.ids = append(t.fs.ids, fi)
	t.fs.idBuckets[key] = append(t.fs.idBuckets[key], len(t.fs.ids)-1)
	return "f" + strconv.Itoa(len(t.fs.ids)-1)
}

// gFileBucket narrows the files os.SameFile is asked about.
type gFileBucket struct {
	size  int64
	mtime int64
	mode  fs.FileMode
}

// gradleList lists a directory of the clone through the root: its entries
// and its identity (gradleFileID).
func (t *gradleTree) gradleList(dir string) (entries []os.DirEntry, id string, ok bool) {
	err := t.gradleAt(dir, func(r *os.Root, name string) error {
		f, err := r.Open(name)
		if err != nil {
			return err
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			return err
		}
		if !fi.IsDir() {
			return errGradleNotADir
		}
		entries, err = f.ReadDir(-1)
		return err
	})
	if err != nil {
		if gradleRefused(err) {
			t.noteUnread(dir, "could not be listed: "+err.Error())
		}
		return nil, "", false
	}
	if !t.gradleCharge(len(entries) * gradleStepTokens) {
		return nil, "", false
	}
	return entries, t.gradleFileID(dir), true
}

// gradleWalk walks a directory of the clone (links below it are not
// followed: fs.WalkDir does not); fn is given paths under the clone's own
// spelling. The directory is opened once, priced (gradleDirRoot: a link to
// it is resolved once, not again for every directory listed below it,
// review 54, F5), and every name below it is reached from it, each charged
// its steps from there.
func (t *gradleTree) gradleWalk(dir string, fn func(path string, isDir bool, err error) error) {
	rel, ok := t.gradleRel(dir)
	if !ok || !t.gradleDirInClone(dir) {
		return
	}
	// Each name below is charged from where the directory is, a link to it
	// followed (review 55: a buildSrc that is one link to a deep directory
	// was charged as one directory deep).
	dr, depth, _, release := t.gradleDirRootAt(rel)
	defer release()
	if dr == nil {
		return
	}
	_ = fs.WalkDir(dr.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		below := 0
		if p != "." {
			below = gradleDepth(filepath.FromSlash(p))
		}
		if !t.gradleCharge(gradleSteps(depth, depth+below)) {
			return fs.SkipAll
		}
		return fn(filepath.Join(t.root, rel, filepath.FromSlash(p)), d != nil && d.IsDir(), err)
	})
}

// gradleWalkMax is what the walks for nested script plugins
// (gradleWalkListed) may spend in one reading of a clone, in the work
// bound's unit, apart from the evaluations' bound (gradleEvalWorkMax):
// past it a walk stops and its answer is "may hold one", an honest hold,
// and no build is refused for it (the whole-branch review of 0.29.315 to
// 0.29.327, round 9, C9-1: charged to the evaluation, a 900-deep chain
// under an included build refused the whole root build after 17 s, where
// 0.29.326 read it in 4 ms). A quarter of the evaluation's bound: at most
// about 4 s on the machine gradleEvalWorkMax was measured on, so a
// reading costs at most a quarter more than it could before the walk
// existed. Real readings spend far less: over the 74 clones of WB/r5-T
// and the 64 trees of the lab (2026-12-12, WB/fix20/walks.txt), 38 walks,
// the most one reading spent 50,489 (a whole repository's walk, from
// examples that include it); those trees hold build files only, so a
// clone with its sources costs more, about 1.3e7 for 5,000 directories
// and 35,000 files.
const gradleWalkMax = gradleEvalWorkMax / 4

// gradleWalkLimit is the walk budget in force (a test lowers it).
var gradleWalkLimit = gradleWalkMax

// gradleWalkChunk is how many entries of a directory one read of its
// listing takes (gradleWalkListed): what one read holds in memory, not a
// bound on what is read (every entry is charged, and a directory is read
// to its end a chunk at a time).
const gradleWalkChunk = 256

// gradleWalkSpend charges n to the reading's walk budget: false once it is
// spent.
func (t *gradleTree) gradleWalkSpend(n int) bool {
	t.fs.walked += n
	return t.fs.walked <= gradleWalkLimit
}

// gradleWalkListed walks the directory dir of the clone for the nested
// script plugins of an included build (includedNestedScript), charged to
// the reading's walk budget (gradleWalkSpend), never to the evaluation's
// work bound. Each directory below dir is opened from dir, priced its
// steps from dir's depth to its own (gradleSteps: os.Root resolves its
// path name by name), and listed a chunk at a time, priced
// gradleStepTokens an entry as gradleList prices a listing; a file costs
// its entry and no call of its own (C9-1: every file was priced the full
// steps from dir, about nine times what it costs). Measured 2026-12-12
// (WB/fix20/bench): 6-11 us an entry listed, 7.5 us the price; a
// directory 900 deep 27-31 ms to open, the price about 29 ms.
//
// fn is handed each entry with the names of its directory below dir
// (names, reused: fn copies what it keeps), its name and its kind, and
// says whether to enter a directory (enter) and whether to stop (stop);
// linked says the entry is a followed link. A link is handed first as
// gradleEntryLink; when fn enters it, the walk follows it once, as Gradle
// does (the whole-branch review of 0.29.315 to 0.29.328, round 10,
// B10-1): its target is stat'ed through the clone's root (os.Root: a
// target outside the clone is refused), that call priced first by every
// step os.Root takes in it (gradleWalkPricedBy: the link's target and the
// links in it, name by name, to the walk's budget). A link to a file is
// handed again as what the target is (gradleEntryFile, gradleEntryOther).
// A link to a directory is not listed: the walk ends there, not done, an
// honest "may hold one" (round 11, B11-1: listed under the link's path,
// every open below it had os.Root resolve the link's target again, name
// by name, about 500 times what the link's own path was priced, and N
// links to a directory 400 deep took 212 s, past the child's limit, where
// 0.29.328 held at the link in 0.04 s). A target that cannot be stat'ed
// (outside the clone, dangling, a loop) or whose price is past the budget
// ends the walk, not done. The directories still to list are kept as a
// name and their parent's place, so memory grows with the entries
// charged, never with their paths' lengths. done is false when the walk
// did not list every directory fn entered: fn stopped it, the budget ran
// out, a directory could not be opened or listed, or a link could not be
// followed or led to a directory.
func (t *gradleTree) gradleWalkListed(dir string, fn func(names []string, name string, kind gradleEntryKind, linked bool) (enter, stop bool)) (done bool) {
	rel, ok := t.gradleRel(dir)
	if !ok || !t.gradleDirInClone(dir) {
		return false
	}
	dr, depth, _, release := t.gradleDirRootAt(rel)
	defer release()
	if dr == nil {
		return false
	}
	type pending struct {
		parent int
		name   string
	}
	var clone *os.Root // the clone's root, once a link is followed
	nodes := []pending{{parent: -1}}
	stack := []int{0}
	var names []string
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		names = names[:0]
		for k := n; k > 0; k = nodes[k].parent {
			names = append(names, nodes[k].name)
		}
		slices.Reverse(names)
		if !t.gradleWalkSpend(gradleSteps(depth, depth+len(names))) {
			return false
		}
		p := "."
		if len(names) > 0 {
			p = filepath.Join(names...)
		}
		f, err := dr.Open(p)
		if err != nil {
			return false
		}
		for {
			ents, err := f.ReadDir(gradleWalkChunk)
			if !t.gradleWalkSpend(len(ents) * gradleStepTokens) {
				_ = f.Close()
				return false
			}
			for _, d := range ents {
				kind := gradleEntryOther
				switch typ := d.Type(); {
				case typ&fs.ModeSymlink != 0:
					kind = gradleEntryLink
				case typ.IsDir():
					kind = gradleEntryDir
				case typ.IsRegular():
					kind = gradleEntryFile
				}
				enter, stop := fn(names, d.Name(), kind, false)
				if enter && !stop && kind == gradleEntryLink {
					// Followed once (B10-1), priced first (B11-1).
					if clone == nil {
						clone, _ = t.gradleOSRoot()
					}
					var fi os.FileInfo
					var serr error
					at := filepath.Join(append(append([]string{rel}, names...), d.Name())...)
					v := gradleWalkRefused
					if clone != nil {
						v, _ = t.gradleWalkPricedBy(clone, 0, at, t.gradleWalkSpend)
					}
					if v == gradleWalkAsk {
						fi, serr = clone.Stat(at)
					}
					if v != gradleWalkAsk || serr != nil || fi.IsDir() {
						_ = f.Close()
						return false
					}
					kind = gradleEntryOther
					if fi.Mode().IsRegular() {
						kind = gradleEntryFile
					}
					enter, stop = fn(names, d.Name(), kind, true)
				}
				if stop {
					_ = f.Close()
					return false
				}
				if enter && kind == gradleEntryDir {
					nodes = append(nodes, pending{parent: n, name: d.Name()})
					stack = append(stack, len(nodes)-1)
				}
			}
			if err == io.EOF || (err == nil && len(ents) == 0) {
				break
			}
			if err != nil {
				_ = f.Close()
				return false
			}
		}
		_ = f.Close()
	}
	return true
}

// gradleEntryKind is what gradleWalkListed says an entry of a listing is:
// a directory, a regular file, a link (before it is followed), or
// anything else.
type gradleEntryKind int

const (
	gradleEntryOther gradleEntryKind = iota
	gradleEntryDir
	gradleEntryFile
	gradleEntryLink
)

// gradleTooLargeWhy says which limit refused a file: the build-file cap, or
// the memory the process has left (the read bound; review of 0.29.317,
// round 3, R3-4: both were said as the cap).
func gradleTooLargeWhy(e *ManifestTooLargeError) string {
	if e.Max > 0 && e.Max < MaxBuildFileBytes {
		return fmt.Sprintf("larger than the memory left to read it allows (collection.manifest_read_memory_mb): %d bytes, at most %d now", e.Size, e.Max)
	}
	return "larger than a build file is (MaxBuildFileBytes)"
}

// gradleOpenRead reads the file at path through the root: raw bytes, at
// most max of them (a larger one is refused before it is read, and noted
// unread).
func (t *gradleTree) gradleOpenRead(path string, max int64) ([]byte, error) {
	var data []byte
	err := t.gradleAt(path, func(r *os.Root, name string) error {
		f, err := r.Open(name)
		if err != nil {
			return err
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() {
			return fs.ErrInvalid
		}
		limit := max
		if bound := readBound.Load(); bound != nil {
			// The process's read bound holds the evaluator's reads too: a
			// build file or script the cost-aware bound refuses is noted
			// unread, where it was read whole up to MaxBuildFileBytes and
			// stopped the child (review of 0.29.317, round 2, R2-2: the
			// custom-named build files the settings name, read by the
			// build's evaluation before the walk reached them).
			if b := (*bound)(path, fi.Size()); b < limit || limit <= 0 {
				limit = b
				if limit < 1 {
					limit = 1 // no room: only an empty file fits (as ReadManifest)
				}
			}
		}
		data, err = readOpenedWithin(f, path, limit)
		return err
	})
	return data, err
}

// content reads a file of the tree through the root, decoded as every
// manifest is (UTF-16, a UTF-8 byte-order mark): false when it is not a
// regular file inside the clone or cannot be read (then noted unread).
func (t *gradleTree) content(path string) (string, bool) {
	s, err := t.contentOr(path)
	return s, err == nil
}

// errGradleNotThere: contentOr's "no regular file inside the clone there".
var errGradleNotThere = errors.New("not a regular file inside the clone")

// contentOr is content, saying why a file was not read: errGradleNotThere
// when it is not a regular file inside the clone; errGradleBuildTooCostly when
// the work bound refuses it; otherwise the error of the stat (a refusal that
// is not the resolver's own rule, gradleRefused: a descriptor limit, a
// permission) or of the read (a *ManifestTooLargeError over
// MaxBuildFileBytes), and the file is noted unread. A refused stat is not
// "not there" (SR-5; whole-chunk review round 2, G2-5).
func (t *gradleTree) contentOr(path string) (string, error) {
	path = filepath.Clean(path)
	fi, err := t.gradleStatErr(path)
	switch {
	case errors.Is(err, errGradleBuildTooCostly), gradleRefused(err):
		return "", err // gradleStatErr noted a refusal unread
	case err != nil || !fi.Mode().IsRegular():
		return "", errGradleNotThere
	}
	data, err := t.gradleOpenRead(path, MaxBuildFileBytes)
	if err != nil {
		var tooLarge *ManifestTooLargeError
		if errors.Is(err, errGradleBuildTooCostly) {
			return "", err // the work bound refuses the build whole
		}
		if errors.As(err, &tooLarge) {
			t.noteUnread(path, gradleTooLargeWhy(tooLarge))
		} else {
			// There (gradleFile said so) and not read: not the same as
			// not being there (SR-5).
			t.noteUnread(path, "could not be read: "+err.Error())
		}
		return "", err
	}
	t.opens++
	return string(decodeManifestBytes(data)), nil
}

// read reads one file of the build for the evaluation: "" and false when it
// is not there, or cannot be read (then the build is noted unread).
func (e *gEval) read(path string) (string, bool) {
	if _, ok := e.t.gradleFile(path); !ok {
		return "", false
	}
	content, ok := e.t.content(path)
	if !ok && e.unread == "" {
		e.unread = path
	}
	return content, ok
}

// readRaw reads a file's bytes as they are, through the root: Gradle hands
// gradle.properties to Properties.load, which decodes each byte as
// ISO-8859-1 (review 46, H15), and reads a lock file as UTF-8 itself
// (review 47, L-1). Within the size bound of a build file; a larger one
// leaves the build unread.
func (e *gEval) readRaw(path string) ([]byte, bool) {
	if _, ok := e.t.gradleFile(path); !ok {
		return nil, false
	}
	data, err := e.t.gradleOpenRead(path, MaxBuildFileBytes)
	if err != nil {
		var tooLarge *ManifestTooLargeError
		if errors.Is(err, errGradleBuildTooCostly) {
			return nil, false // the work bound refuses the build whole
		}
		if errors.As(err, &tooLarge) {
			e.t.noteUnread(path, gradleTooLargeWhy(tooLarge))
		} else {
			e.t.noteUnread(path, "could not be read: "+err.Error())
		}
		if e.unread == "" {
			e.unread = path
		}
		return nil, false
	}
	e.t.opens++
	return data, true
}
