// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// The permanent guard against a scan that grows faster than its input
// (the whole-branch review of 0.29.315 to 0.29.326, round 8). Rounds 6, 7
// and 8 each found a new quadratic scan, uncharged or charged after it ran,
// added by the previous round's fix: X-1 (.parentFile ran filepath.Dir over
// the whole path per accessor), Q7-1 (the settings root of a callee read
// again for every argument) and C8-1 (an unclosed annotation scanned to the
// end of the file from every line). Each was found by a reviewer's hostile
// generator; this test runs every shape those generators built in rounds 5
// to 8 (WB/r5-U/gen.py, WB/r6-X/gen.py, WB/r7-Q/genq.py and genp.py,
// WB/r8-C/genc.py, WB/r8-B/hostile), ported to Go, at two sizes four times
// apart, so the next such scan fails the suite instead of a review round.
//
// Each family is measured at about scalingN bytes and at four times that
// (its repetition count is calibrated from two small builds, so a family
// whose unit is long gets fewer units). Three measures:
//
//   - whether the build reads: four times the input must not turn a read
//     into a refusal at the work bound (C8-1's first symptom: from 20,000
//     lines the file was refused where head325 read it);
//   - the work counted against the bound (the most of any evaluation of the
//     walk), deterministic: four times the input may cost at most
//     scalingLimit times the work (a charged quadratic scan shows here at
//     any load);
//   - wall time, the median of three runs, for a scan that is not charged:
//     judged only when the larger read took longer than costTimeFloor, the
//     smaller taken as at least a quarter of that (below it a ratio is
//     noise), against scalingLimit (8, the geometric middle of linear's 4
//     and quadratic's 16), measured a second time before it fails. Under
//     the race detector time is not judged (its slowdown is not uniform);
//     the other two are.
//
// A third size (round 9, C9-3): a quadratic scan with a small constant is
// fast at four times scalingN, and its ratio there is noise (one uncharged
// scan of every 90th token to the end of the file from each annotation
// took tens of milliseconds at 192 KB, passed, and costs about 250 s at
// the 8 MiB a build file may be). So a family whose larger read was not
// decisive (under costDecisive) is read once more at sixteen times
// scalingN, judged against the larger read by the same three measures
// (time measured once, three times only if it fails), as
// TestBuildFileReadersScaleLinearly escalates (scalingEscalations): there
// a quadratic scan is no longer fast, and a linear read of the family's
// is about four times the larger's.
//
// Where it runs (round 9, C9-2): wall time is judged only without the race
// detector, and every other CI step runs this package under it, so a
// quadratic scan that is not charged passed every push (the reverted X-1
// and Q7-1 passed all the families under -race). test.yml runs this test
// without the detector on every push and pull request
// (TestTheFullFormGuardRunsOnEveryPush pins the step),
// as well as network-canary.yml's weekly manifest-speed job.
//
// The sizes: a quadratic scan of the three past kinds takes 0.3 s (X-1) to
// 2.5 s (Q7-1, C8-1) at the larger size (their measured curves carried to
// 192 KB), where the linear reader takes milliseconds; proven red by
// reverting each of the three fixes in a scratch copy (WB/fix18/red-*).
//
// The families of the included-build walk (gradleCostWalkFamilies, round
// 9, C9-1) are judged here too, by a fixed count of directories and files
// rather than by bytes.
func TestGradleHostileFamiliesScaleLinearly(t *testing.T) {
	families := append(gradleCostFamilies(), gradleCostWalkFamilies()...)
	seen := map[string]bool{}
	for _, f := range families {
		if seen[f.name] {
			t.Errorf("family %q twice", f.name)
		}
		seen[f.name] = true
	}
	// Under the race detector time is not judged (its slowdown is not
	// uniform): the weekly manifest-speed job runs the full form
	// (fullFormTests).
	timed := !raceEnabled
	start := time.Now()
	for _, f := range families {
		t.Run(f.name, func(t *testing.T) { costJudge(t, f, timed) })
	}
	t.Logf("%d families in %s", len(families), time.Since(start).Round(time.Millisecond))
}

// costJudge measures one family at two sizes, and at a third when the
// second was not decisive, and judges the three measures (time only when
// timed).
func costJudge(t *testing.T, f costFamily, timed bool) {
	n := f.reps
	if n == 0 {
		n = costCalibrate(f)
	}
	runs := 1
	if timed {
		runs = 3
	}
	small := costMeasure(t, f, n, runs)
	big := costMeasure(t, f, 4*n, runs)
	if small.bytes == 0 || big.bytes == 0 {
		return // a read past costReadTimeout: failed there
	}
	if !costCompare(t, f, small, big) || !timed {
		return // time says nothing under the race detector
	}
	if f.reps != 0 && !costWalkUnitHeld(t, f, n, small, big) {
		return
	}
	if f.untimed != "" {
		return // an untimed family's ratio of times says nothing
	}
	if costSlow(small, big) {
		if big.time < costDecisive {
			// Once more before it fails: a ratio of times is the one
			// measure here that a busy machine can move (not past
			// costDecisive, which no load takes a linear read of these
			// sizes to).
			small, big = costMeasure(t, f, n, 3), costMeasure(t, f, 4*n, 3)
		}
		if costSlow(small, big) {
			t.Errorf("%s: four times the input (%d -> %d bytes) took %.1f times as long (%s -> %s); a linear reader takes about four times",
				f.name, small.bytes, big.bytes, float64(big.time)/float64(small.time+1), small.time, big.time)
			return
		}
	}
	// The third size (C9-3): only a family sized by bytes (a walk family's
	// count of files is not scaled further), and only when the larger read
	// did not decide it.
	if f.reps != 0 || big.time >= costDecisive {
		return
	}
	huge := costMeasure(t, f, 16*n, 1)
	if huge.bytes == 0 || !costCompare(t, f, big, huge) {
		return
	}
	if costSlow(big, huge) {
		if huge.time < costDecisive {
			big, huge = costMeasure(t, f, 4*n, 3), costMeasure(t, f, 16*n, 3)
		}
		if costSlow(big, huge) {
			t.Errorf("%s: four times the input again (%d -> %d bytes) took %.1f times as long (%s -> %s); a linear reader takes about four times",
				f.name, big.bytes, huge.bytes, float64(huge.time)/float64(big.time+1), big.time, huge.time)
		}
	}
}

// costCompare logs a pair of reads, four times apart, and judges the two
// measures that do not depend on time: whether the build reads (it must
// read at both for a family that must read, and four times the input must
// not change it for any), and the work. It says whether both held.
func costCompare(t *testing.T, f costFamily, small, big costRun) bool {
	t.Helper()
	t.Logf("%8d -> %8d bytes  work %10d -> %11d (x%.1f)  walked %9d -> %10d  time %9s -> %9s  failed %v -> %v",
		small.bytes, big.bytes, small.work, big.work, float64(big.work)/float64(small.work+1), small.walked, big.walked,
		small.time.Round(time.Microsecond), big.time.Round(time.Microsecond), small.failed, big.failed)
	ok := true
	if f.mustRead {
		for _, r := range []costRun{small, big} {
			if r.failed {
				t.Errorf("%s: at %d bytes the build was refused (%s); this shape must read", f.name, r.bytes, r.why)
				ok = false
			}
		}
	}
	if small.failed != big.failed {
		t.Errorf("%s: at %d bytes failed %v (%s), at %d bytes failed %v (%s): four times the input changed whether the build reads",
			f.name, small.bytes, small.failed, small.why, big.bytes, big.failed, big.why)
		ok = false
	}
	if f.walkGrows && big.walked <= small.walked {
		t.Errorf("%s: four times the input spent %d of the walk's budget, the smaller %d: the walk's spend did not grow (the family's input, or the price of a link's target, stopped growing)",
			f.name, big.walked, small.walked)
		ok = false
	}
	if ratio := float64(big.work) / float64(small.work+1); ratio > scalingLimit {
		t.Errorf("%s: four times the input (%d -> %d bytes) cost %.1f times the work (%d -> %d); a linear reader costs about four times",
			f.name, small.bytes, big.bytes, ratio, small.work, big.work)
		ok = false
	}
	return ok
}

// costSlow: the larger read b took more than scalingLimit times the
// smaller s, judged only when b took longer than costTimeFloor (the
// smaller taken as at least a quarter of that: below it a ratio is noise).
func costSlow(s, b costRun) bool {
	return b.time > costTimeFloor && float64(b.time)/float64(max(s.time, costTimeFloor/4)) > scalingLimit
}

const (
	// costTimeFloor: below it a read's time is not judged.
	costTimeFloor = 40 * time.Millisecond
	// costDecisive: a read that takes longer is far past noise (a linear
	// read of the larger size takes milliseconds): it is not run again.
	costDecisive = time.Second
	// costReadTimeout: a read that takes longer is failed and the family
	// passed over (a quadratic family takes a few seconds at the larger
	// size; this is far past that).
	costReadTimeout = 60 * time.Second
)

// costWalkUnit is what one unit of the walk's budget is priced to cost:
// gradleWalkMax is about 4 s (its comment; gradleEvalWorkMax is 26
// tokens a microsecond on the machine it was measured on).
const costWalkUnit = time.Microsecond / 26

// costWalkUnitHeld judges a walk family's time against what the walk was
// charged for it (the whole-branch review of 0.29.315 to 0.29.328, round
// 11, B11-1: a ratio of times cannot see a cost the walk under-charges by
// a constant factor, and a directory link was charged by its own path
// while os.Root resolved its target name by name on every open below it,
// about 500 times the charge). What four times the family added in time,
// over what it added to the walk's spend, may be at most scalingLimit
// times costWalkUnit: past it the whole walk budget would take more than
// scalingLimit times its stated 4 s. Judged when the time added is past
// costTimeFloor (below it a difference is noise), measured a second time
// before it fails.
func costWalkUnitHeld(t *testing.T, f costFamily, n int, small, big costRun) bool {
	t.Helper()
	over := func(s, b costRun) (bool, float64) {
		dt, dw := b.time-s.time, b.walked-s.walked
		if dt <= costTimeFloor {
			return false, 0
		}
		per := float64(dt) / float64(max(dw, 1))
		return per > scalingLimit*float64(costWalkUnit), per
	}
	bad, _ := over(small, big)
	if bad {
		small, big = costMeasure(t, f, n, 3), costMeasure(t, f, 4*n, 3)
		if bad, per := over(small, big); bad {
			t.Errorf("%s: four times the input added %s and %d to the walk's spend (%d -> %d): %.1f ns a unit, past %d times the %s a unit is priced at",
				f.name, big.time-small.time, big.walked-small.walked, small.walked, big.walked, per, int(scalingLimit), costWalkUnit)
			return false
		}
	}
	return true
}

// costFamily is a hostile build of n repetitions; read is the file read.
type costFamily struct {
	name  string
	read  string
	files func(n int) map[string]string
	// links, when set, are symbolic links added to the tree, path to
	// target, both relative to it.
	links func(n int) map[string]string
	// reps, when set, is the smaller read's repetitions (a walk family is
	// sized by its count of directories and files, not by bytes); the
	// family is then not read at the third size.
	reps int
	// limit, when set, is the work bound in force for the family's reads
	// (gradleEvalWorkLimit), in place of gradleEvalWorkMax.
	limit int
	// mustRead: a refusal at either size fails the family (the shape is one
	// the reader must read, whatever its size).
	mustRead bool
	// untimed, when set, says why the family's time is not judged.
	untimed string
	// walkGrows: the walk's spend must grow with the family's count (a
	// link's target, deeper, is priced deeper: costCompare), so a family
	// that stopped growing its input cannot pass unseen.
	walkGrows bool
}

type costRun struct {
	bytes, work, rows int
	walked            int // the walks' spend of the reading (gradleWalkSpend)
	time              time.Duration
	failed            bool
	why               string
}

// costBytes is the size of a family's files.
func costBytes(files map[string]string) int {
	n := 0
	for _, body := range files {
		n += len(body)
	}
	return n
}

// costCalibrate is the repetitions that make the family about scalingN
// bytes: its size is affine in n (a base and a unit), measured at 64 and
// 128. A family whose size does not grow with n (a loop's count, written
// as a number) is run at scalingN repetitions.
func costCalibrate(f costFamily) int {
	s0, s1 := costBytes(f.files(64)), costBytes(f.files(128))
	unit := float64(s1-s0) / 64
	if unit < 1 {
		return scalingN
	}
	base := float64(s0) - 64*unit
	return max(1, int((float64(scalingN)-base)/unit))
}

// costMeasure reads the family at n repetitions: its size, the most work
// of any evaluation, rows and failure (the first run's), and the median
// time of runs reads (one when the first is past costDecisive). The
// family's limit, if it has one, is the work bound for the reads.
func costMeasure(t *testing.T, f costFamily, n, runs int) costRun {
	t.Helper()
	files := f.files(n)
	root := writeTree(t, files)
	if f.links != nil {
		for p, target := range f.links(n) {
			at := filepath.Join(root, filepath.FromSlash(p))
			if err := os.MkdirAll(filepath.Dir(at), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, at); err != nil {
				t.Fatal(err)
			}
		}
	}
	if f.limit > 0 {
		was := gradleEvalWorkLimit
		gradleEvalWorkLimit = f.limit
		defer func() { gradleEvalWorkLimit = was }()
	}
	var times []time.Duration
	var out costRun
	for r := 0; r < runs; r++ {
		type result struct {
			work, rows int
			walked     int
			failed     bool
			why        string
			took       time.Duration
		}
		done := make(chan result, 1)
		go func() {
			began := time.Now()
			w := NewWalk(root, nil)
			defer w.Close()
			d := w.Read(filepath.Join(root, filepath.FromSlash(f.read)), Options{})
			took := time.Since(began)
			res := result{rows: len(d.Deps), took: took}
			if w.gradle != nil {
				for _, e := range w.gradle.evals {
					res.work = max(res.work, e.work)
				}
				res.walked = w.gradle.fs.walked
			}
			if d.Failure != nil {
				res.failed, res.why = true, d.Failure.Error()
			}
			done <- res
		}()
		select {
		case res := <-done:
			if r == 0 {
				out = costRun{bytes: costBytes(files), work: res.work, rows: res.rows, walked: res.walked, failed: res.failed, why: res.why}
			}
			times = append(times, res.took)
			if res.took > costDecisive {
				r = runs // far past any noise: one run says it (a quadratic family took 9 s a run)
			}
		case <-time.After(costReadTimeout):
			t.Errorf("%s at %d bytes did not finish in %s", f.name, costBytes(files), costReadTimeout)
			return costRun{}
		}
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	out.time = times[len(times)/2]
	return out
}

// costWith is base with more added.
func costWith(base map[string]string, more ...string) map[string]string {
	out := make(map[string]string, len(base)+len(more)/2)
	for k, v := range base {
		out[k] = v
	}
	for i := 0; i+1 < len(more); i += 2 {
		out[more[i]] = more[i+1]
	}
	return out
}

// gradleCostFamilies are the reviewers' hostile shapes, each named
// round-generator-case.
func gradleCostFamilies() []costFamily {
	rep := strings.Repeat
	joinN := func(n int, f func(i int) string) string {
		var b strings.Builder
		for i := range n {
			b.WriteString(f(i))
		}
		return b.String()
	}
	const named = "include 'a'\nproject(':a').buildFileName = 'a.gradle'\ndef n = 'x'\n"
	aOnly := map[string]string{"a/a.gradle": "dependencies { implementation 'g:a:1.0' }\n"}
	aRoot := costWith(aOnly, "build.gradle", "dependencies { implementation 'g:r:1.0' }\n")
	// settings families (rounds 5-7): the custom-named build and the root.
	s := func(name string, settings func(n int) string) costFamily {
		return costFamily{name: name, read: "build.gradle", files: func(n int) map[string]string {
			return costWith(aRoot, "settings.gradle", settings(n))
		}}
	}
	// settings families of round 8 C: the custom-named build alone.
	s8 := func(name string, settings func(n int) string) costFamily {
		return costFamily{name: name, read: "a/a.gradle", files: func(n int) map[string]string {
			return costWith(aOnly, "settings.gradle", settings(n))
		}}
	}
	// must: a family whose build must read at every size.
	must := func(f costFamily) costFamily {
		f.mustRead = true
		return f
	}
	// build families with empty settings (round 5).
	b5 := func(name, file string, body func(n int) string) costFamily {
		return costFamily{name: name, read: file, files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "", file: body(n)}
		}}
	}
	// TOML families (round 5).
	t5 := func(name, build string, toml func(n int) string) costFamily {
		return costFamily{name: name, read: "build.gradle", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "", "gradle/libs.versions.toml": toml(n), "build.gradle": build}
		}}
	}
	// plugin-accessor families (round 6): a child asking for x.
	acc := func(name, file string, body func(n int) string) costFamily {
		return costFamily{name: name, read: file, files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "include 'c'\n", file: body(n), "c/build.gradle": "plugins { id 'x' }\n"}
		}}
	}
	// plugin-lambda families (round 7 genp): a Kotlin root and child.
	kts := func(name string, body func(n int) string) costFamily {
		return costFamily{name: name, read: "build.gradle.kts", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle.kts": "include(\"c\")\n",
				"build.gradle.kts":   "plugins {\n" + body(n) + "}\ndependencies { implementation(\"g:r:1.0\") }\n",
				"c/build.gradle.kts": "plugins { id(\"x\") }\ndependencies { implementation(\"g:c:1.0\") }\n"}
		}}
	}
	// annotation families (round 8 C, B).
	anno := func(name, file, body string, gen func(n int) string) costFamily {
		return costFamily{name: name, read: file, files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "rootProject.name = 'p'\n", file: body + gen(n)}
		}}
	}
	// template families (round 8 C): a root build.gradle.kts beside a child.
	const set8 = "rootProject.name='p'\ninclude 'c'\npluginManagement { plugins { id 'x' version '2.0' } }\n"
	tmpl := func(name string, root func(n int) string) costFamily {
		return costFamily{name: name, read: "build.gradle.kts", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": set8, "c/build.gradle.kts": "plugins { id(\"x\") }\n", "build.gradle.kts": root(n)}
		}}
	}
	const dep = "dependencies { implementation 'g:r:1.0' }\n"
	const depK = "dependencies { implementation(\"g:r:1.0\") }\n"
	// settings families of round 9 (the settings audit of round 8): the
	// root build beside them.
	a9 := func(name string, settings func(n int) string) costFamily {
		return costFamily{name: name, read: "build.gradle", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": settings(n), "build.gradle": dep}
		}}
	}
	interpLine := "println \"${n.size()} ${n} ${mods.remove(n)}\"\n"
	return []costFamily{
		// --- round 5, U (WB/r5-U/gen.py) ---
		s("r5-s_nested_gstring", func(n int) string { return named + "println \"" + rep("${a", n) + rep("}", n) + "\"\n" }),
		s("r5-s_nested_gstring_q", func(n int) string { return named + "println \"" + rep("${ \"", n) + rep("\" }", n) + "\"\n" }),
		s("r5-s_4mb_interp", func(n int) string { return named + rep(interpLine, n) }),
		s("r5-s_4mb_one_string", func(n int) string { return named + "println \"" + rep("${n}", n) + "\"\n" }),
		s("r5-s_open_gstring", func(n int) string { return named + "println \"${" + rep("{", n) + "\"\n" }),
		s("r5-s_100k_list_uses", func(n int) string {
			return named + "def mods = ['a']\n" + rep("println mods\nmods.each { }\nmods.size()\n", n)
		}),
		s("r5-s_100k_decls", func(n int) string {
			return named + joinN(n, func(i int) string { return fmt.Sprintf("String v%d = 'x'\nv%d = 'y'\n", i, i) })
		}),
		s("r5-s_100k_assign", func(n int) string {
			return named + joinN(n, func(i int) string { return fmt.Sprintf("ext.v%d = ['a', 'b']\n", i) })
		}),
		s("r5-s_loop_assign", func(n int) string { return named + fmt.Sprintf("(1..%d).each { ext.v = 'x' }\n", n) }),
		s("r5-s_loop_gstring", func(n int) string {
			return named + "def l = ['a','b','c']\nl.each { println \"" + rep("${it}", n) + "\" }\n"
		}),
		s("r5-s_chain_lines", func(n int) string { return named + "def mods = ['a']\nmods" + rep("\n.size()", n) + "\n" }),
		s("r5-s_100k_includebuild", func(n int) string {
			return named + joinN(n, func(i int) string { return fmt.Sprintf("includeBuild(file('b%d'))\n", i) })
		}),
		s("r5-s_includebuild_long", func(n int) string { return named + "includeBuild(new File(rootDir, '" + rep("x", n) + "'))\n" }),
		b5("r5-b_100k_cont_lead", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + joinN(n, func(i int) string { return fmt.Sprintf("    id(\"p%d\")\n        .version(\"1.0\")\n", i) }) + "}\n"
		}),
		b5("r5-b_trail_dot", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + joinN(n, func(i int) string { return fmt.Sprintf("    id(\"p%d\").\n", i) }) + "    id(\"z\")\n}\n"
		}),
		b5("r5-b_infix", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + joinN(n, func(i int) string { return fmt.Sprintf("    id(\"p%d\") version\n", i) }) + "    \"1.0\"\n}\n"
		}),
		b5("r5-b_trail_dot_groovy", "build.gradle", func(n int) string {
			return "plugins {\n" + joinN(n, func(i int) string { return fmt.Sprintf("    id 'p%d'.\n", i) }) + "    id 'z'\n}\n"
		}),
		b5("r5-b_safe_one", "build.gradle.kts", func(n int) string { return "plugins {\n    id(\"x\")" + rep("?.version(\"1.0\")", n) + "\n}\n" }),
		b5("r5-b_safe_many", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + joinN(n, func(i int) string { return fmt.Sprintf("    id(\"p%d\")?.version(\"1.0\")?.apply(false)\n", i) }) + "}\n"
		}),
		b5("r5-b_safe_lines", "build.gradle.kts", func(n int) string { return "plugins {\n    id(\"x\")\n" + rep("    ?.version(\"1.0\")\n", n) + "}\n" }),
		b5("r5-b_head_deep", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    id("+rep("(", 2000)+"\"x\""+rep(")", 2000)+").also { }\n", n) + "}\n"
		}),
		b5("r5-b_head_unclosed", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    id("+rep("(", 2000)+"\"x\").also { }\n", n) + "}\n"
		}),
		b5("r5-b_backtick", "build.gradle.kts", func(n int) string { return "plugins {\n    `" + rep(" x", n) + ".also\n}\n" }),
		t5("r5-t_1m_backslash", "plugins { alias(libs.plugins.x) }\ndependencies { implementation libs.y }\n",
			func(n int) string { return "[versions]\n" + rep("v = \"1\\\\0\"\n", n) }),
		t5("r5-t_1m_backslash_lit", "dependencies { implementation libs.y }\n", func(n int) string { return "[versions]\n" + rep("v = '1\\\\0'\n", n) }),
		t5("r5-t_open_array", "dependencies { implementation libs.y }\n", func(n int) string { return "[bundles]\nb = [\n" + rep("\"a\\\\\",\n", n) }),
		{name: "r5-s_poison_loop", read: "build.gradle", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": fmt.Sprintf("(1..%d).each { if (System.getenv('X')) { dependencyResolutionManagement { versionCatalogs { libs { library('y', 'g:a:1.0') } } } } }\n", n),
				"build.gradle": "dependencies { implementation libs.y }\n"}
		}},
		// --- round 6, X (WB/r6-X/gen.py) ---
		s("r6-parent", func(n int) string {
			return "includeBuild(file('" + rep("a/", n+2) + "z')" + rep(".parentFile", n) + ")\n"
		}),
		s("r6-parent_sep", func(n int) string {
			return "includeBuild(file('" + rep("a/", n+2) + "z')" + rep(" .parentFile", n) + ")\n"
		}),
		s("r6-braces", func(n int) string { return named + rep("{", n) + "\n" }),
		s("r6-brk", func(n int) string { return named + rep("[", n) + "\n" }),
		s("r6-par", func(n int) string { return named + rep("(", n) + "\n" }),
		s("r6-inject", func(n int) string { return named + "def cfg = [a: 1]\n" + rep("cfg.inject(0) {\n", n) + rep("}\n", n) }),
		acc("r6-acc_trail", "build.gradle.kts", func(n int) string { return "plugins {\n" + rep("    java.\n", n) + "    java\n}\n" }),
		acc("r6-acc_trail_g", "build.gradle", func(n int) string { return "plugins {\n" + rep("    java.\n", n) + "    java\n}\n" }),
		acc("r6-acc_lead", "build.gradle.kts", func(n int) string { return "plugins {\n    java\n" + rep("    .java\n", n) + "}\n" }),
		acc("r6-acc_bt", "build.gradle.kts", func(n int) string { return "plugins {\n" + rep("    `a-b`.\n", n) + "    java\n}\n" }),
		acc("r6-acc_paren", "build.gradle.kts", func(n int) string { return "plugins {\n    java\n" + rep("    java\n", n) + "}\n" }),
		s("r6-dots", func(n int) string { return named + "x = " + rep("a.", n) + "a\n" }),
		s("r6-dots_set", func(n int) string { return named + "x = " + rep("settings.", n) + "ext\n" }),
		s("r6-bindcall", func(n int) string { return named + rep("settings.ext.with(1)\n", n) }),
		{name: "r6-rootassign", read: "build.gradle", files: func(n int) map[string]string {
			return costWith(aRoot, "settings.gradle", fmt.Sprintf("include 'a'\nproject(':a').buildFileName = 'a.gradle'\n(1..%d).each { rootProject.buildFileName = 'r.gradle' }\n", n),
				"r.gradle", dep)
		}},
		{name: "r6-rootassign_many", read: "build.gradle", files: func(n int) map[string]string {
			return costWith(aRoot, "settings.gradle", "include 'a'\nproject(':a').buildFileName = 'a.gradle'\n"+rep("rootProject.buildFileName = 'r.gradle'\n", n),
				"r.gradle", dep)
		}},
		s("r6-subscr", func(n int) string { return named + rep("ext["+rep("a,", 300)+"a] = 1\n", n) }),
		s("r6-nested_interp", func(n int) string { return named + "println \"" + rep("${\"", n) + rep("\"}", n) + "\"\n" }),
		s("r6-interp_many", func(n int) string { return named + rep("println \"${\"${n}\"}\"\n", n) }),
		s("r6-litargs", func(n int) string {
			return named + "def mods = ['a']\nprintln \"${mods.join(" + rep("'x',", n) + "'x')}\"\n"
		}),
		s("r6-entry_many", func(n int) string { return named + "def cfg = [a: 1]\ncfg.each {\n" + rep("it.value = 1\n", n) + "}\n" }),
		s("r6-includes_acc", func(n int) string {
			return joinN(n, func(i int) string { return fmt.Sprintf("includeBuild(file('b%d').canonicalFile.absolutePath)\n", i) })
		}),
		// --- round 7, Q (WB/r7-Q/genq.py) ---
		s("r7-parentmix", func(n int) string {
			return "includeBuild(file('" + rep("a/", n+2) + "z')" + rep(".canonicalFile.parentFile", n) + ")\n"
		}),
		s("r7-parentjava", func(n int) string {
			return "includeBuild(new File(rootDir, '" + rep("a/", n+2) + "z')" + rep(".parentFile", n) + ")\n"
		}),
		s("r7-parentjavadot", func(n int) string {
			return "includeBuild(new File(rootDir, '" + rep("./", n+2) + "z')" + rep(".absolutePath", n) + ".parentFile)\n"
		}),
		s("r7-parentmany", func(n int) string {
			return joinN(n, func(i int) string {
				return "includeBuild(file('" + rep("a/", 40) + fmt.Sprintf("z%d')", i) + rep(".parentFile", 38) + ")\n"
			})
		}),
		s("r7-parentnoslash", func(n int) string {
			return "includeBuild(file('" + rep("a", n) + "')" + rep(".canonicalPath", n/14) + ".parentFile)\n"
		}),
		s("r7-parentdotdot", func(n int) string {
			return "includeBuild(file('" + rep("a/../", n) + "z/y')" + rep(".parentFile", n/4) + ")\n"
		}),
		s("r7-iterroot", func(n int) string { return named + rep("settings.", n) + "each(" + rep("a,", n) + "a)\n" }),
		s("r7-iterroot_cmd", func(n int) string { return named + rep("settings.", n) + "each " + rep("a, ", n) + "a\n" }),
		s("r7-iterroot_ext", func(n int) string { return named + rep("ext.", n) + "x.each(" + rep("a,", n) + "a)\n" }),
		{name: "r7-namesmentions", read: "build.gradle", files: func(n int) map[string]string {
			inc := joinN(n, func(i int) string {
				return fmt.Sprintf("include 'a%d'\nproject(':a%d').buildFileName = 'a%d.gradle'\n", i, i, i)
			})
			later := joinN(n, func(i int) string {
				return fmt.Sprintf("project(':a%d').buildFileName = 'b.gradle'\nprintln 'buildFileName'\nrootProject.buildFileName = 'r.gradle'\n", i)
			})
			return costWith(aRoot, "settings.gradle", inc+"def m = ['x']\nm.each { it.value = 1 }\n"+later, "a0/a0.gradle", "dependencies { implementation 'g:a:1.0' }\n")
		}},
		s("r7-deepclos", func(n int) string {
			return named + "def cfg = [a: 1]\n" + rep("cfg.each { e -> \n", n) + "e.value = 1\n" + rep("}\n", n)
		}),
		s("r7-deepargclos", func(n int) string {
			return named + "def cfg = [a: 1]\n" + rep("cfg.each({ e ->\n", n) + "e.value = 1\n" + rep("})\n", n)
		}),
		s("r7-longparams", func(n int) string {
			return named + "def cfg = [a: 1]\n" + rep("cfg.each { "+rep("a, ", 70)+"b -> a.value = 1 }\n", n)
		}),
		s("r7-manyparamsnested", func(n int) string {
			k := n
			return named + "def cfg = [a: 1]\n" + rep("cfg.each { "+rep("a, ", 30)+"b ->\n", k) + "a.value = 1\n" + rep("}\n", k)
		}),
		s("r7-interpcalls", func(n int) string {
			return named + rep("println \"${"+rep("settings.", 20)+"ext.set('n', 'z')}\"\n", n)
		}),
		s("r7-chainedinvoke", func(n int) string {
			return named + rep("extensions.getByName('ext').invokeMethod('set', ['n', 'z'])\n", n)
		}),
		s("r7-forin", func(n int) string { return named + "def cfg = [a: 1]\n" + rep("for (e in cfg) {\n", n) + rep("}\n", n) }),
		s("r7-iterargs", func(n int) string { return named + "def cfg = [a: 1]\ncfg.each(" + rep("f,", n) + "f)\n" }),
		// --- round 7, Q (WB/r7-Q/genp.py) ---
		kts("r7p-bt_unclosed", func(n int) string { return rep("    `a-b`\n    {\n", n) }),
		kts("r7p-bt_nested", func(n int) string { return rep("    `a-b` {\n", n) + rep("    }\n", n) }),
		kts("r7p-bt_nested_same", func(n int) string { return rep("    `a-b` {", n) + rep("}", n) + "\n" }),
		kts("r7p-id_biglambda", func(n int) string {
			return rep("    id(\"a\") version \"1\" {\n"+rep("        foo(bar)\n", 50)+"    }\n", n)
		}),
		kts("r7p-id_nested", func(n int) string {
			return "    id(\"a\") version \"1\".also {\n" + rep("run {\n", n) + rep("}\n", n) + "}\n"
		}),
		kts("r7p-id_unclosed", func(n int) string { return "    id(\"a\") version \"1\".also {\n" + rep("foo(bar)\n", n) }),
		kts("r7p-id_paren_unclosed", func(n int) string { return "    id(\"a\").version(run {\n" + rep("foo(bar)\n", n) }),
		kts("r7p-bt_lambda_after_nl", func(n int) string {
			return rep("    `a-b`\n\n\n    {\n"+rep("        foo(bar)\n", 20)+"    }\n", n)
		}),
		kts("r7p-bt_cont", func(n int) string { return rep("    `a-b`\n"+rep("        .also { foo(bar) }\n", 20), n) }),
		kts("r7p-bt_paren_nested", func(n int) string { return "    " + rep("`a-b`.also({", n) + rep("})", n) + "\n" }),
		kts("r7p-bt_paren_close", func(n int) string { return rep("    `a-b` { )\n", n) }),
		kts("r7p-id_paren_close", func(n int) string { return rep("    id(\"a\") version \"1\" { )\n", n) }),
		kts("r7p-bt_bracket_close", func(n int) string { return rep("    `a-b` { ]\n", n) }),
		// --- round 8, C (WB/r8-C/genc.py) ---
		anno("r8-annocut", "build.gradle", dep, func(n int) string { return rep("@a(\n", n) }),
		anno("r8-annocutkts", "build.gradle.kts", depK, func(n int) string { return rep("@a(\n", n) }),
		anno("r8-annobal", "build.gradle", dep, func(n int) string { return rep("@a(\n", n) + rep(")", n) + "\n" }),
		{name: "r8-annoargs", read: "build.gradle", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "rootProject.name = 'p'\n", "build.gradle": "@Suppress(" + rep("x,", n) + "x) plugins { id 'java' }\n" + dep}
		}},
		{name: "r8-annonest", read: "build.gradle", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "rootProject.name = 'p'\n", "build.gradle": "@S(" + rep("(", n) + rep(")", n) + ") plugins { id 'java' }\n" + dep}
		}},
		{name: "r8-annomany", read: "build.gradle", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle": "rootProject.name = 'p'\n", "build.gradle": rep("@S(x)\n", n) + dep}
		}},
		anno("r8-annofile", "build.gradle.kts", depK, func(n int) string { return rep("@file:S(\n", n) }),
		s8("r8-marknest", func(n int) string {
			return named + "def cfg = [a: 'a.gradle']\n" + rep("x.each {\na.b = 1\n", n) + rep("}\n", n)
		}),
		s8("r8-marknestheld", func(n int) string {
			return named + "def cfg = [a: 'a.gradle']\ncfg.each {\n" + rep("x.each {\na.b = 1\n", n) + rep("}\n", n) + "}\n"
		}),
		s8("r8-markwide", func(n int) string { return named + rep("x.each { a.b = 1; f(it) }\n", n) }),
		s8("r8-calleenest", func(n int) string { return named + rep(rep("settings.", 20)+"each(a, ", n) + "a" + rep(")", n) + "\n" }),
		s8("r8-calleealt", func(n int) string {
			return named + joinN(n, func(i int) string {
				call := "collect("
				if i%2 == 1 {
					call = "each("
				}
				return rep("settings.", 200) + call + rep("a,", 200) + "a)\n"
			})
		}),
		s8("r8-cmdcont", func(n int) string { return named + rep("settings.", n) + "each a,\n" + rep("a,\n", n) + "a\n" }),
		s8("r8-cmdmany", func(n int) string { return named + rep(rep("settings.", 300)+"each a, a, a, a, a, a\n", n) }),
		s8("r8-arrowmany", func(n int) string { return named + rep("x.each { "+rep("a, ", 31)+"b -> \n", n) + rep("}\n", n) }),
		tmpl("r8-tmpldeep", func(n int) string {
			return "plugins { id(\"y\") version \"" + rep("${\"", n) + "1.0" + rep("\"}", n) + "\" }\n"
		}),
		tmpl("r8-tmplwide", func(n int) string {
			return "plugins {\n" + rep("id(\"y\") version \""+rep("${v}", 200)+"\"\n", n) + "}\n"
		}),
		tmpl("r8-tmpllong", func(n int) string { return "plugins { id(\"y\") version \"${" + rep("q.", n) + "q}\" }\n" }),
		tmpl("r8-tailmany", func(n int) string {
			return "plugins {\n" + rep("id(\"y\") version ("+rep("v + ", 200)+"v)\n", n) + "}\n"
		}),
		// --- round 10, C (C10-2): many words inside ONE template, and
		// many templates in one string (each word's scan, gradleTemplateRef,
		// must not walk back over the words before it: WB/r10-C/m328, a
		// walk back to the previous ":", cost x16 for x4 and passed every
		// family above) ---
		tmpl("r10-tmplwords", func(n int) string { return "plugins { id(\"y\") version \"${" + rep("a ", n) + "a}\" }\n" }),
		tmpl("r10-tmplrefs", func(n int) string { return "plugins { id(\"y\") version \"" + rep("${v}", n) + "\" }\n" }),
		tmpl("r10-tmplcalls", func(n int) string { return "plugins { id(\"y\") version \"${" + rep("f(a) ", n) + "a}\" }\n" }),
		tmpl("r8-lambdabig", func(n int) string {
			return "plugins {\nid(\"y\") version \"1.0\".also {\n" + rep("println(it)\n", n) + "}\n}\n"
		}),
		// --- found by this guard (round 8 fixer): an unclosed bracket in
		// each plugins {} entry, every later entry beginning inside it ---
		b5("r8f-entry_unclosed_alias", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    alias("+rep("(", 200)+"libs.plugins.x).also { }\n", n) + "}\n"
		}),
		b5("r8f-entry_unclosed_version", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    id(\"x\") version ("+rep("(", 200)+"\"1\").also { }\n", n) + "}\n"
		}),
		b5("r8f-other_unclosed", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    foo("+rep("(", 200)+"\"x\").also { }\n", n) + "}\n"
		}),
		b5("r8f-backtick_open_lines", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    `a-b x.y\n", n) + "}\n"
		}),
		b5("r8f-backtick_open_lambda", "build.gradle.kts", func(n int) string {
			return "plugins {\n" + rep("    `a-b x.also { }\n", n) + "}\n"
		}),
		b5("r8f-deps_unclosed", "build.gradle.kts", func(n int) string {
			return "dependencies {\n" + rep("    implementation("+rep("(", 200)+"\"g:a:1\").also { }\n", n) + "}\n"
		}),
		// --- round 10, C (C10-1, WB/r10-C/p328): plugins {} entries each
		// beginning inside the brackets of the one before it, every line
		// begun again by a "{}"; each line's statement ran to its far
		// partner, and from 80 KB the build was refused where 0.29.316
		// read 8 MiB. Closed by depth, so unclosed does not see them.
		// r10-farother is the linear control (no entry heads) ---
		must(b5("r10-farhead", "build.gradle.kts", func(n int) string {
			return "plugins {\n    id(" + rep("{} id(\n", n) + "\"x\"" + rep(")", n+1) + " (\n}\n" + depK
		})),
		must(b5("r10-farhead_groovy", "build.gradle", func(n int) string {
			return "plugins {\n    id(" + rep("{} id(\n", n) + "'x'" + rep(")", n+1) + " (\n}\n" + dep
		})),
		must(b5("r10-farother", "build.gradle.kts", func(n int) string {
			return "plugins {\n    foo(" + rep("{} foo(\n", n) + "\"x\"" + rep(")", n+1) + " (\n}\n" + depK
		})),
		must(b5("r10-faralias", "build.gradle.kts", func(n int) string {
			return "plugins {\n    alias(" + rep("{} alias(\n", n) + "x" + rep(")", n+1) + " (\n}\n" + depK
		})),
		must(b5("r10-farclosed", "build.gradle.kts", func(n int) string {
			return "plugins {\n    id(" + rep("{} id(\n", n) + "\"x\"" + rep(")", n+1) + "\n}\n" + depK
		})),
		must(b5("r10-farclosed_groovy", "build.gradle", func(n int) string {
			return "plugins {\n    id(" + rep("{} id(\n", n) + "'x'" + rep(")", n+1) + "\n}\n" + dep
		})),
		// (fixer: entries inside the brackets of a statement that is no
		// entry, pluginOther's, and inside an unclosed entry whose own
		// lines close)
		must(b5("r10-farmixed", "build.gradle.kts", func(n int) string {
			return "plugins {\n    foo(" + rep("{} id(\n", n) + "\"x\"" + rep(")", n+1) + "\n}\n" + depK
		})),
		must(b5("r10-farmixed_unclosed", "build.gradle.kts", func(n int) string {
			return "plugins {\n    foo((" + rep("{} id(\n", n) + "\"x\"" + rep(")", n+1) + "\n}\n" + depK
		})),
		// --- round 10, fixer 24 (u24): Kotlin's block comments nest
		// (gradleCommentEnd: one pass, a counter, in the lexer and in the
		// writes scan); deep, many and reopened comments before the
		// declarations, which must read at every size ---
		must(b5("r10-nestdeep", "build.gradle.kts", func(n int) string {
			return rep("/* ", n) + rep("*/ ", n) + "\n" + depK
		})),
		must(b5("r10-nestmany", "build.gradle.kts", func(n int) string {
			return rep("/* a /* b */ c */\n", n) + depK
		})),
		must(b5("r10-nestempty", "build.gradle.kts", func(n int) string {
			return "/*" + rep("/**/", n) + "*/\n" + depK
		})),
		// --- round 8, B (WB/r8-B/hostile/h1_N) ---
		{name: "r8b-h1", read: "build.gradle.kts", files: func(n int) map[string]string {
			return map[string]string{"settings.gradle.kts": "rootProject.name = \"h\"\n", "build.gradle.kts": "plugins { java }\n" + rep("@A(\n", n)}
		}},
		// --- round 9: the settings audit of round 8 (item 6;
		// WB/fix19/audit), in scaling forms (a shape whose honest cost is
		// charged and grows with the square of its input, a list and a
		// block both growing, is read here with one of them fixed: its
		// charges are pinned by TestGradleSettingsSitesChargeWhatTheyRead,
		// its caps by TestGradleSettingsValuesStayInsideTheirCaps) ---
		a9("r9a-pluginsids", func(n int) string { return "plugins {\n" + rep("id ", n) + "\n}\n" }),
		a9("r9a-loopbody", func(n int) string { return costSettingsLoop(n, "foo", costWords("x", n)) }),
		a9("r9a-loopplugins", func(n int) string { return costSettingsLoop(64, "plugins", costWords("x", n)) }),
		a9("r9a-loopdrm", func(n int) string { return costSettingsLoop(64, "dependencyResolutionManagement", costWords("x", n)) }),
		a9("r9a-listrefs", func(n int) string { return "def L = " + costSettingsList(64, "a") + "\n" + rep("L.each {}\n", n) }),
		a9("r9a-listrefsinc", func(n int) string { return "def L = " + costSettingsList(64, "a") + "\n" + rep("include L\n", n) }),
		a9("r9a-nest", func(n int) string {
			return joinN(n, func(i int) string { return fmt.Sprintf("def L%d = %s'a'%s\n", i, rep("[", 64), rep("]", 64)) })
		}),
		a9("r9a-element", func(n int) string {
			return costSettingsNested(64, "def L = "+costSettingsList(n, "a")+"\nL.each {}\n")
		}),
		a9("r9a-interp", func(n int) string { return costSettingsInterp(costLongScalar, n) }),
		a9("r9a-plus", func(n int) string { return costSettingsPlus(costLongScalar, n) }),
	}
}
