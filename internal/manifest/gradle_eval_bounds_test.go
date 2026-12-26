// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

// The one-pass evaluator's bounds (plan section 7). The child that reads a
// repository's manifests is limited to 180 s of CPU and 2048 MiB
// (collection.manifest_read_cpu_seconds, manifest_read_memory_mb); every
// probe here is a hostile input under 1 MB and must stay under a quarter of
// each, which leaves the rest of the child's reading its share.

const (
	// gradleProbeDirMax bounds the directories one probe's tree holds. A
	// directory the reader holds open holds every directory above it, and
	// on macOS those come from one table for the machine (kern.maxvnodes,
	// 263,168 on the machine measured; review 53, M2: the probes' trees
	// together held about 540,000 directories and ran it to about 6,000
	// free). A fifth of that table, rounded down, leaves the rest to the
	// machine; each probe's tree is removed when it ends (its own t.Run).
	gradleProbeDirMax    = 50_000
	gradleProbeTimeLimit = 45 * time.Second
	// The child's memory limit is on its Go heap: the probe's peak heap in
	// use, sampled, against a quarter of 2048 MiB.
	gradleProbeHeapLimit = 512 << 20
)

// gradleProbesNotRunUnderTheDetector are the probes the race detector's run
// leaves out, each named by the start of its name, with the seconds it took
// under the detector with coverage, as CI's test job runs this package (an
// Apple M-series machine, 2026-12-26): together 559 of the test's 726 s,
// and the test was half of the 1,438 s go test gave for the package there
// (885 s with these left out). A shared runner is
// about three times slower (PR #273: 4,458 s for the package against a
// timeout of 7,200 s). Nothing of these probes is judged only under the
// detector: the time, the heap and what is read are judged without it on
// every push and pull request (perPushTests), where the slowest probe took
// 11 s of the 45 allowed on a shared runner (the weekly job of
// 2026-12-21). A probe not named here runs under the detector as well.
var gradleProbesNotRunUnderTheDetector = map[string]float64{
	"review r3 G3-F7: ":                            100.3,
	"review 46 B1b: ":                              77.5,
	"review 46 B2: ":                               72.5,
	"review 51 B7: ":                               72.4,
	"a settings loop with a long body":             45.5,
	"review 52 D: 366 projects, each 120 ":         42.5,
	"review 55: ":                                  29.0,
	"apply-from fan-out":                           25.4,
	"a settings hook over 2,000 projects":          24.7,
	"a 900 KB subprojects block over 400 projects": 24.1,
	"4,000 names x 800 block-applied scripts":      24.0,
	"review 52 D3: ":                               21.5,
}

// gradleProbeIsLeftToTheRunWithoutTheDetector reports whether name starts
// as one of gradleProbesNotRunUnderTheDetector does.
func gradleProbeIsLeftToTheRunWithoutTheDetector(name string) bool {
	for start := range gradleProbesNotRunUnderTheDetector {
		if strings.HasPrefix(name, start) {
			return true
		}
	}
	return false
}

type gradleProbe struct {
	name  string
	files map[string]string
	read  string
}

func gradleBoundProbes() []gradleProbe {
	var out []gradleProbe
	// P1: a hundred thousand projects, one subprojects block.
	{
		var sb strings.Builder
		sb.WriteString("include ")
		for i := 0; i < 90_000; i++ {
			if i > 0 {
				sb.WriteString(", ")
			}
			fmt.Fprintf(&sb, "'p%d'", i)
		}
		out = append(out, gradleProbe{"wide include, a subprojects block", map[string]string{
			"settings.gradle": sb.String() + "\n", "build.gradle": "subprojects { ext.v = '1.0' }\n",
			"p7/build.gradle": "dependencies { implementation \"g:m:$v\" }\n"}, "p7/build.gradle"})
	}
	// P2: one include path as deep as the file allows.
	{
		path := strings.Repeat("a:", 450_000) + "a"
		out = append(out, gradleProbe{"deep include path", map[string]string{
			"settings.gradle": "include '" + path + "'\n", "build.gradle": "dependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	}
	// P3: a large subprojects body run on many projects.
	{
		var set, body strings.Builder
		set.WriteString("include ")
		for i := 0; i < 400; i++ {
			if i > 0 {
				set.WriteString(", ")
			}
			fmt.Fprintf(&set, "'p%d'", i)
		}
		body.WriteString("subprojects {\n")
		for i := 0; body.Len() < 900_000; i++ {
			fmt.Fprintf(&body, " ext.v%d = '1.%d'\n", i, i)
		}
		body.WriteString("}\n")
		out = append(out, gradleProbe{"a 900 KB subprojects block over 400 projects", map[string]string{
			"settings.gradle": set.String() + "\n", "build.gradle": body.String(),
			"p1/build.gradle": "dependencies { implementation \"g:m:$v1\" }\n"}, "p1/build.gradle"})
	}
	// P4: applied scripts that each apply the next twice, to the depth.
	{
		files := map[string]string{"settings.gradle": "\n"}
		filler := strings.Repeat("ext.x = '1'\n", 8_000)
		for d := 0; d < gradleApplyDepth+2; d++ {
			files[fmt.Sprintf("s%d.gradle", d)] = filler + fmt.Sprintf("apply from: 's%d.gradle'\napply from: 's%d.gradle'\n", d+1, d+1)
		}
		files["build.gradle"] = "apply from: 's0.gradle'\ndependencies { implementation \"g:m:$x\" }\n"
		out = append(out, gradleProbe{"apply-from fan-out", files, "build.gradle"})
	}
	// P5: a value doubled at every line.
	{
		var sb strings.Builder
		sb.WriteString("ext.v0 = 'abcdefgh'\n")
		for i := 1; i < 30_000; i++ {
			fmt.Fprintf(&sb, "ext.v%d = v%d + v%d\n", i, i-1, i-1)
		}
		sb.WriteString("dependencies { implementation \"g:m:$v29999\" }\n")
		out = append(out, gradleProbe{"doubling values", map[string]string{"settings.gradle": "\n", "build.gradle": sb.String()}, "build.gradle"})
	}
	// P6: a settings loop over a long list whose body is long.
	{
		var list, inc strings.Builder
		list.WriteString("[")
		for i := 0; i < 20_000; i++ {
			if i > 0 {
				list.WriteString(", ")
			}
			fmt.Fprintf(&list, "'x%d'", i)
		}
		list.WriteString("].each {\n include ")
		for i := 0; inc.Len() < 600_000; i++ {
			if i > 0 {
				inc.WriteString(", ")
			}
			fmt.Fprintf(&inc, "'q%d'", i)
		}
		out = append(out, gradleProbe{"a settings loop with a long body", map[string]string{
			"settings.gradle": list.String() + inc.String() + "\n}\n", "build.gradle": "dependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	}
	// P7: a settings hook over many projects.
	{
		var set strings.Builder
		set.WriteString("include ")
		for i := 0; i < 2_000; i++ {
			if i > 0 {
				set.WriteString(", ")
			}
			fmt.Fprintf(&set, "'p%d'", i)
		}
		set.WriteString("\ngradle.allprojects {\n")
		for i := 0; set.Len() < 900_000; i++ {
			fmt.Fprintf(&set, " ext.h%d = '%d'\n", i, i)
		}
		set.WriteString("}\n")
		out = append(out, gradleProbe{"a settings hook over 2,000 projects", map[string]string{
			"settings.gradle": set.String(), "build.gradle": "dependencies { implementation \"g:m:$h1\" }\n"}, "build.gradle"})
	}
	// P8: many lookups from deep in the project tree.
	{
		path := strings.TrimSuffix(strings.Repeat("a:", 400), ":")
		dir := strings.ReplaceAll(path, ":", "/")
		var deps strings.Builder
		deps.WriteString("dependencies {\n")
		for i := 0; deps.Len() < 900_000; i++ {
			fmt.Fprintf(&deps, " implementation \"g:m%d:$v\"\n", i)
		}
		deps.WriteString("}\n")
		out = append(out, gradleProbe{"lookups 400 projects deep", map[string]string{
			"settings.gradle": "include '" + path + "'\n", "build.gradle": "ext.v = '1.0'\n", dir + "/build.gradle": deps.String()}, dir + "/build.gradle"})
	}
	// P9, summary/76 (review 12d): a 62 KB settings file that took 2142 MB
	// in the stopped include parser: includes of long nested paths, many
	// of them sharing their first elements.
	{
		var sb strings.Builder
		for i := 0; sb.Len() < 62_000; i++ {
			fmt.Fprintf(&sb, "include 'a:b:c:d:e:f:g:h:i:j:k:l:m:n:o:p:q:r:s:t%d'\n", i)
		}
		out = append(out, gradleProbe{"the 62 KB settings file of summary/76", map[string]string{
			"settings.gradle": sb.String(), "build.gradle": "dependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	}
	// P10, summary/76 (review 12d): 4,000 names in a 94 KB script applied
	// in a block over 800 projects (63 s in the stopped patch).
	{
		var set, script strings.Builder
		set.WriteString("include ")
		for i := 0; i < 800; i++ {
			if i > 0 {
				set.WriteString(", ")
			}
			fmt.Fprintf(&set, "'p%d'", i)
		}
		for i := 0; i < 4_000; i++ {
			fmt.Fprintf(&script, "ext.name%d = '%d'\n", i, i)
		}
		out = append(out, gradleProbe{"4,000 names x 800 block-applied scripts", map[string]string{
			"settings.gradle": set.String() + "\n", "v.gradle": script.String(),
			"build.gradle":    "subprojects { apply from: \"$rootDir/v.gradle\" }\n",
			"p5/build.gradle": "dependencies { implementation \"g:m:$name7\" }\n"}, "p5/build.gradle"})
	}
	// Review 46's probes: a statement that makes names unknown on every
	// project, run inside a subprojects block over 30,000 projects (H2:
	// 290 KB took 4 min 38 s uncharged), and deep nesting.
	{
		var inc strings.Builder
		inc.WriteString("include ")
		for i := 0; i < 30_000; i++ {
			if i > 0 {
				inc.WriteString(", ")
			}
			fmt.Fprintf(&inc, "'p%d'", i)
		}
		out = append(out, gradleProbe{"review 46 B1: an ext write over 30,000 projects x 40", map[string]string{
			"settings.gradle": inc.String() + "\n", "build.gradle": "subprojects {\n" + strings.Repeat(" project(':p1').ext.v = 1\n", 40) + "}\n",
			"p7/build.gradle": "dependencies { implementation \"g:m:$v\" }\n"}, "p7/build.gradle"})
		out = append(out, gradleProbe{"review 46 B1b: an unknown receiver's ext over 30,000 projects x 40", map[string]string{
			"settings.gradle": inc.String() + "\n", "build.gradle": "subprojects {\n" + strings.Repeat(" foo.ext.v = 1\n", 40) + "}\n",
			"p7/build.gradle": "dependencies { implementation \"g:m:$v\" }\n"}, "p7/build.gradle"})
		out = append(out, gradleProbe{"review 46 B2: apply on an unknown receiver over 30,000 projects x 40", map[string]string{
			"settings.gradle": inc.String() + "\n", "build.gradle": "subprojects {\n" + strings.Repeat(" foo.apply plugin: 'x'\n", 40) + "}\n",
			"p7/build.gradle": "dependencies { implementation \"g:m:$v\" }\n"}, "p7/build.gradle"})
	}
	// Review 47, I1: one subprojects block's dependencies over 90,000
	// projects (800 KB took 4 min 6 s: each declaration's projects were a
	// list searched for every project), without and with lock state.
	for _, lock := range []bool{false, true} {
		var inc, body strings.Builder
		inc.WriteString("include ")
		for i := 0; i < 90_000; i++ {
			if i > 0 {
				inc.WriteString(", ")
			}
			fmt.Fprintf(&inc, "'p%d'", i)
		}
		if lock {
			body.WriteString("allprojects { dependencyLocking { lockAllConfigurations() } }\n")
		}
		body.WriteString("subprojects {\n apply plugin: 'java'\n dependencies {\n")
		for i := 0; i < 40; i++ {
			fmt.Fprintf(&body, "  implementation 'g:a%d:1.0'\n", i)
		}
		body.WriteString(" }\n}\n")
		out = append(out, gradleProbe{fmt.Sprintf("review 47 I1: a subprojects block's 40 dependencies over 90,000 projects, locking %t", lock), map[string]string{
			"settings.gradle": inc.String() + "\n", "build.gradle": body.String(),
			"p7/build.gradle": "dependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	}
	// Review 47's write scan (gradle_writes.go) over hostile shapes: one
	// statement of chained assignments, a long run of compound writes to
	// distinct names, a long closure parameter list before every arrow,
	// and nested brackets.
	out = append(out, gradleProbe{"review 47: the write scan, one chain of 150,000 assignments", map[string]string{
		"settings.gradle": "\n", "build.gradle": "ext.v = '1'\n" + strings.Repeat("v = ", 150_000) + "'2'\ndependencies { implementation \"g:m:$v\" }\n"}, "build.gradle"})
	{
		var sb strings.Builder
		for i := 0; i < 60_000; i++ {
			fmt.Fprintf(&sb, "n%d += 1\n", i)
		}
		out = append(out, gradleProbe{"review 47: the write scan, 60,000 compound writes", map[string]string{
			"settings.gradle": "\n", "build.gradle": sb.String() + "dependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	}
	out = append(out, gradleProbe{"review 47: the write scan, arrows after a long parameter list", map[string]string{
		"settings.gradle": "\n", "build.gradle": "x { " + strings.Repeat("a, ", 100_000) + "b -> " + strings.Repeat("c -> ", 50_000) + "v = 1 }\ndependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	out = append(out, gradleProbe{"review 47: the write scan, nested brackets", map[string]string{
		"settings.gradle": "\n", "build.gradle": "v = " + strings.Repeat("([", 150_000) + strings.Repeat("])", 150_000) + "\ndependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
	// Review 48: B1, a chain of mutating calls (each call's receiver was
	// the whole chain before it: 960 KB took 59.7 s, the add chain 166.6
	// s); B2, one alias of a long chain written through many times (51.3
	// s); B3, one included build named many times, with many directories
	// (50,000 times: 8 min 38 s).
	{
		dep := "\ndependencies { implementation 'g:m:1.0' }\n"
		out = append(out, gradleProbe{"review 48 B1: a put chain x80,000", map[string]string{"settings.gradle": "\n",
			"build.gradle": "apply plugin: 'java'\next.m = [:]\nm" + strings.Repeat(".put('a', 1)", 80_000) + dep}, "build.gradle"})
		out = append(out, gradleProbe{"review 48 B1: an add chain x140,000", map[string]string{"settings.gradle": "\n",
			"build.gradle": "apply plugin: 'java'\ndef l = []\nl" + strings.Repeat(".add(1)", 140_000) + dep}, "build.gradle"})
		out = append(out, gradleProbe{"review 48 B2: an alias of 100,000 parts, written x90,000", map[string]string{"settings.gradle": "\n",
			"build.gradle": "apply plugin: 'java'\ndef x = " + strings.Repeat("a.", 100_000) + "a\n" + strings.Repeat("x.y = 1\n", 90_000) + dep}, "build.gradle"})
		files := map[string]string{"settings.gradle": strings.Repeat("includeBuild('bl')\n", 50_000), "build.gradle": "apply plugin: 'java'" + dep}
		for i := 0; i < 200; i++ {
			files[fmt.Sprintf("bl/d%d/src/main/groovy/p%d.gradle", i, i)] = ""
		}
		out = append(out, gradleProbe{"review 48 B3: includeBuild x50,000 of 200 directories", files, "build.gradle"})
	}
	// Review 49: a line of delegated variables (each scanned to the end
	// of the line: 960 KB took 20.8 s).
	out = append(out, gradleProbe{"review 49: var a x160,000 on one line", map[string]string{"settings.gradle.kts": "\n",
		"build.gradle.kts": strings.Repeat("var a ", 160_000) + "\ndependencies { implementation(\"g:m:1.0\") }\n"}, "build.gradle.kts"})
	out = append(out, gradleProbe{"review 49: var a: T x110,000 on one line", map[string]string{"settings.gradle.kts": "\n",
		"build.gradle.kts": strings.Repeat("var a: T ", 110_000) + "\ndependencies { implementation(\"g:m:1.0\") }\n"}, "build.gradle.kts"})
	// Review 51, B7-B9: chains of links whose targets are padded with "."
	// and empty names (each one cost an uncharged lstat in gr6's walk).
	{
		jd := "apply plugin: 'java'\n"
		chain := func(files map[string]string, prefix string, n int, pad, last string) {
			for i := 0; i < n; i++ {
				target := fmt.Sprintf("%s%d", prefix, i+1)
				if i == n-1 {
					target = last
				}
				files[gradleProbeLink+fmt.Sprintf("%s%d", prefix, i)] = pad + target
			}
		}
		b7 := map[string]string{"settings.gradle": "\n", "v.gradle": "ext.v = '2.0'\n",
			"build.gradle": jd + strings.Repeat("apply from: 'k0'\n", 50_000) + "dependencies { implementation \"g:m:$v\" }\n"}
		chain(b7, "k", 31, strings.Repeat("./", 500), "v.gradle")
		out = append(out, gradleProbe{"review 51 B7: apply from x50,000 of a 31-link chain, 500 './' a target", b7, "build.gradle"})
		b8 := map[string]string{"settings.gradle": "\n", "v.gradle": "ext.v = '2.0'\n",
			"build.gradle": jd + strings.Repeat("apply from: 'e0'\n", 10_000) + "dependencies { implementation \"g:m:$v\" }\n"}
		chain(b8, "e", 31, "."+strings.Repeat("/", 1000), "v.gradle")
		out = append(out, gradleProbe{"review 51 B8: apply from x10,000 of a 31-link chain, 1,000 empty names a target", b8, "build.gradle"})
		b9 := map[string]string{"build.gradle": "", "p.properties": "v=2.0\n"}
		chain(b9, "c", 31, strings.Repeat("./", 500), "p.properties")
		delete(b9, gradleProbeLink+"c0")
		var inc strings.Builder
		for i := 0; i < 3000; i++ {
			fmt.Fprintf(&inc, "include 'p%d'\n", i)
			b9[fmt.Sprintf("p%d/build.gradle", i)] = jd + "dependencies { implementation \"g:m:$v\" }\n"
			b9[gradleProbeLink+fmt.Sprintf("p%d/gradle.properties", i)] = strings.Repeat("./", 500) + "../c1"
		}
		b9["settings.gradle"] = inc.String()
		out = append(out, gradleProbe{"review 51 B9: 3,000 projects, each gradle.properties a padded 31-link chain", b9, "p7/build.gradle"})
		// Review 50's B6: every project directory a link into a tree 200
		// deep (os.Root resolves the link's target name by name; the
		// directory roots kept open spare doing it again).
		b6 := map[string]string{"build.gradle": ""}
		deep := strings.Repeat("d/", 200)
		var inc6 strings.Builder
		for i := 0; i < 3000; i++ {
			fmt.Fprintf(&inc6, "include 'p%d'\n", i)
			b6[gradleProbeLink+fmt.Sprintf("p%d", i)] = fmt.Sprintf("%se%d", deep, i)
			b6[fmt.Sprintf("%se%d/build.gradle", deep, i)] = jd + "dependencies { implementation 'g:m:1.0' }\n"
		}
		b6["settings.gradle"] = inc6.String()
		out = append(out, gradleProbe{"review 50 B6: 3,000 project directories, each a link into a tree 200 deep", b6, deep + "e7/build.gradle"})
		// Review 52, F3: projects deep in their own directory chains
		// (every directory on the way was kept and pushed the projects'
		// own out of the bound), and each reached through a 7-link chain.
		for _, depth := range []int{30, 120} {
			files := map[string]string{"build.gradle": ""}
			var inc strings.Builder
			for i := 0; i < gradleProbeDirMax/depth-50; i++ {
				d := fmt.Sprintf("q%d/", i) + strings.Repeat("d/", depth-1)
				fmt.Fprintf(&inc, "include 'p%d'\nproject(':p%d').projectDir = file('%s')\n", i, i, strings.TrimSuffix(d, "/"))
				// Every project's build file and properties are there to be
				// found; only the one read has a body (the probe stays under
				// 1 MiB at 120 deep).
				files[d+"build.gradle"], files[d+"gradle.properties"] = "", ""
				if i == 7 {
					files[d+"build.gradle"] = jd + "dependencies { implementation \"g:m:$v\" }\n"
					files[d+"gradle.properties"] = "v=2.0\n"
				}
			}
			files["settings.gradle"] = inc.String()
			out = append(out, gradleProbe{fmt.Sprintf("review 52 D: %d projects, each %d directories deep", gradleProbeDirMax/depth-50, depth), files, "q7/" + strings.Repeat("d/", depth-1) + "build.gradle"})
		}
		d3 := map[string]string{"build.gradle": ""}
		var inc3 strings.Builder
		for i := 0; i < gradleProbeDirMax/30-50; i++ {
			d := fmt.Sprintf("q%d/", i) + strings.Repeat("d/", 29)
			for j := 0; j < 7; j++ {
				target := fmt.Sprintf("l%d_%d", i, j+1)
				if j == 6 {
					target = strings.TrimSuffix(d, "/")
				}
				d3[gradleProbeLink+fmt.Sprintf("l%d_%d", i, j)] = target
			}
			fmt.Fprintf(&inc3, "include 'p%d'\nproject(':p%d').projectDir = file('l%d_0')\n", i, i, i)
			d3[d+"build.gradle"] = jd + "dependencies { implementation \"g:m:$v\" }\n"
			d3[d+"gradle.properties"] = "v=2.0\n"
		}
		d3["settings.gradle"] = inc3.String()
		out = append(out, gradleProbe{fmt.Sprintf("review 52 D3: %d projects, each a 7-link chain into its own 30-deep directory", gradleProbeDirMax/30-50), d3, "q7/" + strings.Repeat("d/", 29) + "build.gradle"})
	}
	// Review 53, H1: 26 chains up to 400 deep (gradleProbeDeep), a build
	// file at each leaf, all read through one walk (as the collector reads a
	// clone): the walk up from each build file to its build asks every
	// directory above it.
	{
		files := map[string]string{"settings.gradle": "rootProject.name = 'x'\n", "build.gradle": ""}
		var last string
		for i := 0; i < 26; i++ {
			last = fmt.Sprintf("q%d/", i) + gradleProbeDeep + "build.gradle"
			files[last] = "dependencies { implementation 'g:m:1.0' }\n"
			files[gradleProbeAlsoRead+last] = ""
		}
		out = append(out, gradleProbe{"review 53 H1: the walk up from 26 build files up to 400 deep", files, last})
	}
	// Review 53, L1: 120 projects, each build file a link whose target
	// makes os.Root walk a chain up to 400 deep from the clone's root again
	// at each ".." (7 pairs: os.Root's 8 restarts with the target's own).
	{
		chain := gradleProbeDeep + "c"
		files := map[string]string{"build.gradle": "", chain + "/x/keep": "",
			chain + "/build.gradle": "apply plugin: 'java'\ndependencies { implementation 'g:m:1.0' }\n", gradleProbeLink + "L": chain}
		target := "../L/" + strings.Repeat("x/../", 7) + "build.gradle"
		var inc strings.Builder
		for i := 0; i < 120; i++ {
			fmt.Fprintf(&inc, "include 'p%d'\n", i)
			files[gradleProbeLink+fmt.Sprintf("p%d/build.gradle", i)] = target
		}
		files["settings.gradle"] = inc.String()
		out = append(out, gradleProbe{"review 53 L1: 120 build files, each a link re-walked 8 times up to 400 deep", files, "p1/build.gradle"})
	}
	// Review 54, F5: buildSrc a link whose resolution restarts 8 times
	// over a 120-deep chain, buildSrc/src holding 3,000 directories: the
	// catalogue's walk of buildSrc/src resolved the link again for every
	// directory it listed.
	{
		deep, up := strings.Repeat("d/", 120), strings.Repeat("../", 120)
		files := map[string]string{"settings.gradle": "\n", "build.gradle": "apply plugin: 'java'\ndependencies { implementation 'g:m:2.0' }\n"}
		for i := 0; i < 3000; i++ {
			files[deep+fmt.Sprintf("bs/src/p%d/keep", i)] = ""
		}
		for i := 1; i < 7; i++ {
			files[gradleProbeLink+fmt.Sprintf("l%d", i)] = deep + up + fmt.Sprintf("l%d", i+1)
		}
		files[gradleProbeLink+"l7"] = deep + up + deep + "bs"
		files[gradleProbeLink+"buildSrc"] = deep + up + "l1"
		out = append(out, gradleProbe{"review 54 F5: buildSrc an 8-restart link chain over 120 deep, 3,000 directories in buildSrc/src", files, "build.gradle"})
	}
	// Review 55: buildSrc one link to a directory up to 400 deep
	// (gradleProbeDeep), buildSrc/src holding 1,150 directories each 40
	// deep (400 + 2 + 1,150 x 41 = 47,552 directories at 400, under gradleProbeDirMax): the walk
	// of buildSrc/src was charged as one directory deep (76.8 s real at 380
	// deep and 1,200 directories, 11.5 s charged).
	{
		files := map[string]string{"settings.gradle": "\n", "build.gradle": "apply plugin: 'java'\ndependencies { implementation 'g:m:2.0' }\n",
			gradleProbeLink + "buildSrc": gradleProbeDeep + "bs"}
		tail := strings.Repeat("e/", 40)
		for i := 0; i < 1150; i++ {
			files[gradleProbeDeep+fmt.Sprintf("bs/src/p%d/", i)+tail+"keep"] = ""
		}
		out = append(out, gradleProbe{"review 55: buildSrc one link to a directory up to 400 deep, 1,150 directories 40 deep below it", files, "build.gradle"})
	}
	// Whole-chunk review round 3, G3-F7: 30,000 nested blocks, each with a
	// local, and 20,000 lookups at the bottom. Each lookup looks in every
	// scope (findLocal), 1.2e9 in all, which only findLocal's charge counts:
	// the build must be refused by the work bound (gradleProbeMustRefuse),
	// and was read whole in 16.9 s without the charge.
	// zz is declared at the top, outside every block: each lookup walks
	// every scope to find it, and only the charge stops the build (from
	// 0.29.315 a name no scope holds is answered without the walk:
	// gEval.localNames; the second probe is that shape, read whole).
	for _, top := range []string{"def zz = 1\n", ""} {
		var sb strings.Builder
		sb.WriteString("plugins { id 'java' }\n" + top)
		for i := 0; i < gradleNestedLocals; i++ {
			fmt.Fprintf(&sb, "if (true) {\ndef a%d = 1\n", i)
		}
		for i := 0; i < gradleNestedLookups; i++ {
			sb.WriteString("y = zz\n")
		}
		sb.WriteString("dependencies {\n  implementation \"g:x:${a0}\"\n}\n")
		for i := 0; i < gradleNestedLocals; i++ {
			sb.WriteString("}\n")
		}
		name := gradleNestedLocalsProbe
		if top == "" {
			name = "review r3 G3-F7, 0.29.315: 30,000 nested blocks each with a local, 20,000 lookups of a name no scope holds"
		}
		out = append(out, gradleProbe{name, map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "build.gradle": sb.String()}, "build.gradle"})
	}
	// Whole-chunk review round 4, G4-2: 12,000 nested blocks, each with a
	// local, and 12,000 afterEvaluate closures at the bottom (541 KB). Each
	// closure kept a copy of every scope in reach (0.29.311: 10,388 MiB of
	// heap); it keeps the scopes and one number now (gLocals.cut).
	{
		var sb strings.Builder
		sb.WriteString("plugins { id 'java' }\n")
		for i := 0; i < gradleDeferredScopes; i++ {
			fmt.Fprintf(&sb, "if (true) {\ndef a%d = 1\n", i)
		}
		for i := 0; i < gradleDeferredScopes; i++ {
			sb.WriteString("afterEvaluate {}\n")
		}
		sb.WriteString("dependencies {\n  implementation \"g:x:${a0}\"\n}\n")
		for i := 0; i < gradleDeferredScopes; i++ {
			sb.WriteString("}\n")
		}
		out = append(out, gradleProbe{"review r4 G4-2: 12,000 nested blocks each with a local, 12,000 afterEvaluate below",
			map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "build.gradle": sb.String()}, "build.gradle"})
	}
	out = append(out, gradleRound6Probes()...)
	for _, depth := range []int{2_000} {
		out = append(out, gradleProbe{fmt.Sprintf("review 46 B3: nested allprojects, depth %d", depth), map[string]string{
			"settings.gradle": "\n", "build.gradle": strings.Repeat("allprojects {\n", depth) + "ext.v = '1.0'\n" + strings.Repeat("}\n", depth) + "dependencies { implementation \"g:m:$v\" }\n"}, "build.gradle"})
		out = append(out, gradleProbe{fmt.Sprintf("review 46 B4: nested settings if, depth %d", depth), map[string]string{
			"settings.gradle": strings.Repeat("if (true) {\n", depth) + "include 'a'\n" + strings.Repeat("}\n", depth), "build.gradle": "dependencies { implementation 'g:m:1.0' }\n"}, "build.gradle"})
		out = append(out, gradleProbe{fmt.Sprintf("review 46 B5: nested project(':'), depth %d", depth), map[string]string{
			"settings.gradle": "\n", "build.gradle": strings.Repeat("project(':') {\n", depth) + "ext.v = '1.0'\n" + strings.Repeat("}\n", depth) + "dependencies { implementation \"g:m:$v\" }\n"}, "build.gradle"})
	}
	return out
}

// gradleRound6Probes are the whole-chunk review round 6's shapes (standing
// rule 1: every new scan is computed once and charged, and has a hostile
// shape here). The review's: G6-3, catalogues the settings create beside a
// large default file, its name unknown (each read the file again: 4,000 x
// 100,000 took 74.8 s); G6-4, bundles naming every library (every alias
// normalized again per reference: 20,000 x 10 took 22.5 s); many created
// blocks. That fix's: bodies of loops the reader does not run
// (evBodyMayDeclare); many statements that change a list; names
// interpolated in a coordinate (evInterpolatesUnread); many settings
// blocks of one catalogue's name (finish). Round 7's G7-1 (a loop or a list
// read once per element: 8.2 GB in 0.29.314, whose element reading 0.29.315
// took out): a loop over 6,000 names with 21 declarations, and a list of
// 2,000 coordinates given 2,000 times, both now held.
func gradleRound6Probes() []gradleProbe {
	var out []gradleProbe
	build := func(body string) string { return "plugins { id 'java' }\n" + body }
	{
		var st, tf strings.Builder
		st.WriteString("rootProject.name = 'r'\ndef n = 'deps'\ndependencyResolutionManagement {\n defaultLibrariesExtensionName = n\n versionCatalogs {\n")
		for i := 0; i < 4_000; i++ {
			fmt.Fprintf(&st, "c%d { library('o%d', 'g:o%d:1.0'); library('p%d', 'g:p%d:1.0') }\n", i, i, i, i, i)
		}
		st.WriteString("}}\n")
		tf.WriteString("[versions]\nkotlin = \"1.0\"\n[libraries]\n")
		for j := 0; j < 20_000; j++ {
			fmt.Fprintf(&tf, "lib-number-%d = \"g:l%d:1.0\"\n", j, j)
		}
		out = append(out, gradleProbe{"round 6 G6-3: 4,000 created catalogues beside a default file of 20,000 libraries, its name unknown", map[string]string{
			"settings.gradle": st.String(), "gradle/libs.versions.toml": tf.String(), "build.gradle": build("dependencies { implementation c0.o0 }\n")}, "build.gradle"})
	}
	{
		var st strings.Builder
		st.WriteString("rootProject.name = 'r'\ndependencyResolutionManagement { versionCatalogs { create('c0') {\n")
		for j := 0; j < 5_000; j++ {
			fmt.Fprintf(&st, "library('l%d', 'g:l%d:1.0')\n", j, j)
		}
		for i := 0; i < 20; i++ {
			fmt.Fprintf(&st, "bundle('b%d', [", i)
			for j := 0; j < 5_000; j++ {
				if j > 0 {
					st.WriteString(",")
				}
				fmt.Fprintf(&st, "'l%d'", j)
			}
			st.WriteString("])\n")
		}
		st.WriteString("}}}\n")
		out = append(out, gradleProbe{"round 6 G6-4: 20 bundles each naming 5,000 libraries", map[string]string{
			"settings.gradle": st.String(), "build.gradle": build("dependencies { implementation c0.l0 }\n")}, "build.gradle"})
	}
	{
		var st strings.Builder
		st.WriteString("rootProject.name = 'r'\ndependencyResolutionManagement { versionCatalogs {\n")
		for i := 0; i < 200; i++ {
			fmt.Fprintf(&st, "create('c%d') {\n", i)
			for j := 0; j < 100; j++ {
				fmt.Fprintf(&st, "library('l%d', 'g:l%d:1.0')\n", j, j)
			}
			st.WriteString("bundle('bb', [")
			for j := 0; j < 100; j++ {
				if j > 0 {
					st.WriteString(", ")
				}
				fmt.Fprintf(&st, "'l%d'", j)
			}
			st.WriteString("])\n}\n")
		}
		st.WriteString("}}\n")
		out = append(out, gradleProbe{"round 6: 200 created catalogues of 100 libraries and a bundle each", map[string]string{
			"settings.gradle": st.String(), "build.gradle": build("dependencies { implementation c0.l0 }\n")}, "build.gradle"})
	}
	{
		var st strings.Builder
		st.WriteString("rootProject.name = 'r'\ndependencyResolutionManagement { versionCatalogs {\n")
		for i := 0; i < 3_000; i++ {
			st.WriteString("tools {\n")
			for j := 0; j < 3; j++ {
				fmt.Fprintf(&st, "library('l%d', 'g', 'b%d').versionRef('v%d')\nversion('v%d', '1.%d')\n", j, i, j, j, i)
			}
			st.WriteString("}\n")
		}
		st.WriteString("}}\n")
		out = append(out, gradleProbe{"round 6 G6-2: 3,000 settings blocks of one catalogue's name", map[string]string{
			"settings.gradle": st.String(), "build.gradle": build("dependencies { implementation tools.l0 }\n")}, "build.gradle"})
	}
	settings := "rootProject.name = 'r'\n"
	{
		var sb strings.Builder
		sb.WriteString("dependencies {\n[")
		for i := 0; i < 6_000; i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "'a%d'", i)
		}
		sb.WriteString("].each {\n")
		for j := 0; j < 21; j++ {
			fmt.Fprintf(&sb, "implementation \"g%d:$it:1\"\n", j)
		}
		sb.WriteString("}\n}\n")
		out = append(out, gradleProbe{"round 7 G7-1: a loop over 6,000 names, 21 declarations in its body", map[string]string{
			"settings.gradle": settings, "build.gradle": build(sb.String())}, "build.gradle"})
	}
	out = append(out, gradleProbe{"round 7 G7-1: a list of 2,000 coordinates given 2,000 times", map[string]string{
		"settings.gradle": settings, "build.gradle": build(gradleListGivenManyTimes(2_000, 2_000))}, "build.gradle"})
	{
		var sb strings.Builder
		sb.WriteString("dependencies {\n")
		for i := 0; i < 700; i++ {
			sb.WriteString("names.each {\n" + strings.Repeat("implementation project(':a')\n", 40) + "}\n")
		}
		sb.WriteString("}\n")
		out = append(out, gradleProbe{"round 6 G6-1: 700 loops the reader does not run, each 40 project declarations", map[string]string{
			"settings.gradle": settings, "build.gradle": build(sb.String())}, "build.gradle"})
	}
	{
		var sb strings.Builder
		for i := 0; i < 60_000; i++ {
			fmt.Fprintf(&sb, "d%d << 1\n", i)
		}
		sb.WriteString("def deps = ['g:a:1']\ndependencies { implementation deps }\n")
		out = append(out, gradleProbe{"round 6 G6-6: 60,000 statements that change a list", map[string]string{
			"settings.gradle": settings, "build.gradle": build(sb.String())}, "build.gradle"})
	}
	{
		var sb strings.Builder
		for i := 0; i < gradleNestedLocals/10; i++ {
			fmt.Fprintf(&sb, "if (true) {\ndef a%d = 1\n", i)
		}
		sb.WriteString("dependencies {\n")
		for i := 0; i < 800; i++ {
			sb.WriteString("implementation \"g:")
			for j := 0; j < 100; j++ {
				fmt.Fprintf(&sb, "${z%d}", j)
			}
			sb.WriteString(":1\"\n")
		}
		sb.WriteString("}\n" + strings.Repeat("}\n", gradleNestedLocals/10))
		out = append(out, gradleProbe{"round 6: 80,000 names interpolated in coordinates under 3,000 nested locals", map[string]string{
			"settings.gradle": settings, "build.gradle": build(sb.String())}, "build.gradle"})
	}
	return out
}

// The nested-locals probe (G3-F7): its shape, and its name.
const (
	gradleNestedLocals      = 30_000
	gradleNestedLookups     = 20_000
	gradleNestedLocalsProbe = "review r3 G3-F7: 30,000 nested blocks each with a local, 20,000 lookups below"
	// gradleDeferredScopes is the depth and the closures of the G4-2
	// probe (the review's shape).
	gradleDeferredScopes = 12_000
)

// gradleProbeHeld are the probes whose answer is the file not read (a list
// given to a configuration, a loop that can declare: 0.29.315), within the
// bounds like any other.
var gradleProbeHeld = map[string]bool{
	"round 7 G7-1: a loop over 6,000 names, 21 declarations in its body": true,
	"round 7 G7-1: a list of 2,000 coordinates given 2,000 times":        true,
	"round 6 G6-6: 60,000 statements that change a list":                 true,
}

// gradleProbeMustRefuse are the probes whose work only a charge pins: one
// read whole is a charge missing (not a fast reader), and fails.
var gradleProbeMustRefuse = map[string]bool{gradleNestedLocalsProbe: true}

// gradleProbeLink marks a probe's entry that is a symbolic link: the rest
// of the key is its path, the value its target.
const gradleProbeLink = "@link:"

// gradleProbeDeep in a probe's path or link target is a chain of "d/"
// directories as deep as the probe's temporary root leaves room for under
// PATH_MAX, at most gradleProbeDeepMax (review 54, F4: a fixed 400 deep
// passed PATH_MAX on a machine whose temporary directory is 214 bytes
// long, and the probe failed on "file name too long" instead of measuring).
const (
	gradleProbeDeep    = "{deep}"
	gradleProbeDeepMax = 400
)

// gradleProbeDeepFor is how deep gradleProbeDeep is under root: the
// longest path naming it must fit PATH_MAX with its terminating NUL.
func gradleProbeDeepFor(p gradleProbe, root string) int {
	longest := 0
	for k, v := range p.files {
		for _, x := range []string{strings.TrimPrefix(strings.TrimPrefix(k, gradleProbeLink), gradleProbeAlsoRead), v} {
			if strings.Contains(x, gradleProbeDeep) {
				longest = max(longest, len(x)-len(gradleProbeDeep))
			}
		}
	}
	return min(gradleProbeDeepMax, (gradleOSPathMax()-1-len(root)-1-longest)/len("d/"))
}

// gradleProbeAlsoRead marks a probe's entry that is no file: the rest of
// the key is a build file read through the same walk before the probe's
// own (the collector reads every build file of a clone through one walk).
const gradleProbeAlsoRead = "@read:"

// gradleProbeDirs counts the directories a probe's tree holds.
func gradleProbeDirs(p gradleProbe) int {
	dirs := map[string]bool{}
	for k := range p.files {
		if strings.HasPrefix(k, gradleProbeAlsoRead) {
			continue
		}
		rel := strings.ReplaceAll(strings.TrimPrefix(k, gradleProbeLink), gradleProbeDeep, strings.Repeat("d/", gradleProbeDeepMax))
		for d := path.Dir(rel); d != "." && d != "/" && !dirs[d]; d = path.Dir(d) {
			dirs[d] = true
		}
	}
	return len(dirs)
}

func runGradleProbe(t *testing.T, p gradleProbe) (took time.Duration, heap uint64, rows int, failure error) {
	t.Helper()
	root := t.TempDir()
	// Sized from the longer of the root as spelled and as resolved: a
	// temporary directory reached through a link (/tmp -> /private/tmp)
	// is longer resolved, and the kernel's lookup of a path through the link
	// must fit PATH_MAX with the link expanded (review 55).
	spelled := root
	if r, err := filepath.EvalSymlinks(root); err == nil && len(r) > len(spelled) {
		spelled = r
	}
	deep := strings.Repeat("d/", gradleProbeDeepFor(p, spelled))
	p.read = strings.ReplaceAll(p.read, gradleProbeDeep, deep)
	var also []string
	for rel, body := range p.files {
		rel, body = strings.ReplaceAll(rel, gradleProbeDeep, deep), strings.ReplaceAll(body, gradleProbeDeep, deep)
		if read, ok := strings.CutPrefix(rel, gradleProbeAlsoRead); ok {
			also = append(also, read)
			continue
		}
		link, isLink := strings.CutPrefix(rel, gradleProbeLink)
		if isLink {
			rel = link
		}
		f := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if isLink {
			if err := os.Symlink(body, f); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(f, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	stop, peak := make(chan struct{}), make(chan uint64)
	go func() {
		var max uint64
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			if m.HeapInuse > max {
				max = m.HeapInuse
			}
			select {
			case <-stop:
				peak <- max
				return
			case <-tick.C:
			}
		}
	}()
	start := time.Now()
	w := NewWalk(root, nil)
	sort.Strings(also)
	for _, r := range also {
		if r != p.read {
			w.Read(filepath.Join(root, filepath.FromSlash(r)), Options{})
		}
	}
	d := w.Read(filepath.Join(root, filepath.FromSlash(p.read)), Options{})
	w.Close()
	took = time.Since(start)
	close(stop)
	max := <-peak
	if d.Failure != nil {
		failure = d.Failure
	}
	if max > base.HeapInuse {
		heap = max - base.HeapInuse
	}
	return took, heap, len(d.Deps), failure
}

// TestTheGradleEvaluatorStaysInsideTheChildsLimits runs every probe. Each
// either reads the build or refuses it whole (errGradleBuildTooCostly); none
// takes more than a quarter of the child's limits. Under the race detector
// the time is not judged and the slowest probes are not run
// (gradleProbesNotRunUnderTheDetector); every probe is run and judged in
// full without it.
func TestTheGradleEvaluatorStaysInsideTheChildsLimits(t *testing.T) {
	probes := gradleBoundProbes()
	// Each start names one probe: a renamed probe must not come back into
	// the detector's run, or leave it, unnoticed.
	for start := range gradleProbesNotRunUnderTheDetector {
		n := 0
		for _, p := range probes {
			if strings.HasPrefix(p.name, start) {
				n++
			}
		}
		if n != 1 {
			t.Errorf("gradleProbesNotRunUnderTheDetector: %q is the start of %d probes' names, want 1", start, n)
		}
	}
	for _, p := range probes {
		if raceEnabled && gradleProbeIsLeftToTheRunWithoutTheDetector(p.name) {
			continue
		}
		size := 0
		for k, b := range p.files {
			if !strings.HasPrefix(k, gradleProbeLink) { // a link's target is no file's bytes
				size += len(b)
			}
		}
		if n := gradleProbeDirs(p); n > gradleProbeDirMax {
			t.Errorf("%s: %d directories; a probe holds at most %d", p.name, n, gradleProbeDirMax)
			continue
		}
		// Each probe in its own test, its tree removed when it ends.
		judgeTime := !raceEnabled
		t.Run(p.name, func(t *testing.T) { gradleJudgeProbe(t, p, size, judgeTime) })
	}
}

// gradleJudgeProbe runs one probe and judges it against the bounds.
// judgeTime is false under the race detector, which runs several times
// slower (race_on_test.go).
func gradleJudgeProbe(t *testing.T, p gradleProbe, size int, judgeTime bool) {
	{
		took, heap, rows, failure := runGradleProbe(t, p)
		refused := failure != nil && errors.Is(failure, errGradleBuildTooCostly)
		t.Logf("%-45s %8d bytes  %10s  peak heap %7.1f MiB  rows %d  refused %t", p.name, size, took.Round(time.Millisecond), float64(heap)/(1<<20), rows, refused)
		if size > 1<<20 {
			t.Errorf("%s: %d bytes; a probe is under 1 MiB", p.name, size)
		}
		// Wall time is not judged under the race detector (it runs several
		// times slower: race_on_test.go); the heap, and that a probe is read
		// or refused whole by the work bound, are.
		if (took > gradleProbeTimeLimit && judgeTime) || heap > gradleProbeHeapLimit {
			t.Errorf("%s: %s and %d MiB; the bound is %s and %d MiB", p.name, took, heap>>20, gradleProbeTimeLimit, gradleProbeHeapLimit>>20)
		}
		held := failure != nil && errors.Is(failure, errGradleDependencyUnread)
		if failure != nil && !errors.Is(failure, errGradleBuildTooCostly) && !(held && gradleProbeHeld[p.name]) {
			t.Errorf("%s: failed with %v", p.name, failure)
		}
		if gradleProbeHeld[p.name] && !held && !refused {
			t.Errorf("%s: read (%d rows, %v); its answer is the file not read", p.name, rows, failure)
		}
		if gradleProbeMustRefuse[p.name] && !refused {
			t.Errorf("%s: read whole (%d rows); its work is past the bound, so a charge is missing", p.name, rows)
		}
	}
}

// Past the work bound the build is not read at all: nothing is taken from
// it, and the file says why (never a part of the build read as the whole).
func TestABuildPastTheWorkBoundIsNotRead(t *testing.T) {
	was := gradleEvalWorkLimit
	gradleEvalWorkLimit = 200
	t.Cleanup(func() { gradleEvalWorkLimit = was })
	root := t.TempDir()
	body := "ext.v = '1.0'\n" + strings.Repeat("ext.w = '2'\n", 100) + "dependencies { implementation \"g:m:$v\" }\n"
	if err := os.WriteFile(filepath.Join(root, "build.gradle"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	d := NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{})
	if d.Failure == nil || !errors.Is(d.Failure, errGradleBuildTooCostly) || len(d.Deps) != 0 {
		t.Errorf("past the bound: failure %v, %d rows; want errGradleBuildTooCostly and none", d.Failure, len(d.Deps))
	}
	gradleEvalWorkLimit = was
	if d := NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{}); d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].Version != "1.0" {
		t.Errorf("within the bound: %v %+v; want g:m 1.0", d.Failure, d.Deps)
	}
}

// Standing rule 1 (whole-chunk review round 6, G6-3, G6-4): the catalogue
// scans the settings' catalogues need are made once and charged to the work
// bound. What a part of the build adds to the work charged is at least the
// number of aliases or references it adds (each is charged when it is
// read: a scan not charged adds nothing), and at most eight times the bytes
// it adds (each charged at most its bytes and one, by at most four scans,
// beside the walk's own tokens: the default file read again for every
// catalogue, or every alias normalized again for every reference, adds far
// more).
func TestTheCatalogueScansAreChargedOnce(t *testing.T) {
	createdMany := func(m, n int) map[string]string {
		var st, tf strings.Builder
		st.WriteString("rootProject.name = 'r'\ndef n = 'deps'\ndependencyResolutionManagement {\n defaultLibrariesExtensionName = n\n versionCatalogs {\n")
		for i := 0; i < m; i++ {
			fmt.Fprintf(&st, "c%d { library('o%d', 'g:o%d:1.0'); library('p%d', 'g:p%d:1.0') }\n", i, i, i, i, i)
		}
		st.WriteString("}}\n")
		tf.WriteString("[libraries]\n")
		for j := 0; j < n; j++ {
			fmt.Fprintf(&tf, "lib-number-%d = \"g:l%d:1.0\"\n", j, j)
		}
		return map[string]string{"settings.gradle": st.String(), "gradle/libs.versions.toml": tf.String(),
			"build.gradle": "plugins { id 'java' }\ndependencies { implementation c0.o0 }\n"}
	}
	bundlesMany := func(m, n int) map[string]string {
		var st strings.Builder
		st.WriteString("rootProject.name = 'r'\ndependencyResolutionManagement { versionCatalogs { create('c0') {\n")
		for j := 0; j < n; j++ {
			fmt.Fprintf(&st, "library('l%d', 'g:l%d:1.0')\n", j, j)
		}
		for i := 0; i < m; i++ {
			fmt.Fprintf(&st, "bundle('b%d', [", i)
			for j := 0; j < n; j++ {
				if j > 0 {
					st.WriteString(",")
				}
				fmt.Fprintf(&st, "'l%d'", j)
			}
			st.WriteString("])\n")
		}
		st.WriteString("}}}\n")
		return map[string]string{"settings.gradle": st.String(), "build.gradle": "plugins { id 'java' }\ndependencies { implementation c0.l0 }\n"}
	}
	work := func(t *testing.T, files map[string]string) (int, int) {
		bytes := 0
		for _, f := range files {
			bytes += len(f)
		}
		root := writeTree(t, files)
		tr := newGradleTree(root, nil)
		defer tr.Close()
		e := tr.evalFor(filepath.Join(root, "build.gradle"))
		if e.over || e.broken != nil {
			t.Fatalf("not read: over %t, broken %v", e.over, e.broken)
		}
		return e.work, bytes
	}
	for _, c := range []struct {
		name       string
		small, big map[string]string
		added      int // the aliases or references big adds
	}{
		// The default file's 2,000 aliases beside 400 catalogues, then
		// 400 more catalogues (each compared with the file once).
		{"G6-3: the default file's aliases", createdMany(400, 0), createdMany(400, 2_000), 2_000},
		{"G6-3: catalogues beside the default file", createdMany(400, 2_000), createdMany(800, 2_000), 800},
		// 20 bundles naming 500 libraries each, then 20 more.
		{"G6-4: bundles' references", bundlesMany(20, 500), bundlesMany(40, 500), 20 * 500},
	} {
		t.Run(c.name, func(t *testing.T) {
			w0, b0 := work(t, c.small)
			w1, b1 := work(t, c.big)
			if w1-w0 < c.added || w1-w0 > 8*(b1-b0) {
				t.Errorf("charged %d more for %d bytes more; want at least the %d added and at most %d", w1-w0, b1-b0, c.added, 8*(b1-b0))
			}
		})
	}
}
