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
// takes more than a quarter of the child's limits.
func TestTheGradleEvaluatorStaysInsideTheChildsLimits(t *testing.T) {
	for _, p := range gradleBoundProbes() {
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
		if failure != nil && !errors.Is(failure, errGradleBuildTooCostly) {
			t.Errorf("%s: failed with %v", p.name, failure)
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
