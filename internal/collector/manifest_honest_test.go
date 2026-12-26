// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/manifest"
)

// The largest honest builds the review built, read by the real child under
// the DEFAULT limits. They are what the defaults are derived from
// (config.DefaultManifestReadCPUSeconds, DefaultManifestReadMemoryMB), and
// what the allowances of 0.29.210 to 0.29.212 refused parts of.

// honestReactor is a Maven reactor of n modules under twenty aggregators,
// whose root inherits from a fetched parent that manages a thousand
// artifacts by property and imports twenty BOMs, and manages its own modules
// by reference; each module declares fifteen dependencies with no version.
func honestReactor(n int) (files map[string]string, src *mapPomSource, managed int) {
	src = &mapPomSource{poms: map[string]*manifest.RemotePom{}, other: manifest.RemoteNotFound}
	parent := &manifest.RemotePom{Group: "org.boot", Artifact: "boot-dependencies", Version: "3.2.0", Properties: map[string]string{}, ServedBy: "repo.example"}
	for i := 0; i < 300; i++ {
		parent.Properties[fmt.Sprintf("lib%d.version", i)] = fmt.Sprintf("%d.0.%d", i%9+1, i)
	}
	for i := 0; i < 1000; i++ {
		parent.Managed = append(parent.Managed, manifest.RemoteManaged{Group: fmt.Sprintf("org.lib%d", i%300), Artifact: fmt.Sprintf("art%d", i), Version: fmt.Sprintf("${lib%d.version}", i%300)})
	}
	for b := 0; b < 20; b++ {
		v := fmt.Sprintf("%d.0.%d", b%9+1, b)
		parent.Managed = append(parent.Managed, manifest.RemoteManaged{Group: fmt.Sprintf("org.bom%d", b), Artifact: "bom", Version: fmt.Sprintf("${lib%d.version}", b), Import: true})
		bom := &manifest.RemotePom{Group: fmt.Sprintf("org.bom%d", b), Artifact: "bom", Version: v, ServedBy: "repo.example"}
		for i := 0; i < 150; i++ {
			bom.Managed = append(bom.Managed, manifest.RemoteManaged{Group: bom.Group, Artifact: fmt.Sprintf("m%d", i), Version: v})
		}
		src.poms[bom.Group+":bom:"+v] = bom
	}
	src.poms["org.boot:boot-dependencies:3.2.0"] = parent

	files = map[string]string{}
	var root strings.Builder
	root.WriteString("<project><parent><groupId>org.boot</groupId><artifactId>boot-dependencies</artifactId><version>3.2.0</version><relativePath/></parent>" +
		"<groupId>com.acme</groupId><artifactId>acme-parent</artifactId><version>4.5.6</version><packaging>pom</packaging><modules>")
	for a := 0; a < 20; a++ {
		fmt.Fprintf(&root, "<module>agg%d</module>", a)
	}
	root.WriteString("</modules><dependencyManagement><dependencies>")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&root, "<dependency><groupId>${project.groupId}</groupId><artifactId>mod%d</artifactId><version>${project.version}</version></dependency>", i)
	}
	root.WriteString("</dependencies></dependencyManagement></project>")
	files["pom.xml"] = root.String()
	for a := 0; a < 20; a++ {
		var agg strings.Builder
		fmt.Fprintf(&agg, "<project><parent><groupId>com.acme</groupId><artifactId>acme-parent</artifactId><version>4.5.6</version></parent><artifactId>agg%d</artifactId><packaging>pom</packaging><modules>", a)
		for i := a; i < n; i += 20 {
			fmt.Fprintf(&agg, "<module>mod%d</module>", i)
		}
		agg.WriteString("</modules></project>")
		files[fmt.Sprintf("agg%d/pom.xml", a)] = agg.String()
	}
	dep := func(g, a string) string {
		return "<dependency><groupId>" + g + "</groupId><artifactId>" + a + "</artifactId></dependency>"
	}
	for i := 0; i < n; i++ {
		var m strings.Builder
		fmt.Fprintf(&m, "<project><parent><groupId>com.acme</groupId><artifactId>agg%d</artifactId><version>4.5.6</version></parent><artifactId>mod%d</artifactId><dependencies>", i%20, i)
		for j := 0; j < 8; j++ {
			k := (i*11 + j*17) % 1000
			m.WriteString(dep(fmt.Sprintf("org.lib%d", k%300), fmt.Sprintf("art%d", k)))
			managed++
		}
		for j := 0; j < 6; j++ {
			m.WriteString(dep(fmt.Sprintf("org.bom%d", (i+j)%20), fmt.Sprintf("m%d", (i*3+j)%150)))
			managed++
		}
		if i > 0 {
			m.WriteString(dep("com.acme", fmt.Sprintf("mod%d", i-1)))
			managed++
		}
		m.WriteString("</dependencies></project>")
		files[fmt.Sprintf("agg%d/mod%d/pom.xml", i%20, i)] = m.String()
	}
	return files, src, managed
}

// honestGradle is n Gradle projects under a root whose subprojects block
// applies one platform, a published pom that imports thirty published
// BOMs; each project declares two dependencies the platform's BOMs manage
// and eight that nothing manages. (Review round 6: under the allowances,
// 1,486 of 3,000 such build files were refused; before them, none. Until
// 0.29.216 the platform and its BOMs were poms of the clone: Gradle takes a
// platform named by coordinates from its repositories, and the reader no
// longer takes a pom of the clone for one.)
func honestGradle(n int) (files map[string]string, src *mapPomSource, managed, unmanaged int) {
	files = map[string]string{
		"settings.gradle": "rootProject.name = 'big'\n",
		"build.gradle":    "subprojects {\n  dependencies {\n    implementation platform('com.acme:platform:1.0')\n  }\n}\n",
	}
	src = &mapPomSource{poms: map[string]*manifest.RemotePom{}, other: manifest.RemoteNotFound}
	platform := &manifest.RemotePom{Group: "com.acme", Artifact: "platform", Version: "1.0", ServedBy: "repo.example"}
	for b := 0; b < 30; b++ {
		platform.Managed = append(platform.Managed, manifest.RemoteManaged{Group: "com.acme", Artifact: fmt.Sprintf("bom%d", b), Version: "1.0", Import: true})
		bom := &manifest.RemotePom{Group: "com.acme", Artifact: fmt.Sprintf("bom%d", b), Version: "1.0", ServedBy: "repo.example"}
		for i := 0; i < 50; i++ {
			bom.Managed = append(bom.Managed, manifest.RemoteManaged{Group: fmt.Sprintf("org.b%d", b), Artifact: fmt.Sprintf("a%d", i), Version: fmt.Sprintf("%d.%d", b, i)})
		}
		src.poms[fmt.Sprintf("com.acme:bom%d:1.0", b)] = bom
	}
	src.poms["com.acme:platform:1.0"] = platform
	for p := 0; p < n; p++ {
		var b strings.Builder
		b.WriteString("dependencies {\n")
		for j := 0; j < 2; j++ {
			fmt.Fprintf(&b, "  implementation 'org.b%d:a%d'\n", (p+j)%30, (p*7+j)%50)
			managed++
		}
		for j := 0; j < 8; j++ {
			fmt.Fprintf(&b, "  implementation 'org.nobody%d:thing%d'\n", j, p)
			unmanaged++
		}
		b.WriteString("}\n")
		files[fmt.Sprintf("p%d/build.gradle", p)] = b.String()
	}
	// The projects are the settings file's (0.29.294: a directory no
	// include names is no project of the build, and Gradle never reads its
	// build file).
	var inc strings.Builder
	for p := 0; p < n; p++ {
		fmt.Fprintf(&inc, "include 'p%d'\n", p)
	}
	files["settings.gradle"] += inc.String()
	return files, src, managed, unmanaged
}

func TestTheLargestHonestBuildsAreFarInsideTheDefaultLimits(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	defaults := ManifestLimits{}.effective()
	// reference is what honestCPUReference costs on this machine, measured
	// just before each build is read (not under the race detector, where
	// nothing here is judged).
	reference := func() time.Duration {
		t.Helper()
		if manifestRaceEnabled {
			return 0
		}
		ref := honestReferenceCPU()
		if ref <= 0 {
			t.Fatal("this process's CPU time could not be read, so the reference work could not be measured")
		}
		return ref
	}
	check := func(name string, run *manifestRun, took, ref time.Duration) {
		t.Helper()
		// On a pass these figures are the only record of how near the line
		// the run was: the CI step runs this test with -v so that they are
		// in its log (a failure prints them through t.Errorf below).
		measured := "not measured under the race detector"
		if ref > 0 {
			measured = fmt.Sprintf("%s of CPU here, %s where the margins are kept; the child's CPU in those terms: %s, against a line of %s (a %dth of the default limit, %s)",
				ref.Round(time.Millisecond), honestCPUReferenceCost,
				honestScaledCPU(run.cpu, ref).Round(time.Millisecond), (defaults.CPU / honestCPUMargin).Round(time.Millisecond), honestCPUMargin, defaults.CPU)
		}
		t.Logf("%s: %d manifests, %d declarations; the child used %s of CPU and at most %d MiB of heap, in %s by the clock; the reference work: %s",
			name, run.decl.Found, len(run.decl.Deps), run.cpu.Round(time.Millisecond), run.heapPeak>>20, took.Round(time.Millisecond), measured)
		if len(run.decl.Failed) != 0 || run.decl.Found != run.decl.Parsed {
			t.Errorf("%s: %d of %d manifests were not read: %+v", name, len(run.decl.Failed), run.decl.Found, run.decl.Failed[:min(3, len(run.decl.Failed))])
		}
		// The margins the defaults are derived with. (Not under the race
		// detector, whose slowdown is several times and not the build's.)
		if manifestRaceEnabled {
			return
		}
		// The CPU margin is judged in the terms of the machine the margins
		// are kept on (honestCPUReferenceCost): this machine's CPU time,
		// scaled by how much longer or shorter the same reference work
		// took here than there, so that a slower runner does not read as
		// a dearer reader.
		if scaled := honestScaledCPU(run.cpu, ref); scaled*honestCPUMargin > defaults.CPU {
			t.Errorf("%s used %s of CPU time here, %s in the terms of the machine the margins are kept on (the reference work took %s here and %s there): more than a %dth of the default limit (%s)",
				name, run.cpu, scaled.Round(time.Millisecond), ref.Round(time.Millisecond), honestCPUReferenceCost, honestCPUMargin, defaults.CPU)
		}
		if run.heapPeak*honestHeapMargin > defaults.HeapBytes {
			t.Errorf("%s held %d MiB: more than a %dth of the default limit (%d MiB)", name, run.heapPeak>>20, honestHeapMargin, defaults.HeapBytes>>20)
		}
	}

	files, src, wantManaged := honestReactor(2000)
	dir := writeClone(t, files)
	ref := reference()
	began := time.Now()
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassDeclarations}, Dir: dir, RemotePomLimit: maxRemotePomCoordinates}, ManifestLimits{}, src, quiet)
	if err != nil {
		t.Fatalf("the reactor: %v", err)
	}
	check("a Maven reactor of 2,000 modules", run, time.Since(began), ref)
	got := 0
	for _, d := range run.decl.Deps {
		if d.VersionSource == manifest.SourceManaged && d.Version != "" {
			got++
		}
	}
	if got != wantManaged || len(run.decl.NotWhole) != 0 || run.decl.RemoteNotAsked != 0 {
		t.Errorf("the reactor: %d dependencies took a managed version, want %d; %d trees not whole; %d poms not asked for", got, wantManaged, len(run.decl.NotWhole), run.decl.RemoteNotAsked)
	}
	// What an honest build asks repositories for is far inside the limit on
	// that too.
	if len(src.asked)*honestRequestMargin > maxRemotePomCoordinates {
		t.Errorf("the reactor asked for %d poms: more than a %dth of the %d one analysis may ask for", len(src.asked), honestRequestMargin, maxRemotePomCoordinates)
	}
	t.Logf("the reactor asked for %d poms", len(src.asked))

	gfiles, gsrc, gManaged, gUnmanaged := honestGradle(3000)
	dir = writeClone(t, gfiles)
	ref = reference()
	began = time.Now()
	run, err = runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassDeclarations}, Dir: dir, RemotePomLimit: maxRemotePomCoordinates}, ManifestLimits{}, gsrc, quiet)
	if err != nil {
		t.Fatalf("the Gradle build: %v", err)
	}
	check("a Gradle build of 3,000 projects", run, time.Since(began), ref)
	with, without := 0, 0
	for _, d := range run.decl.Deps {
		if d.Manager != "maven" || strings.HasPrefix(d.ManifestPath, "platform/") || d.ManifestPath == "build.gradle" {
			continue
		}
		if d.Version != "" {
			with++
		} else {
			without++
		}
	}
	if with != gManaged || without != gUnmanaged {
		t.Errorf("the Gradle build: %d dependencies have a version and %d have none; want %d and %d", with, without, gManaged, gUnmanaged)
	}
	if defaults.CPU != config.DefaultManifestReadCPUSeconds*time.Second {
		t.Errorf("the defaults in force are %+v", defaults)
	}
}

// The margins: an honest build of the largest size measured uses no more
// than a fiftieth of the default CPU limit, a tenth of the default memory
// limit and a tenth of the limit on poms asked for. The CPU margin is in the
// terms of the machine the margins are kept on (honestCPUReferenceCost).
const (
	honestCPUMargin     = 50
	honestHeapMargin    = 10
	honestRequestMargin = 10
)

// honestCPUReferenceCost is what honestCPUReference costs, in CPU time, on
// the machine the CPU margin is kept on: an Apple M-series machine (an M5
// Max) on which 0.29.213's two honest builds cost what
// config.DefaultManifestReadCPUSeconds' comment records for the machine the
// default was measured on (Maven 0.51 to 0.63 s and Gradle 0.75 to 0.93 s,
// three runs each, against 0.5 and 0.7 s). The value is the median of the
// twenty measurements honestReferenceCPU made in ten runs of this test
// there (2026-12-20, with other work on the machine; they ranged from 341
// to 479 ms).
//
// Why a reference at all (worklist §16.29): until 0.30.4 the margin was
// judged on the raw CPU time of whatever machine ran the test, and CI's
// runners read about twice as slowly as that Mac (the Maven half 1.32 s on
// CI against 0.59 to 0.69 s locally, the Gradle half 3.628 s against 1.8 to
// 2.0 s). One CI run went over the line (3.628 s against 3.6 s) with no
// change to any reader: a slower machine read as a dearer reader. The
// reference work is run just before each build, in this process, and the
// child's CPU time is scaled by how much longer or shorter the reference
// took here than there (honestScaledCPU), so the machine's speed mostly drops
// out and a reader that became dearer still fails on any machine.
//
// The scaling takes out most of a slower machine's slowdown, not all of it.
// On the same Mac's efficiency cores (taskpolicy -c background: a machine
// slower than CI's, with smaller caches, under other load) the reference
// took 708 to 739 ms and the Gradle half 5.7 to 5.8 s of CPU, about 1.9
// and 2.7 times their figures on the performance cores, so the scaled
// Gradle half came to 3.0 to 3.2 s there, against 2.25 to 2.6 s on the
// performance cores: inside the 3.6 s line, where the raw figure (5.65 and
// 6.17 s in two runs of the test before 0.30.4) was far over it. A reader
// made twice as dear (its child spinning until its CPU time doubled) failed
// on both kinds of core, at 5.0 to 6.4 s scaled.
//
// The reference uses encoding/json, maps and sort, so its cost moves with the
// Go toolchain: re-measure this constant when go.mod's toolchain line moves
// (review round 1 of 0.30.4, D4).
const honestCPUReferenceCost = 389 * time.Millisecond

// honestCPUReference is a fixed piece of work of the kind the manifest
// reader does, written with the standard library alone so that no change in
// the readers can move it: it builds the text of 3,000 small build files,
// splits each into lines and fields, keeps the 120,000 declarations with
// their coordinates in maps, looks every one up again four times in a
// pseudo-random order (the pointer-chasing a resolver does over its maps),
// sorts them, and sends them through JSON and back (as the child sends its
// answer). It
// returns a count so the work cannot be optimised away.
func honestCPUReference() int {
	type decl struct {
		Path, Group, Artifact, Version, Scope string
		Line                                  int
	}
	var all []decl
	byKey := map[string][]int{}
	for f := 0; f < 3000; f++ {
		var b strings.Builder
		b.WriteString("dependencies {\n")
		for j := 0; j < 40; j++ {
			fmt.Fprintf(&b, "  implementation 'org.group%d:artifact%d:%d.%d.%d'\n", (f+j)%300, (f*7+j)%500, j%9, f%20, j)
		}
		b.WriteString("}\n")
		path := fmt.Sprintf("p%d/build.gradle", f)
		for n, line := range strings.Split(b.String(), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				continue
			}
			parts := strings.Split(strings.Trim(fields[1], "'"), ":")
			if len(parts) != 3 {
				continue
			}
			d := decl{Path: path, Group: parts[0], Artifact: parts[1], Version: parts[2], Scope: fields[0], Line: n + 1}
			key := d.Group + ":" + d.Artifact
			byKey[key] = append(byKey[key], len(all))
			all = append(all, d)
		}
	}
	byPath := make(map[string]*decl, len(all))
	for i := range all {
		byPath[all[i].Path+"|"+all[i].Group+":"+all[i].Artifact] = &all[i]
	}
	found, x := 0, uint64(1)
	for i := 0; i < 4*len(all); i++ {
		x = x*6364136223846793005 + 1442695040888963407 // Knuth's MMIX step
		d := &all[int(x>>33)%len(all)]
		if p, ok := byPath[d.Path+"|"+d.Group+":"+d.Artifact]; ok {
			found += len(byKey[p.Group+":"+p.Artifact])
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].Group != all[j].Group {
			return all[i].Group < all[j].Group
		}
		return all[i].Path < all[j].Path
	})
	out, err := json.Marshal(all)
	if err != nil {
		panic(err)
	}
	var back []decl
	if err := json.Unmarshal(out, &back); err != nil {
		panic(err)
	}
	return found + len(back)
}

// honestReferenceCPU is the CPU time honestCPUReference takes in this
// process now, read with the clock the child's limit is on (processCPUTime:
// every thread, the garbage collector's included): the median of three runs,
// each after a collection so that no run pays for another's garbage, so one
// run slowed or sped by something else on the machine does not decide. 0
// when the process's CPU time cannot be read.
func honestReferenceCPU() time.Duration {
	var runs [3]time.Duration
	for i := range runs {
		runtime.GC()
		before := processCPUTime()
		if honestCPUReference() == 0 {
			panic("the reference work did nothing")
		}
		after := processCPUTime()
		if before <= 0 || after <= 0 {
			return 0
		}
		runs[i] = after - before
	}
	sort.Slice(runs[:], func(i, j int) bool { return runs[i] < runs[j] })
	return runs[1]
}

// honestScaledCPU is cpu, a CPU time measured on this machine, in the terms
// of the machine the margin is kept on: scaled by honestCPUReferenceCost over
// ref, what the reference work took here. In floating point, since the
// product of two durations overflows.
func honestScaledCPU(cpu, ref time.Duration) time.Duration {
	return time.Duration(float64(cpu) * float64(honestCPUReferenceCost) / float64(ref))
}

// What a lockfile costs the child to hold, as a multiple of its size
// (0.29.213). The memory default is argued from what the formats cost per
// byte (config.DefaultManifestReadMemoryMB): the limit reads a lockfile of
// the limit divided by its format's multiple. A parser that comes to hold
// twice as much per byte halves what the default reads, and fails here.
//
// The claim is tested in its own terms: an honest lockfile is read by the
// real child under a memory limit of lockfileHeapFactors times the file's
// size, and must be read. The pnpm-lock.yaml is 8 MB; the package-lock.json
// is 24 MB, because 8 MB of it is read in less than the tenth of a second
// between two looks of the child's watchdog, and a parser that held twice
// as much was stopped two times in three. (Not "the heap peak under the default
// limit is below a number": that peak is the largest of ten samples a
// second, of a heap in which nothing presses the collector, and for these
// files it came out anywhere from 1.0 to 1.9 times the file for the same
// reading. Under a limit the collector is pressed to it, and what decides
// is what the parser really holds.)
//
// PROVISIONAL (summary/71, section 8). Each factor is the least multiple
// under which the file was read three times of three (an Apple M-series
// machine), and a quarter more, rounded up:
//
//	pnpm-lock.yaml     read at 13 times its size, stopped at 11; factor 16.
//	                   Holding the parsed document twice needs about 25.
//	package-lock.json  read at 2 times its size, stopped at 1; factor 2.75.
//	                   Holding the decoded document twice needs about 3
//	                   (the text, and the document twice over).
//
// Since 0.29.216 the file cannot be read under a limit that small: the
// reader's own check before a read prices a file at half again the
// costliest shape of its kind (readCostFactor: 46 for a pnpm-lock.yaml, 14
// for a package-lock.json) and refuses one the limit does not leave that
// for. So the file is read under the least limit that check allows, where
// nothing presses the collector, and what is asserted is weaker: that the
// heap's samples stayed within TWICE these factors of the file's size (an
// unpressed heap holds up to twice what is live). A parser that came to
// hold the document twice is no longer stopped here; it is seen by the
// measurements behind readCostMeasured when they are next taken.
var lockfileHeapFactors = map[string]float64{
	"pnpm-lock.yaml":    16,
	"package-lock.json": 2.75,
}

func honestLockfile(kind string, size int) string {
	switch kind {
	case "pnpm-lock.yaml":
		var snaps strings.Builder
		snaps.WriteString("\nsnapshots:\n")
		packages := fill(size*5/8, "lockfileVersion: '9.0'\n\nimporters:\n  .:\n    dependencies:\n      pkg-0:\n        specifier: ^1.0.0\n        version: 1.0.0\n\npackages:\n", "", func(i int) string {
			fmt.Fprintf(&snaps, "\n  '@scope%d/pkg-%d@%d.%d.%d':\n    dependencies:\n      pkg-%d: 1.2.3\n      '@scope%d/pkg-%d': 2.0.0\n", i%500, i, i%9, i%20, i%30, i+1, i%500, i+2)
			return fmt.Sprintf("\n  '@scope%d/pkg-%d@%d.%d.%d':\n    resolution: {integrity: sha512-%064d%022d==}\n    engines: {node: '>=14'}\n", i%500, i, i%9, i%20, i%30, i, i)
		})
		return packages + snaps.String()
	case "package-lock.json":
		return fill(size, "{\n  \"name\": \"app\",\n  \"lockfileVersion\": 3,\n  \"packages\": {\n    \"\": {\"name\":\"app\",\"dependencies\":{\"pkg-0\":\"^1.0.0\"}}", "\n  }\n}\n", func(i int) string {
			return fmt.Sprintf(",\n    \"node_modules/@scope%d/pkg-%d\": {\n      \"version\": \"%d.%d.%d\",\n      \"resolved\": \"https://registry.npmjs.org/@scope%d/pkg-%d/-/pkg-%d-%d.%d.%d.tgz\",\n      \"integrity\": \"sha512-%064d%022d==\",\n      \"dev\": %v,\n      \"license\": \"MIT\",\n      \"dependencies\": {\n        \"pkg-%d\": \"^1.2.3\",\n        \"@scope%d/pkg-%d\": \"~2.0.0\",\n        \"pkg-%d\": \">=3\"\n      },\n      \"engines\": {\n        \"node\": \">=14\"\n      }\n    }",
				i%500, i, i%9, i%20, i%30, i%500, i, i, i%9, i%20, i%30, i, i, i%2 == 0, i+1, i%500, i+2, i+3)
		})
	}
	panic("no such lockfile: " + kind)
}

func TestAnHonestLockfileIsHeldInAKnownMultipleOfItsSize(t *testing.T) {
	sizes := map[string]int{"pnpm-lock.yaml": 8 << 20, "package-lock.json": 24 << 20}
	wantPackages := 10_000
	if manifestRaceEnabled {
		// The race detector makes this reading thirty times slower and
		// puts its own memory in the heap, so nothing is judged under it:
		// the same path is run on an eighth of each file.
		for kind := range sizes {
			sizes[kind] /= 8
		}
		wantPackages /= 8
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for kind, factor := range lockfileHeapFactors {
		body := honestLockfile(kind, sizes[kind])
		dir := writeClone(t, map[string]string{kind: body})
		read := func(what string, limits ManifestLimits) (heapPeak int64) {
			t.Helper()
			began := time.Now()
			run, err := runManifestChild(context.Background(), manifestRequest{Passes: manifestPassesAll, Dir: dir, RemotePomLimit: maxRemotePomCoordinates}, limits, nil, quiet)
			if err != nil {
				t.Errorf("%s of %.1f MB, %s: %v", kind, float64(len(body))/(1<<20), what, err)
				return 0
			}
			if lerr := run.passErr(manifestPassLockfiles, nil); lerr != nil || len(heldLockfiles(*run.locks)) != 1 || len(heldLockfiles(*run.locks)[0].Result.Entries) < wantPackages {
				t.Fatalf("%s, %s: %v, %d lockfiles", kind, what, lerr, len(heldLockfiles(*run.locks)))
			}
			t.Logf("%s of %.1f MB, %d packages, %s: heap samples at most %.1f times the file, %d MiB resident at most, %s of CPU; %s by the clock",
				kind, float64(len(body))/(1<<20), len(heldLockfiles(*run.locks)[0].Result.Entries), what, float64(run.heapPeak)/float64(len(body)), run.maxRSS>>20, run.cpu.Round(time.Millisecond), time.Since(began).Round(time.Millisecond))
			return run.heapPeak
		}
		read("under the default limits", ManifestLimits{})
		if manifestRaceEnabled {
			continue // the race detector's own memory is in the heap that is limited
		}
		// The least limit the check before a read lets the file by under:
		// its price, and what the child holds before it reads anything.
		least := readCost(kind, int64(len(body))) + 16<<20
		peak := read(fmt.Sprintf("under the least memory limit its price allows (%d MiB)", least>>20), ManifestLimits{HeapBytes: least})
		if most := int64(2 * factor * float64(len(body))); peak > most {
			t.Errorf("%s of %.1f MB: the heap reached %d MiB, more than twice %.2f times the file (%d MiB)", kind, float64(len(body))/(1<<20), peak>>20, factor, most>>20)
		}
	}
}
