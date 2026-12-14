// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// r30Pair is t listing m1 and m2, with t's maven.config, m1's coordinates
// t:m:1 and m2 the pom given; both resolve ${v} to their own 1.0 unless
// t gives -Dv.
func r30Pair(config, m2 string, more ...string) map[string]string {
	files := map[string]string{
		"t/.mvn/maven.config": config, "t/pom.xml": hRoot("rt", hModules("../m1", "../m2")),
		"m1/pom.xml": r29Module("m", "1.0"), "m2/pom.xml": m2,
	}
	return hWith(files, more...)
}

// r30Versioned is a pom t:m whose version is written as given, with more
// parts (properties, profiles) and the dependency on ${v} (1.0).
func r30Versioned(version string, parts ...string) string {
	return hPom("<groupId>t</groupId><artifactId>m</artifactId><version>"+version+"</version>", hProps(append([]string{"v", "1.0"}, parts...)...), hDeps(r4dep("g", "m", "${v}")))
}

// Review 30, H-1 and M-1: two poms are the same project in the reactor
// when the build started at the root gives them the same coordinates, not
// when their own directories do. d01, d10, e02, e04 and e06: m2 is t:m:2
// in t's build (by -D, by a parent's property, past m2's own .mvn, by a
// -P profile), so t is built (1.9); d02, d03 and e07: t's build makes them
// one, so t is refused and m1 is built started at itself (1.0); and a
// version a profile of unknown state decides leaves the question open, so
// m1 is withheld.
func TestDuplicateCoordinatesAreTheRootBuilds(t *testing.T) {
	built, refused := "g:m=1.9|", "g:m=1.0|"
	parent := hPom("<groupId>t</groupId><artifactId>p</artifactId><version>1</version><packaging>pom</packaging>", hProps("pv", "1"))
	r29Check(t, []r29Case{
		{"d01", r30Pair("-Drevision=2\n-Dv=1.9\n", r30Versioned("${revision}", "revision", "1")), "m1/pom.xml", built},
		{"e02", r30Pair("-Dpv=2\n-Dv=1.9\n", hPom("<parent><groupId>t</groupId><artifactId>p</artifactId><version>1</version><relativePath>../p/pom.xml</relativePath></parent><artifactId>m</artifactId><version>${pv}</version>", hProps("v", "1.0"), hDeps(r4dep("g", "m", "${v}"))), "p/pom.xml", parent), "m1/pom.xml", built},
		{"e04", r30Pair("-Drevision=2\n-Dv=1.9\n", r30Versioned("${revision}", "revision", "3"), "m2/.mvn/maven.config", "-Drevision=1\n"), "m1/pom.xml", built},
		{"e06", r30Pair("-Pr\n-Dv=1.9\n", hPom("<groupId>t</groupId><artifactId>m</artifactId><version>${rv}</version>", hProps("v", "1.0", "rv", "1"), hProfiles(hProfile("r", "", hProps("rv", "2"))), hDeps(r4dep("g", "m", "${v}")))), "m1/pom.xml", built},
		{"d02", r30Pair("-Drevision=1\n-Dv=1.9\n", r30Versioned("${revision}", "revision", "2")), "m1/pom.xml", refused},
		{"d03", hWith(r30Pair("-Drevision=1\n-Dv=1.9\n", r30Versioned("${revision}")), "m1/pom.xml", r30Versioned("${revision}")), "m1/pom.xml", refused},
		{"e07", r30Pair("-Pr\n-Dv=1.9\n", hPom("<groupId>t</groupId><artifactId>m</artifactId><version>${rv}</version>", hProps("v", "1.0", "rv", "2"), hProfiles(hProfile("r", "", hProps("rv", "1"))), hDeps(r4dep("g", "m", "${v}")))), "m1/pom.xml", refused},
		{"unknown", r30Pair("-Dv=1.9\n", hPom("<groupId>t</groupId><artifactId>m</artifactId><version>${rv}</version>", hProps("v", "1.0", "rv", "2"), hProfiles(hProfile("j", "<jdk>[1,9)</jdk>", hProps("rv", "1"))), hDeps(r4dep("g", "m", "${v}")))), "m1/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
	})
}

// Review 30, M-2 and L-1: which poms left after the tops are roots
// depends on what reaches what, not on the names of the directories. n01:
// x (with its own .mvn: -Dk -Dv=2.1) reaches z through y's profile k, and
// z is x's whatever the directories are called (r29Check reads the tree
// renamed too). n05: a and b each list the other through a profile the
// other's .mvn switches off: each is a root of both, and they disagree.
func TestRootsAfterTheTopsDoNotDependOnNames(t *testing.T) {
	n01 := map[string]string{
		"t/.mvn/maven.config": "-Doff\n", "t/pom.xml": hRoot("rt", hModules("../l")),
		"l/pom.xml":           hRoot("l", hProfiles(hProfile("q", hProperty("!off", ""), hModules("../x", "../z")))),
		"x/.mvn/maven.config": "-Dk\n-Dv=2.1\n", "x/pom.xml": hRoot("x", hModules("../y")),
		"y/pom.xml": hRoot("y", hProfiles(hProfile("p", hProperty("k", ""), hModules("../z")))),
		"z/pom.xml": r29Module("z", "1.0"),
	}
	ring := func(artifact, v, off, other string) string {
		return hPom(hID(artifact), "<packaging>pom</packaging>", hProps("v", v), hDeps(r4dep("g", "m", "${v}")),
			hProfiles(hProfile("q", hProperty("!"+off, ""), hModules(other))))
	}
	n05 := map[string]string{
		"a/.mvn/maven.config": "-Dk\n-Dv=1.1\n", "a/pom.xml": ring("a", "1.0", "j", "../b"),
		"b/.mvn/maven.config": "-Dj\n-Dv=2.1\n", "b/pom.xml": ring("b", "2.0", "k", "../a"),
	}
	withheld := "g:m=|" + model.VersionReasonValueNotRead
	r29Check(t, []r29Case{
		{"n01", n01, "z/pom.xml", "g:m=2.1|"},
		{"n05 a", n05, "a/pom.xml", withheld},
		{"n05 b", n05, "b/pom.xml", withheld},
	})
}

// Review 30, L-2: what the profiles of a pom add is kept once for each way
// they come out, up to mvnRootEntries: tops that each switch a different
// set of a's profiles on, each profile listing its share of a's modules,
// would keep more than that.
func TestTheProfileModulesTheRootIndexKeepsAreBounded(t *testing.T) {
	const profiles = pomChainLimit / 4
	tops, n := 1<<profiles, mvnRootEntries/(1<<(profiles-1))*3/2
	files := map[string]string{}
	share := n / profiles
	var profs strings.Builder
	for b := 0; b < profiles; b++ {
		var mods strings.Builder
		for i := b * share; i < (b+1)*share; i++ {
			fmt.Fprintf(&mods, "<module>%d</module>", i)
			files[fmt.Sprintf("a/%d/pom.xml", i)] = "<project/>"
		}
		profs.WriteString(hProfile(fmt.Sprintf("q%d", b), hProperty(fmt.Sprintf("y%d", b), ""), "<modules>"+mods.String()+"</modules>"))
	}
	files["a/pom.xml"] = hRoot("a", hProfiles(profs.String()))
	for i := 0; i < tops; i++ {
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../a"))
		config := "-Dz\n"
		for b := 0; b < profiles; b++ {
			if i>>b&1 == 1 {
				config += fmt.Sprintf("-Dy%d\n", b)
			}
		}
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = config
	}
	w := NewWalk(writeTree(t, files), nil)
	w.pom.indexRoots()
	written := share*profiles + tops
	if w.pom.rootModules > written+mvnRootEntries {
		t.Errorf("%d tops in %d contexts switching a's %d profiles: %d module entries kept; want at most %d (the entries written and mvnRootEntries)", tops, len(w.pom.rootCtx), profiles, w.pom.rootModules, written+mvnRootEntries)
	}
}

// Review 30, I-1: the walks after the tops are bounded together by
// mvnRootEntries visits. A ring of aggregators no top reaches, each
// listing the next and the first also listing a's modules, makes every one
// of them a walk over the whole ring: past the bound no pom has its command
// line known, and the reading is withheld.
func TestTheWalksAfterTheTopsAreBounded(t *testing.T) {
	ring := pomChainLimit * pomChainLimit
	n := mvnRootEntries / ring
	files := map[string]string{}
	var mods strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&mods, "<module>%d</module>", i)
		files[fmt.Sprintf("a/%d/pom.xml", i)] = "<project/>"
	}
	files["a/0/pom.xml"] = r29Module("m0", "1.0")
	files["a/pom.xml"] = hRoot("a", "<modules>"+mods.String()+"</modules>")
	for i := 0; i < ring; i++ {
		next := []string{fmt.Sprintf("../c%d", (i+1)%ring)}
		if i == 0 {
			next = append(next, "../a")
		}
		files[fmt.Sprintf("c%d/pom.xml", i)] = hRoot(fmt.Sprintf("c%d", i), hModules(next...))
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	w.pom.indexRoots()
	if len(w.pom.rootsPast) != len(w.pom.buildOf) {
		t.Errorf("a ring of %d reaching %d poms: %d of %d poms past the bound; want all", ring, n, len(w.pom.rootsPast), len(w.pom.buildOf))
	}
	if got := r16Version(t, files, "a/0/pom.xml"); got != "g:m=|"+model.VersionReasonValueNotRead {
		t.Errorf("a/0: %s; want withheld", got)
	}
}

// Review 29, F-3 (review 30, L-2's neighbour): a module string an on
// profile lists that the plain list or an earlier on profile already holds
// is merged into the model, not listed twice: t is built (7.1), not
// refused for m twice.
func TestAModuleTwoOnProfilesListIsMerged(t *testing.T) {
	m := r29Module("m", "7.0")
	r29Check(t, []r29Case{
		{"plain and profile", map[string]string{
			"t/.mvn/maven.config": "-Pq\n-Dv=7.1\n", "t/pom.xml": hRoot("rt", hModules("../m"), hProfiles(hProfile("q", "", hModules("../m")))), "m/pom.xml": m,
		}, "m/pom.xml", "g:m=7.1|"},
		{"two profiles", map[string]string{
			"t/.mvn/maven.config": "-Pq,r\n-Dv=7.1\n", "t/pom.xml": hRoot("rt", hProfiles(hProfile("q", "", hModules("../m")), hProfile("r", "", hModules("../m")))), "m/pom.xml": m,
		}, "m/pom.xml", "g:m=7.1|"},
	})
}
