// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

// Review round 5 (M5-5, M5-6): the oracle.
//
// Three rounds rebuilt the Maven tree's and the Gradle tree's readers for
// cost: indexes shared between effective models, entries filed by the
// literal half of their key, lists of imports compacted, scopes as chains of
// layers, readings and whole runs of applied scripts remembered and stood in
// for one another. The tests of those rounds pinned what the rebuilding was
// for (the cost), and the review found that a change to any of them that
// gave WRONG VERSIONS passed the suite.
//
// These are the readers the rebuilding replaced, written the slow way, and
// compared with the real ones over seeded random trees in several read
// orders: every value, every reason, every settle verdict. The reference
// has no index, no compaction, shares nothing and remembers nothing it works
// out (it keeps each pom as decoded, and that only): a question walks the
// chain, interpolates every managed entry in the order written, and asks
// every import in order; a Gradle scope is a map, copied for every reading.
//
// Round 6 (M6-10): the Maven reference shares NOTHING with the reader it
// checks but the text of the poms and the public types of a fetched pom: it
// decodes a pom, lists its dependencies, substitutes, ranks reasons and
// bounds a chain with code of its own, below. A mistake in the reader's
// decodePom, ParsePomXMLVersions, pomSubstitute, worseReason or modelOf is
// no longer one the reference makes too. The Gradle reference still shares
// the reading of ONE build file, of gradle.properties and of a catalogue,
// and the resolving of an apply path: it is a reference for what the tree
// does with those, not for them.

// Round 8: WHAT THE MAVEN REFERENCE BELIEVES. Through round 7 the reference
// was written from the reader, and four of round 8's findings were beliefs
// the two shared. The rules below are Maven's, written from its
// documentation (the POM reference, "Introduction to the POM", "Introduction
// to the Dependency Mechanism", the model builder's description of how an
// effective model is assembled) AS REMEMBERED: neither Maven nor Gradle can
// be run where this suite runs, and nothing here has been checked against a
// running build. Each rule is marked VERIFIED-BY-DOCS-FROM-MEMORY (the
// documentation states it, as recalled) or UNSURE (inferred, or recalled
// with doubt).
//
//	M1  VERIFIED-BY-DOCS-FROM-MEMORY. A pom's effective model is the pom over
//	    its parents: a child's property hides a parent's, and every
//	    reference is interpolated in the model of the pom being built, so a
//	    parent's managed entry means for a child what the child's properties
//	    make it mean.
//	M2  VERIFIED-BY-DOCS-FROM-MEMORY. A parent is looked for at relativePath
//	    (default ../pom.xml; a directory means the pom.xml in it) and the
//	    file there is the parent only when its coordinates are the ones
//	    asked for. An empty <relativePath/> skips that place.
//	M3  VERIFIED-BY-DOCS-FROM-MEMORY. A parent or an imported BOM that is a
//	    project of the build being run is taken from the build (the
//	    reactor), before any repository, wherever its file is. The build
//	    is the pom Maven is started on and the poms its <modules> name,
//	    and theirs. Round 9: the reference takes a pom's build to be the
//	    poms joined to it by <modules> entries, in either direction, and
//	    looks a pom up by its coordinates among those ONLY: a pom of the
//	    clone that no <modules> entry joins to the asker (a test fixture,
//	    an example, an archetype's template) is in no build with it,
//	    whatever coordinates it gives itself. Round 10: the asker's build
//	    is the build of the pom that names the coordinates AND the build of
//	    the pom being built (a parent used by relativePath that no pom
//	    lists as a module names a BOM of its child's reactor: Maven is run
//	    on the reactor). UNSURE: a pom FETCHED from a
//	    repository is taken to find nothing in the clone (Maven's reactor
//	    would in fact serve a fetched pom's parent that is a project of
//	    the build; DISAGREEMENT D1, below).
//	M4  VERIFIED-BY-DOCS-FROM-MEMORY. Otherwise the pom is asked of the
//	    repositories the build declares, and Central. A snapshot, a range,
//	    LATEST and RELEASE do not name one pom.
//	M5  VERIFIED-BY-DOCS-FROM-MEMORY. A pom that is needed and cannot be read
//	    (not well-formed, not obtainable) fails the build: nothing behind it
//	    is known. So does a cycle of parents. Maven bounds neither the
//	    length of a chain of parents nor the depth of imports. UNSURE (from
//	    the model builder's error text as recalled, not from a manual): BOMs
//	    that import each other in a cycle fail the build too. A BOM reached
//	    by two routes is no cycle.
//	M6  VERIFIED-BY-DOCS-FROM-MEMORY. A version for a dependency declared
//	    with none is the dependencyManagement entry of the effective model:
//	    the nearest pom of the chain that declares one wins. UNSURE: that
//	    every entry written anywhere in the chain comes before every import
//	    (the model builder inherits first and imports afterwards, as
//	    recalled).
//	M7  VERIFIED-BY-DOCS-FROM-MEMORY. An import (scope import, type pom) adds
//	    the entries of the BOM's effective model that the importing model
//	    does not already have; among imports the first declared wins; a BOM's
//	    own imports are followed the same way. UNSURE: the order between the
//	    imports of a child and those of its parent (the child's first here).
//	M8  VERIFIED-BY-DOCS-FROM-MEMORY. A profile's properties,
//	    dependencyManagement and dependencies are merged over the pom's own
//	    when the profile is active, before a child inherits. Round 9: the
//	    build that is modelled is the DEFAULT one (no -P, no -D): a profile
//	    with <activeByDefault>true</activeByDefault> is active in it, and
//	    its properties and managed entries are the pom's (an entry for an
//	    artifact the pom manages itself replaces the pom's; any other
//	    comes after the pom's own). UNSURE: that a profile's entry for the
//	    same artifact REPLACES the pom's rather than following it (the
//	    model merger's "source dominant" rule as recalled); and the order
//	    of a profile's imports among the pom's (after them, here). A
//	    profile with any other activation, or none, is taken to be
//	    inactive (DISAGREEMENT D2). What an active profile DECLARES as a
//	    dependency with a version is the version of the declaration of
//	    that dependency by the pom that HOLDS the profile: no managed
//	    version is given to it there (profile_managed). A child's own
//	    declaration replaces the inherited one whole (dependencies are
//	    merged by their key, the child dominant), so it takes the managed
//	    version as with no profile (round 10; until then "whichever pom").
//	M9  VERIFIED-BY-DOCS-FROM-MEMORY. A repository whose address is http is
//	    refused by Maven 3.8.1 and later unless mirrored; one that needs
//	    credentials, or is a file path, is not reachable from here. While
//	    the build declares one, "not found" elsewhere does not say the pom
//	    does not exist.
//	M10 VERIFIED-BY-DOCS-FROM-MEMORY. A pom is read in the encoding its XML
//	    declaration names, and XML 1.1 is read as 1.0 is.
//
// What the reference does beyond Maven is the reader's documented policy,
// and is the same rule everywhere: what is not known is not guessed. Two
// poms of the clone with one set of coordinates are not chosen between
// (SR-6); a chain or a nesting longer than 32 is not followed and is not
// known; a pom that could not be read may be any pom its legible part does
// not rule out.
//
// DISAGREEMENTS between this reference and the reader that remain: none in
// the trees generated. Between BOTH and Maven, known and not closed:
//
//	D1  (M3) the clone does not say which pom a build starts on. A pom
//	    that two aggregators list as a module joins both into one build
//	    here; Maven's reactor is the one it was started on. And a fetched
//	    pom's parent or import that is a project of the build is asked of
//	    the repositories here, where Maven's reactor serves it.
//	D2  (M8) CLOSED for the reader in 0.29.277, and not for this
//	    reference: the reader decides a <property> and a <file> activation
//	    as Maven does, drops activeByDefault beside an active profile of
//	    the same pom, withholds what a <jdk> or <os> profile would decide
//	    (profile_not_determined), and reads an active profile's modules
//	    (pom_profiles.go; the evidence is the build-tool harness, and the
//	    pins pom_profiles_test.go). This reference still takes a profile to
//	    be active exactly when it is active by default. The trees generated
//	    here hold one profile to a pom, with no activation, by a property
//	    that would have to be set, or by default: the three shapes for
//	    which the two rules give one answer, so the comparison stands. A
//	    profile's repositories are read by neither.
//	D3  (M8) a fetched pom carries no profiles (RemotePom has none): a
//	    profile of a parent or BOM that came from a repository is not seen.
//	D4  (M9) a mirror or a settings.xml of the machine is not known; the
//	    repositories asked are the declared https ones and Central.
//	D5  (M10) of the single-byte encodings the reference reads ISO-8859-1
//	    and US-ASCII only; the reader also reads Windows-1252, pinned by its
//	    own test (TestAPomIsReadInTheEncodingItDeclares).

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// ---------------------------------------------------------------- Maven

// oracleSource is a source of poms held in a map, with outcomes for the
// coordinates that are not answered with a pom.
type oracleSource struct {
	poms     map[string]*RemotePom
	outcomes map[string]RemoteOutcome
}

func (s *oracleSource) RemotePom(g, a, v string, _ []string) (*RemotePom, RemoteOutcome) {
	key := g + ":" + a + ":" + v
	if o, ok := s.outcomes[key]; ok {
		return nil, o
	}
	if p, ok := s.poms[key]; ok {
		return p, RemoteFound
	}
	return nil, RemoteNotFound
}

// What the reference does NOT share with the readers it checks (round 6):
// its own decoding of a pom, its own model of a fetched one, its own
// substitution, its own ranking of reasons and its own bound on a chain.

// oracleChainLimit is how long a chain of parents, or of BOMs importing
// BOMs, is followed: Maven itself has no such bound, and the reader's is
// part of what it documents.
const oracleChainLimit = 32

// oracleSubstitute replaces ${name} references, pass after pass, while a
// pass changes something: ten passes at most, and nothing longer than a
// coordinate may be (then the string is left as it was written).
func oracleSubstitute(s string, resolve func(string) (string, bool)) string {
	const limit, passes = 2704, 10 // pkgid.MaxNameBytes; the depth of properties followed
	if len(s) > limit {
		return s
	}
	original := s
	for pass := 0; pass < passes && strings.Contains(s, "${"); pass++ {
		out, changed := "", false
		for rest := s; rest != ""; {
			at := strings.Index(rest, "${")
			if at < 0 {
				out += rest
				break
			}
			out += rest[:at]
			rest = rest[at:]
			end := strings.Index(rest, "}")
			if end < 0 {
				out += rest
				break
			}
			name := rest[2:end]
			if name == "" || strings.ContainsAny(name, "${") {
				out += "${"
				rest = rest[2:]
				continue
			}
			ref := rest[:end+1]
			if v, ok := resolve(name); ok && v != ref {
				out += v
				changed = true
			} else {
				out += ref
			}
			rest = rest[end+1:]
		}
		if len(out) > limit {
			return original
		}
		if !changed {
			break
		}
		s = out
	}
	return s
}

// oraclePomTree makes one random Maven clone: a root, a middle parent,
// applications, BOMs that import each other, poms with the same
// coordinates, a fixture that may not parse; managed entries and imports
// whose coordinates are literal or hold references that the poms answer
// differently; and a source of poms with every outcome.
//
// scopes draws what the trees say of scopes, apart from rng: a scope on a
// managed entry (one in three: a scope Maven has, system, a property the
// pom may set, a property nothing sets), the property itself, and, for a
// declared dependency, a version of its own (it then asks for its managing
// entry for the scope alone) or a scope of its own (it then takes none).
// With draws of its own, what rng makes of a tree is what it made before
// scopes were written: the same poms, parents, imports and versions.
func oraclePomTree(rng, scopes *rand.Rand) (files map[string]string, src *oracleSource) {
	pick := func(s []string) string { return s[rng.Intn(len(s))] }
	// scoped is a managed entry that is no import, with a scope one time in
	// three.
	scoped := func(dep string) string {
		if scopes.Intn(3) != 0 {
			return dep
		}
		scope := []string{"test", "test", "provided", "runtime", "compile", "system", "${sc}", "${nope}"}[scopes.Intn(8)]
		return strings.Replace(dep, "</dependency>", "<scope>"+scope+"</scope></dependency>", 1)
	}
	groups := []string{"g1", "g2", "t", "${grp}", "${project.groupId}", "${nope}"}
	arts := []string{"a1", "a2", "a3", "${art}", "a${n}", "${project.artifactId}"}
	vers := []string{"1.0", "2.0", "${v1}", "${v2}", "${nope}", "${v1}-${sfx}", "${project.version}", "${project.parent.version}", "${revision}", "", "${chain}"}
	propNames := []string{"grp", "art", "n", "v1", "v2", "sfx", "chain", "revision", "bv", "bn"}
	propVals := []string{"g1", "g2", "a1", "a2", "1", "2", "3", "9.9", "${v1}", "${v2}", "${chain}", "t", "bomA", "gone1"}
	bomNames := []string{"bomA", "bomB", "bomC", "bomD", "rb1", "rb2", "gone1", "gone2", "dup", "${bn}", "snap"}
	bomVers := []string{"1", "1", "1", "${bv}", "${project.version}", "2", "1-SNAPSHOT", "[1,2)"}
	body := func(withDeps bool) (props map[string]string, managed []RemoteManaged, text string) {
		var sb strings.Builder
		props = map[string]string{}
		sb.WriteString("<properties>")
		for _, p := range propNames {
			if rng.Intn(3) == 0 {
				v := pick(propVals)
				props[p] = v
				sb.WriteString("<" + p + ">" + v + "</" + p + ">")
			}
		}
		if scopes.Intn(4) == 0 {
			v := []string{"test", "provided", "compile"}[scopes.Intn(3)]
			props["sc"] = v
			sb.WriteString("<sc>" + v + "</sc>")
		}
		sb.WriteString("</properties><dependencyManagement><dependencies>")
		for i, n := 0, rng.Intn(8); i < n; i++ {
			if rng.Intn(3) == 0 {
				g, a, v := pick([]string{"t", "t", "t", "${grp}"}), pick(bomNames), pick(bomVers)
				managed = append(managed, RemoteManaged{Group: g, Artifact: a, Version: v, Import: true})
				sb.WriteString(r4import(g, a, v))
			} else {
				g, a, v := pick(groups), pick(arts), pick(vers)
				managed = append(managed, RemoteManaged{Group: g, Artifact: a, Version: v})
				sb.WriteString(scoped(r4dep(g, a, v)))
			}
		}
		sb.WriteString("</dependencies></dependencyManagement>")
		if withDeps {
			sb.WriteString("<dependencies>")
			for _, g := range []string{"g1", "g2", "t"} {
				for _, a := range []string{"a1", "a2", "a3"} {
					if rng.Intn(4) != 0 {
						switch scopes.Intn(8) {
						case 0:
							sb.WriteString(r4dep(g, a, "3.3"))
						case 1:
							sb.WriteString(strings.Replace(r4dep(g, a, ""), "</dependency>", "<scope>compile</scope></dependency>", 1))
						default:
							sb.WriteString(r4dep(g, a, ""))
						}
					}
				}
			}
			sb.WriteString(r4dep("g1", "px", "${v1}"))
			sb.WriteString("</dependencies>")
		}
		// Round 8 (M8): profiles that manage, declare with a version, or
		// import, active by default or not.
		// Round 9 (M8): half of them active by default, which are applied,
		// their properties too; the others (no activation, or one by a
		// property) change nothing.
		if rng.Intn(5) == 0 {
			sb.WriteString("<profiles><profile><id>p</id>" + pick([]string{"", "<activation><property><name>x</name></property></activation>",
				"<activation><activeByDefault>true</activeByDefault></activation>", "<activation><activeByDefault>true</activeByDefault></activation>"}))
			if rng.Intn(3) == 0 {
				name := pick(propNames)
				sb.WriteString("<properties><" + name + ">" + pick(propVals) + "</" + name + "></properties>")
			}
			switch rng.Intn(5) {
			case 4:
				// An artifact the main section may manage too, and a second
				// entry for it.
				sb.WriteString("<dependencyManagement><dependencies>" + scoped(r4dep("g1", "a1", "${v1}")) + scoped(r4dep(pick(groups), pick(arts), "6")) + r4dep("g1", "a1", "7") + "</dependencies></dependencyManagement>")
			case 0:
				sb.WriteString("<dependencyManagement><dependencies>" + scoped(r4dep(pick(groups), pick(arts), "5")) + "</dependencies></dependencyManagement>")
			case 1:
				sb.WriteString("<dependencyManagement><dependencies>" + r4import("t", pick(bomNames), "1") + "</dependencies></dependencyManagement>")
			case 2:
				sb.WriteString("<dependencies>" + r4dep("g1", pick([]string{"a1", "a2"}), pick([]string{"5", ""})) + "</dependencies>")
			default:
				sb.WriteString("<dependencyManagement><dependencies>" + scoped(r4dep("g1", "a1", "5")) + "</dependencies></dependencyManagement>")
			}
			sb.WriteString("</profile></profiles>")
		}
		return props, managed, sb.String()
	}
	gen := func(artifact, parent, ver, modules string) string {
		var sb strings.Builder
		// Round 8 (M10): a declaration of XML 1.1, or of an encoding with a
		// byte that is not UTF-8.
		accent := ""
		switch rng.Intn(20) {
		case 0:
			sb.WriteString(`<?xml version="1.1" encoding="UTF-8"?>`)
		case 1:
			sb.WriteString(`<?xml version="1.0" encoding="ISO-8859-1"?>`)
			accent = "<name>caf\xe9</name>"
		}
		sb.WriteString("<project>" + accent)
		switch parent {
		case "":
		case "reactor":
			// Round 8 (M3): a parent that is a pom of the clone and is not
			// at the place named (or none is named).
			sb.WriteString("<parent><groupId>t</groupId><artifactId>" + pick([]string{"root", "mid", "snapp", "dup", "fix"}) + "</artifactId><version>" + pick([]string{"1", "1", "1-SNAPSHOT"}) + "</version>" +
				pick([]string{"<relativePath/>", "<relativePath>../nowhere</relativePath>", ""}) + "</parent>")
		case "ext":
			sb.WriteString("<parent><groupId>t</groupId><artifactId>rparent</artifactId><version>1</version><relativePath/></parent>")
		case "extgone":
			sb.WriteString("<parent><groupId>t</groupId><artifactId>goneparent</artifactId><version>1</version></parent>")
		default:
			// Sometimes a version the pom at that place does not have: it is
			// then not the parent (SR-6), and the parent is asked for.
			sb.WriteString("<parent><groupId>t</groupId><artifactId>" + parent + "</artifactId><version>" + pick([]string{"1", "1", "1", "1", "8"}) + "</version><relativePath>../" + parent + "</relativePath></parent>")
		}
		if rng.Intn(4) != 0 || parent == "" {
			sb.WriteString("<groupId>t</groupId>")
		}
		sb.WriteString("<artifactId>" + artifact + "</artifactId>")
		if ver != "" {
			sb.WriteString("<version>" + ver + "</version>")
		}
		sb.WriteString(modules)
		// Round 8 (M9): a repository the build declares, asked or not.
		if rng.Intn(10) == 0 {
			sb.WriteString("<repositories><repository><url>" + pick([]string{"http://nexus.corp.example/repo", "https://user:secret@nexus.corp.example/repo",
				"https://repo.corp.example/maven", "file:///opt/repo", "${repo.url}"}) + "</url></repository></repositories>")
		}
		_, _, b := body(true)
		sb.WriteString(b + "</project>")
		return sb.String()
	}
	fetched := func(name string, parent bool) *RemotePom {
		props, managed, _ := body(false)
		r := &RemotePom{Group: "t", Artifact: name, Version: "1", Properties: props, Managed: managed, ServedBy: pick([]string{"repo.example", "other.example"})}
		if parent {
			r.Parent = &RemotePomParent{Group: "t", Artifact: "rparent2", Version: "1"}
		}
		return r
	}
	rootParent := pick([]string{"", "", "ext", "extgone"})
	files = map[string]string{
		"mid/pom.xml":  gen("mid", "root", pick([]string{"1", ""}), ""),
		"app/pom.xml":  gen("app", "mid", pick([]string{"1", "", "7"}), ""),
		"app2/pom.xml": gen("app2", "root", pick([]string{"1", "", "${revision}"}), ""),
		"app3/pom.xml": gen("app3", pick([]string{"", "ext", "extgone", "mid", "reactor", "reactor", "fix"}), "1", ""),
		"bomA/pom.xml": gen("bomA", "", "1", ""),
		"bomB/pom.xml": gen("bomB", pick([]string{"", "root", "bomA"}), pick([]string{"1", ""}), ""),
		"bomC/pom.xml": gen("bomC", pick([]string{"", "ext"}), "1", ""),
		"bomD/pom.xml": gen("bomD", "", pick([]string{"1", "2", "${bv}"}), ""),
	}
	if rng.Intn(3) == 0 {
		files["dup1/pom.xml"] = gen("dup", "", "1", "")
		if rng.Intn(2) == 0 {
			files["dup2/pom.xml"] = gen("dup", "", "1", "")
		}
	}
	if rng.Intn(6) == 0 {
		files["fix/pom.xml"] = pick([]string{"<project><artifactId>fix</artifactId", gen("fix", "root", "1", ""), gen("fix", "", "1", "")})
	}
	if rng.Intn(4) == 0 {
		files["svc/snapp/pom.xml"] = gen("snapp", pick([]string{"", "root"}), "1-SNAPSHOT", "")
		files["svc/m/pom.xml"] = gen("m", "reactor", "1", "")
	}
	// Round 9 (M3): the build. The root names its modules: most of the poms
	// above, most of the time, so that a parent or a BOM found by its
	// coordinates is a project of the asker's build; and sometimes not, so
	// that it is not.
	var listed []string
	for rel := range files {
		listed = append(listed, strings.TrimSuffix(rel, "/pom.xml"))
	}
	sort.Strings(listed)
	mods := ""
	if rng.Intn(5) != 0 {
		mods = "<modules>"
		for _, dir := range listed {
			if dir == "mid" || dir == "app2" || rng.Intn(4) != 0 {
				mods += "<module>../" + dir + "</module>"
			}
		}
		mods += pick([]string{"", "", "<module>../missing</module>"}) + "</modules>"
	}
	files["root/pom.xml"] = gen("root", rootParent, "1", mods)
	// Round 9 (M3): poms of the clone that are part of no build of the
	// root's, or of one of their own, and give themselves coordinates the
	// build asks for: a fixture or an example that carries a published
	// parent's or BOM's coordinates (t:rparent:1 and t:rb1:1 are on the
	// repositories), a copy of a BOM of the build, an archetype's template.
	if rng.Intn(4) == 0 {
		files["examples/rparent/pom.xml"] = gen("rparent", "", "1", "")
		if rng.Intn(2) == 0 {
			files["examples/pom.xml"] = "<project><groupId>t</groupId><artifactId>examples</artifactId><version>1</version><modules><module>rparent</module>" +
				pick([]string{"", "<module>../app3</module>"}) + "</modules></project>"
		}
	}
	if rng.Intn(5) == 0 {
		files["src/it/rb1/pom.xml"] = gen("rb1", "", "1", "")
	}
	if rng.Intn(5) == 0 {
		files["src/test/resources/bomA/pom.xml"] = gen("bomA", "", "1", "")
	}
	if rng.Intn(6) == 0 {
		_, _, inner := body(true)
		files["src/main/resources/archetype-resources/pom.xml"] = "<project><groupId>${groupId}</groupId><artifactId>${artifactId}</artifactId><version>${version}</version>" + inner + "</project>"
	}
	// Round 8 (M5): a chain of parents, and BOMs nested in BOMs, about as
	// long as is followed: 31 to 34, the far end managing what nothing
	// nearer does.
	if rng.Intn(25) == 0 {
		n := 31 + rng.Intn(4)
		link := func(dir string, k int, inner string) string {
			return "<project><groupId>t</groupId><artifactId>" + fmt.Sprintf("%s%d", dir, k) + "</artifactId><version>1</version>" + inner + "</project>"
		}
		far := "<dependencyManagement><dependencies>" + r4dep("g1", "far", "4.4") + "</dependencies></dependencyManagement>"
		deps := "<dependencies>" + r4dep("g1", "far", "") + r4dep("g1", "a1", "") + "</dependencies>"
		if rng.Intn(2) == 0 {
			// k0 is the application; k(n-1) the last parent.
			for k := 0; k < n; k++ {
				inner := far
				if k < n-1 {
					inner = fmt.Sprintf("<parent><groupId>t</groupId><artifactId>long%d</artifactId><version>1</version><relativePath>../%d</relativePath></parent>", k+1, k+1)
				}
				if k == 0 {
					inner += "<dependencyManagement><dependencies>" + r4import("t", "bomA", "1") + "</dependencies></dependencyManagement>" + deps
				}
				files[fmt.Sprintf("long/%d/pom.xml", k)] = link("long", k, inner)
			}
		} else {
			for k := 1; k <= n; k++ {
				inner := far
				if k < n {
					inner = "<dependencyManagement><dependencies>" + r4import("t", fmt.Sprintf("nest%d", k+1), "1") + "</dependencies></dependencyManagement>"
				}
				files[fmt.Sprintf("nest/%d/pom.xml", k)] = link("nest", k, inner)
			}
			files["nest/0/pom.xml"] = link("nest", 0, "<dependencyManagement><dependencies>"+r4import("t", "nest1", "1")+r4import("t", "bomA", "1")+"</dependencies></dependencyManagement>"+deps)
		}
		// One build of their own, with the BOM both import.
		agg := "<project><groupId>t</groupId><artifactId>chains</artifactId><version>1</version><modules><module>../bomA</module>"
		var links []string
		for rel := range files {
			if strings.HasPrefix(rel, "long/") || strings.HasPrefix(rel, "nest/") {
				links = append(links, "<module>../"+strings.TrimSuffix(rel, "/pom.xml")+"</module>")
			}
		}
		sort.Strings(links)
		files["chains/pom.xml"] = agg + strings.Join(links, "") + "</modules></project>"
	}
	if rng.Intn(4) == 0 {
		return files, nil // no source: nothing outside the clone is asked
	}
	src = &oracleSource{poms: map[string]*RemotePom{
		"t:rb1:1": fetched("rb1", rng.Intn(2) == 0), "t:rb2:1": fetched("rb2", false),
		"t:rparent:1": fetched("rparent", rng.Intn(3) == 0), "t:rparent2:1": fetched("rparent2", false),
	}, outcomes: map[string]RemoteOutcome{}}
	for _, k := range []string{"t:gone1:1", "t:gone2:1", "t:goneparent:1", "t:rb2:1", "t:rparent2:1", "t:gone1:2", "t:rb1:2", "t:rparent:1"} {
		// A lookup that fails and a repository that is refused are what
		// withholds an answer behind them (round 6): often enough for the
		// comparison to see it.
		switch rng.Intn(8) {
		case 0, 1:
			src.outcomes[k] = RemoteFailed
		case 2, 3:
			src.outcomes[k] = RemoteRefused
		case 4:
			src.outcomes[k] = RemoteNotFound
		case 5:
			// Round 7: not asked for, which is not "not found".
			src.outcomes[k] = RemoteNotAsked
		}
	}
	return files, src
}

func oracleWrite(t *testing.T, root string, files map[string]string) {
	t.Helper()
	entries, _ := os.ReadDir(root)
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
	for rel, c := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(c), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func oracleDump(files map[string]string) string {
	var rels []string
	for r := range files {
		rels = append(rels, r)
	}
	sort.Strings(rels)
	var sb strings.Builder
	for _, r := range rels {
		fmt.Fprintf(&sb, "--- %s\n%s\n", r, files[r])
	}
	return sb.String()
}

// ---------------------------------------------------------------- Gradle
