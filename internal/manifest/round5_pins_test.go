// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

// Review round 5 (M5-5, M5-6): the pins the review's mutants asked for that
// the oracle's random trees do not reach. Each test names the change it
// fails under.

import (
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

type failingSource struct{}

func (failingSource) RemotePom(string, string, string, []string) (*RemotePom, RemoteOutcome) {
	return nil, RemoteFailed
}

// P3, P5. A question takes the reason of every import it passes before its
// answer, also when an earlier question found the import dead and it was
// dropped from the list (the reason is carried to the import after it, and
// through the pass that shortens the list). The dependency g:own has an
// entry of its own whose version cannot be read, so it asks no import
// itself: its reason is what the question before it (answered by bomA,
// behind an import that could not be looked up) met.
func TestTheReasonsOfImportsPassedBeforeAnAnswerAreKept(t *testing.T) {
	parent := "<parent><groupId>t</groupId><artifactId>p</artifactId><version>1</version></parent>"
	root := writeTree(t, map[string]string{
		"pom.xml": "<project><groupId>t</groupId><artifactId>p</artifactId><version>1</version><dependencyManagement><dependencies>" +
			r4import("t", "gone", "1") + r4import("t", "bomA", "1") + r4import("t", "gone2", "1") + r4import("t", "bomB", "1") + "</dependencies></dependencyManagement></project>",
		"f4/pom.xml":   "<project>" + parent + "<artifactId>f4</artifactId><dependencies>" + r4dep("g", "nowhere3", "") + "</dependencies></project>",
		"bomA/pom.xml": "<project><groupId>t</groupId><artifactId>bomA</artifactId><version>1</version><dependencyManagement><dependencies>" + r4dep("g", "inbom", "5") + "</dependencies></dependencyManagement></project>",
		"bomB/pom.xml": "<project><groupId>t</groupId><artifactId>bomB</artifactId><version>1</version><dependencyManagement><dependencies>" + r4dep("g", "inbomB", "6") + "</dependencies></dependencyManagement></project>",
		"f1/pom.xml":   "<project>" + parent + "<artifactId>f1</artifactId><dependencies>" + r4dep("g", "nowhere", "") + r4dep("g", "nowhere2", "") + "</dependencies></project>",
		"f2/pom.xml": "<project>" + parent + "<artifactId>f2</artifactId><dependencyManagement><dependencies>" + r4dep("g", "own", "${nope}") +
			"</dependencies></dependencyManagement><dependencies>" + r4dep("g", "inbom", "") + r4dep("g", "own", "") + "</dependencies></project>",
		"f3/pom.xml": "<project>" + parent + "<artifactId>f3</artifactId><dependencyManagement><dependencies>" + r4dep("g", "own", "${nope}") +
			"</dependencies></dependencyManagement><dependencies>" + r4dep("g", "inbomB", "") + r4dep("g", "own", "") + "</dependencies></project>",
	})
	for _, order := range [][]string{{"f2"}, {"f1", "f2"}, {"f1", "f1", "f2"}, {"f3"}, {"f1", "f3"}, {"f1", "f2", "f3"}, {"f3", "f1", "f3"}} {
		w := NewWalk(root, nil)
		w.SetPomSource(failingSource{})
		var last Declarations
		for _, f := range order {
			last = w.Read(filepath.Join(root, f, "pom.xml"), Options{})
		}
		target := order[len(order)-1]
		seen := 0
		for _, d := range last.Deps {
			if d.ManagedEntry {
				continue
			}
			switch d.Name {
			case "g:inbom", "g:inbomB":
				// Round 6 (M6-3): the BOM that manages it comes AFTER an
				// import that could not be looked up, which might manage it
				// too and would win. Its version is not determined, and the
				// reason is the one of the import passed.
				seen++
				if d.Version != "" || d.VersionSource != "" || d.VersionReason != model.VersionReasonInheritedLookupFailed {
					t.Errorf("read order %v: %s of %s has version %q from %q, reason %q; want no version and %q", order, d.Name, target, d.Version, d.VersionSource, d.VersionReason, model.VersionReasonInheritedLookupFailed)
				}
			case "g:own":
				seen++
				if d.Version != "" || d.VersionReason != model.VersionReasonInheritedLookupFailed {
					t.Errorf("read order %v: g:own of %s has version %q and reason %q; want none, and %q: the question before it passed an import that could not be looked up", order, target, d.Version, d.VersionReason, model.VersionReasonInheritedLookupFailed)
				}
			}
		}
		if seen != 2 {
			t.Fatalf("read order %v: %d of the two dependencies of %s were found: %+v", order, seen, target, last.Deps)
		}
	}
	// P5b. And a question no import answers takes the reason of every import
	// that leads nowhere, also when an earlier pom's questions found them
	// dead and the list was shortened since.
	for _, order := range [][]string{{"f4"}, {"f1", "f4"}, {"f1", "f2", "f4"}} {
		w := NewWalk(root, nil)
		w.SetPomSource(failingSource{})
		var last Declarations
		for _, f := range order {
			last = w.Read(filepath.Join(root, f, "pom.xml"), Options{})
		}
		if len(last.Deps) != 1 || last.Deps[0].VersionReason != model.VersionReasonInheritedLookupFailed {
			t.Errorf("read order %v: f4's dependency: %+v; want one, with reason %q", order, last.Deps, model.VersionReasonInheritedLookupFailed)
		}
	}
}

// P8. A question whose group or artifact holds a colon cannot be filed by
// either half (the colon is not told apart from the one between them): it
// compares every reference-keyed entry, whole key against whole key, as
// every question did before the entries were filed.
func TestAQuestionWithAColonComparesEveryReferenceKeyedEntry(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml": "<project><groupId>t</groupId><artifactId>p</artifactId><version>1</version><properties><x>g:a</x><y>b:c</y></properties><dependencyManagement><dependencies>" +
			r4dep("${x}", "b", "3") + r4dep("g", "${y}", "4") + "</dependencies></dependencyManagement></project>",
	})
	tree := NewWalk(root, nil).pom
	m := tree.model(filepath.Join(root, "pom.xml"))
	if m == nil {
		t.Fatal("the pom was not read")
	}
	c := effectiveForTest(tree, m)
	for _, q := range []struct{ group, artifact, want string }{{"g", "a:b", "3"}, {"g:a", "b", "3"}, {"g", "b:c", "4"}, {"g:b", "c", "4"}} {
		if v, found, _, _, _, _ := c.managedVersion(&mvnReading{}, q.group, q.artifact, pomDepKind{}); !found || v != q.want {
			t.Errorf("%q : %q is managed at %q (found %v), want %q", q.group, q.artifact, v, found, q.want)
		}
	}
}
