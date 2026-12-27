// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/pkgid"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// A pom's own coordinates (PomOwnCoordinates) against Maven. The poms and
// what Maven printed for each are in pom_coordinates_cases_test.go.

func checkPomOwn(t *testing.T, c pomOwnCase) {
	t.Helper()
	group, artifact, ok := PomOwnCoordinates(c.pom)
	if group != c.group || artifact != c.artifact || ok != c.ok {
		t.Errorf("%s (%s): coordinates = (%q, %q, %v), want (%q, %q, %v). Maven printed: %s",
			c.name, c.what, group, artifact, ok, c.group, c.artifact, c.ok, c.maven)
	}
	// The reason is the one the tables give: none for a pom with a name.
	want, listed := pomOwnWhy[c.name]
	if listed == c.ok {
		t.Errorf("%s: a pom with no name, and only such a pom, has its reason in pomOwnWhy (listed: %v, named: %v)", c.name, listed, c.ok)
	}
	if _, _, why := PomOwnName(c.pom); why != want {
		t.Errorf("%s (%s): the reason is %q, want %q. Maven printed: %s", c.name, c.what, why, want, c.maven)
	}
}

func TestPomOwnCoordinatesAreWhatMavenNamesTheProject(t *testing.T) {
	srctest.MinCount(t, "poms Maven names", len(pomOwnNamed), 46)
	for _, c := range pomOwnNamed {
		if !c.ok || !strings.Contains(c.maven, "< "+c.group+":"+c.artifact+" >") {
			t.Errorf("%s: the row wants (%q, %q, %v), which is not the project line Maven printed (%s)", c.name, c.group, c.artifact, c.ok, c.maven)
		}
		checkPomOwn(t, c)
	}
}

// The module of a multi-module build, which is what the rule is for: its
// group is its parent's, and no part of its name comes from the dependency
// written first.
func TestPomOwnCoordinatesOfAModuleThatInheritsItsGroup(t *testing.T) {
	for _, c := range pomOwnNamed {
		if c.name != "keycloak" {
			continue
		}
		group, artifact, ok := PomOwnCoordinates(c.pom)
		if group == "org.jboss.logging" {
			t.Fatalf("group = %q: the first dependency's group, which the module does not have", group)
		}
		if group != "org.keycloak" || artifact != "keycloak-services" || !ok {
			t.Errorf("coordinates = (%q, %q, %v), want org.keycloak, keycloak-services. Maven printed: %s", group, artifact, ok, c.maven)
		}
		return
	}
	t.Fatal("the keycloak case is gone from the table")
}

func TestPomOwnCoordinatesWithholdWhatIsNotDecidedHere(t *testing.T) {
	srctest.MinCount(t, "poms Maven names and the reader does not", len(pomOwnNotDecided), 11)
	for _, c := range pomOwnNotDecided {
		if c.ok || !strings.Contains(c.maven, "< ") {
			t.Errorf("%s: a row of this table is a pom Maven names (%s) and the reader does not", c.name, c.maven)
		}
		checkPomOwn(t, c)
	}
}

func TestPomOwnCoordinatesWithholdWhatMavenRefuses(t *testing.T) {
	srctest.MinCount(t, "poms Maven refuses", len(pomOwnRefused), 52)
	for _, c := range pomOwnRefused {
		if c.ok || strings.Contains(c.maven, "< ") {
			t.Errorf("%s: a row of this table is a pom Maven refuses (%s), with no name", c.name, c.maven)
		}
		checkPomOwn(t, c)
	}
}

// Poms Maven refuses for a reason the reader does not look for. The answer
// is pinned so that a change to it is seen; in each it is what the
// project's own elements say, never a coordinate of another element.
func TestPomOwnCoordinatesKnownDifferencesFromMaven(t *testing.T) {
	srctest.MinCount(t, "known differences", len(pomOwnKnownDifferences), 9)
	for _, c := range pomOwnKnownDifferences {
		if strings.Contains(c.maven, "< ") {
			t.Errorf("%s: a row of this table is a pom Maven refuses (%s)", c.name, c.maven)
		}
		checkPomOwn(t, c)
	}
}

// Shapes Maven was not asked about: each follows from the XML grammar or
// from a case above, and each is a pom with no name.
func TestPomOwnCoordinatesOfADocumentThatIsNoPom(t *testing.T) {
	const coordinates = "<groupId>g</groupId><artifactId>a</artifactId>"
	for what, doc := range map[string]string{
		"nothing":                              "",
		"white space":                          " \r\n\t",
		"words":                                "not a pom",
		"a comment that does not end":          "<!-- <project>" + coordinates + "</project>",
		"an instruction that does not end":     "<?xml version=\"1.0\" <project>" + coordinates + "</project>",
		"a document type that does not end":    "<!DOCTYPE project",
		"a root tag that does not end":         "<project",
		"a root whose name only starts so":     "<projects>" + coordinates + "</projects>",
		"a root in capitals":                   "<PROJECT>" + coordinates + "</PROJECT>",
		"an HTML page":                         "<!DOCTYPE html>\n<html><body><project>" + coordinates + "</project></body></html>",
		"a CDATA section in place of the root": "<![CDATA[<project>" + coordinates + "</project>]]>",
		"an empty parent and no group":         "<project><parent/><artifactId>a</artifactId></project>",
		"a group of white space":               "<project><groupId> \n </groupId><artifactId>a</artifactId></project>",
		"one end tag that closes nothing":      "<project><description>x</p></description>" + coordinates + "</project>",
		"an element that never closes":         "<project><description>x<br></description>" + coordinates + "</project>",
		"a name longer than the grammar takes": "<project><groupId>" + strings.Repeat("g", pkgid.MaxNameBytes) + "</groupId><artifactId>a</artifactId></project>",
		"a byte-order mark after a comment":    "<!-- c -->\xef\xbb\xbf<project>" + coordinates + "</project>",
		"a root that is closed by another":     "<project>" + coordinates + "</projects>",
		"a root that never closes":             "<project>" + coordinates,
		"an end tag and nothing else":          "</project>",
		"a tag cut short after the root":       "<project>" + coordinates + "</project><",
		"a comment cut short after the root":   "<project>" + coordinates + "</project><!-- c",
		"an end tag after the root":            "<project>" + coordinates + "</project></project>",
		"a document type after the root":       "<project>" + coordinates + "</project><!DOCTYPE project>",
		"a group cut short by another's end":   "<project><groupId>g</artifactId><artifactId>a</artifactId></project>",
		"a parent's group outside its parent":  "<project><parent></parent><x><parent><groupId>g</groupId></parent></x><artifactId>a</artifactId></project>",
		"a group two levels inside the parent": "<project><parent><x><groupId>g</groupId></x></parent><artifactId>a</artifactId></project>",
	} {
		if group, artifact, ok := PomOwnCoordinates(doc); group != "" || artifact != "" || ok {
			t.Errorf("%s: coordinates = (%q, %q, %v), want none", what, group, artifact, ok)
		}
	}
}

// Every reason a pom has no name is one of the fixed vocabulary, every
// value of the vocabulary has a pom in the tables, and a pom with a name
// has none. The distribution scanner counts the values in its log.
func TestPomOwnNameSaysWhyInAFixedVocabulary(t *testing.T) {
	known := map[PomNoName]bool{}
	for _, why := range PomNoNames {
		if why == PomNamed || known[why] {
			t.Errorf("PomNoNames holds %q twice, or the value of a pom with a name", why)
		}
		known[why] = true
	}
	srctest.MinCount(t, "reasons", len(known), 7)
	cases := map[string]pomOwnCase{}
	for _, table := range [][]pomOwnCase{pomOwnNamed, pomOwnNotDecided, pomOwnRefused, pomOwnKnownDifferences} {
		for _, c := range table {
			if _, twice := cases[c.name]; twice {
				t.Errorf("%s: two rows of one name", c.name)
			}
			cases[c.name] = c
		}
	}
	seen := map[PomNoName]int{}
	for name, want := range pomOwnWhy {
		c, has := cases[name]
		if !has {
			t.Errorf("pomOwnWhy names %q, which is no row of the tables", name)
			continue
		}
		if !known[want] {
			t.Errorf("%s: the reason %q is not one of PomNoNames", name, want)
		}
		if _, _, why := PomOwnName(c.pom); why == want {
			seen[why]++
		}
	}
	for _, why := range PomNoNames {
		if seen[why] == 0 {
			t.Errorf("no pom of the tables is given the reason %q", why)
		}
	}
	// The order the reasons are looked for in, the two the grammar decides
	// told apart by the text of the parts, and where a NUL makes a text one
	// that is not decoded: among its first four bytes, and nowhere else.
	for doc, want := range map[string]PomNoName{
		"<project><groupId>${g}</groupId><artifactId>a</artifactId></project>":            PomProperty,
		"<project><groupId>g</groupId><artifactId>a-${x}</artifactId></project>":          PomProperty,
		"<project><groupId>g</groupId><artifactId>a$x</artifactId></project>":             PomNotAPackageName,
		"<project><groupId>g</groupId><artifactId>${a}</artifactId><x></y></project>":     PomNotWellFormed,
		"<project><groupId>g</groupId><groupId>${g}</groupId></project>":                  PomWrittenTwice,
		"<project><groupId>g</groupId><groupId>h</groupId><artifactId>a</artifactId></x>": PomNotWellFormed,
		"<settings><groupId>g</groupId><groupId>h</groupId></settings>":                   PomNotAProject,
		"<project><groupId>${g}</groupId></project>":                                      PomNoCoordinates,
		"\x00<project><groupId>g</groupId><artifactId>a</artifactId></project>":           PomNotDecodable,
		"<pr\x00ject><groupId>g</groupId><artifactId>a</artifactId></pr\x00ject>":         PomNotDecodable,
		"<project><groupId>g</groupId><artifactId>a\x00</artifactId></project>":           PomNamed,
		"<project>\x00<groupId>g</groupId><artifactId>a</artifactId></project>":           PomNamed,
		"<project><groupId>g</groupId><artifactId>a</artifactId></project>\n<!-- c -->\n": PomNamed,
	} {
		if _, _, why := PomOwnName(doc); why != want {
			t.Errorf("%q: the reason is %q, want %q", doc, why, want)
		}
	}
}

// The name is cut out of the text by pomOwnElements and the dependency rows
// by pomChildTexts. Both walk the text with pomNextMarkup. For every pom of
// the tables and of the Maven corpus that is one well-formed project with
// no element of its name written twice, the two give the same texts for the
// project's groupId and artifactId and for its parent's groupId, and so the
// same name: two readers of one grammar that disagreed would read one pom
// two ways.
func TestPomOwnNameAgreesWithTheDirectChildReader(t *testing.T) {
	poms := map[string]string{}
	for _, table := range [][]pomOwnCase{pomOwnNamed, pomOwnNotDecided, pomOwnRefused, pomOwnKnownDifferences} {
		for _, c := range table {
			poms["case "+c.name] = c.pom
		}
	}
	for _, c := range loadCorpus(t, filepath.Join("testdata", "maven_corpus")) {
		for path, content := range c.Files {
			if base := filepath.Base(path); base == "pom.xml" || strings.HasSuffix(base, ".pom") {
				poms[content] = content
			}
		}
	}
	wellFormed, named, nested := 0, 0, 0
	for what, pom := range poms {
		doc := string(decodeManifestBytes([]byte(pom)))
		own, why := pomOwnElements(doc)
		if why != PomNamed {
			continue
		}
		wellFormed++
		root, _ := pomProlog(doc)
		project := pomChildTexts(doc[root.at:])
		parent := pomChildTexts("<parent>" + project["parent"] + "</parent>")
		for element, pair := range map[string][2]string{
			"the project's groupId":    {own.group.text, project["groupId"]},
			"the project's artifactId": {own.artifact.text, project["artifactId"]},
			"the parent's groupId":     {own.parentGroup.text, parent["groupId"]},
		} {
			if pair[0] != pair[1] {
				t.Errorf("%.60q: %s is %q, and the direct-child reader gives %q", what, element, pair[0], pair[1])
			}
			if strings.Contains(pair[0], "</") {
				nested++
			}
		}
		group, artifact, why := PomOwnName(pom)
		if why != PomNamed {
			continue
		}
		named++
		written, has := project["groupId"]
		if !has {
			written = parent["groupId"]
		}
		if g, a := pomCharData(written), pomCharData(project["artifactId"]); g != group || a != artifact {
			t.Errorf("%.60q: the name is %q:%q, and the direct children of the root give %q:%q", what, group, artifact, g, a)
		}
	}
	srctest.MinCount(t, "well-formed poms compared", wellFormed, 1000)
	srctest.MinCount(t, "of them, with a name", named, 950)
	srctest.MinCount(t, "texts compared that hold an element", nested, 1)
}

// What may stand before the root, and that the root is found at its own
// first byte.
func TestPomPrologPassesOverWhatMayStandBeforeTheRoot(t *testing.T) {
	const root = "<project a=\"1\">x</project>\n"
	for what, prolog := range map[string]string{
		"nothing":                              "",
		"the XML declaration":                  "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n",
		"comments":                             "<!-- one --> \t<!-- two: <project> -->\r\n",
		"a document type":                      "<!DOCTYPE project>\n",
		"a document type with an empty subset": "<!DOCTYPE project [ ]>\n",
		"every one of them":                    "<?xml version=\"1.0\"?>\n<!-- c -->\n<?other pi?>\n<!DOCTYPE project SYSTEM \"maven.dtd\">\n<!-- d -->\n",
		"a second instruction":                 "<?xml version=\"1.0\"?><?xml-stylesheet href=\"a>b.xsl\"?>",
		"white space of a kind":                " \t\r\n",
		"an empty comment":                     "<!---->",
		"a comment opened <!-->":               "<!--> <project>fake</project> -->\n",
		"a comment opened <!--->":              "<!---> <project>fake</project> -->\n",
		"an instruction with a short name":     "<?x?>",
	} {
		if tag, why := pomProlog(prolog + root); tag.at != len(prolog) || tag.name != "project" || why != PomNamed {
			t.Errorf("%s: the root is %q at %d (%q), want project at %d", what, tag.name, tag.at, why, len(prolog))
		}
	}
	for what, doc := range map[string]string{
		"nothing at all":                    "",
		"white space and no root":           " \r\n\t",
		"words before the root":             "words " + root,
		"a byte-order mark left in":         "\xef\xbb\xbf" + root,
		"a byte-order mark after a comment": "<!-- c -->\xef\xbb\xbf" + root,
		"a document type with a subset":     "<!DOCTYPE project [<!ENTITY g \"x\">]>" + root,
		"a document type with a quoted >":   "<!DOCTYPE project SYSTEM \"a>b.dtd\">" + root,
		"a document type that does not end": "<!DOCTYPE project",
		"a comment that does not end":       "<!-- " + root,
		"a comment opened <!--> and no end": "<!-->" + root,
		"an instruction that does not end":  "<?xml version=\"1.0\" " + root,
		"an instruction opened <?> alone":   "<?>" + root,
		"an instruction opened <?>, ended":  "<?> ?>" + root,
		"an instruction opened <??>":        "<??>" + root,
		"an instruction named after a gap":  "<? x?>" + root,
		"an end tag":                        "</pom>" + root,
		"a CDATA section":                   "<![CDATA[x]]>" + root,
		"a root tag that does not end":      "<project",
	} {
		if tag, why := pomProlog(doc); why != PomNotWellFormed {
			t.Errorf("%s: the root is %q at %d and the reason %q, want %q", what, tag.name, tag.at, why, PomNotWellFormed)
		}
	}
}

// The coordinates are the tree reader's: for every pom of the Maven corpus
// that the tree reader decodes, the project's group (its own, else its
// parent's) and artifact are the ones given here, and a pair the decode
// gives that is no package name is withheld here. Two readers of one fact
// that disagreed would name a module one way for the dependency scan and
// another way for the repository's own packages.
//
// The decode cannot tell a <groupId> written empty from none; the corpus
// holds no pom whose project writes one, and such a pom would have to be
// left out of this comparison (Maven refuses it, and so does the reader).
func TestPomOwnCoordinatesAgreeWithTheTreeReader(t *testing.T) {
	seen := map[string]bool{}
	decoded, named, inherited, unread := 0, 0, 0, 0
	for _, c := range loadCorpus(t, filepath.Join("testdata", "maven_corpus")) {
		for path, content := range c.Files {
			if base := filepath.Base(path); base != "pom.xml" && !strings.HasSuffix(base, ".pom") {
				continue
			}
			if seen[content] {
				continue
			}
			seen[content] = true
			m, err := decodePom(content, path)
			if err != nil {
				unread++
				continue
			}
			decoded++
			wantGroup := m.group
			if wantGroup == "" && m.parent != nil {
				wantGroup = m.parent.group
			}
			wantArtifact := m.artifact
			wantOK := pkgid.ValidName(pomNameManager, wantGroup+":"+wantArtifact)
			if !wantOK {
				wantGroup, wantArtifact = "", ""
			}
			group, artifact, ok := PomOwnCoordinates(content)
			if group != wantGroup || artifact != wantArtifact || ok != wantOK {
				t.Errorf("%s case %d, %s: coordinates = (%q, %q, %v); the tree reader's model gives (%q, %q, %v)",
					c.Source, c.Index, path, group, artifact, ok, wantGroup, wantArtifact, wantOK)
			}
			if ok {
				named++
				if m.group == "" {
					inherited++
				}
			}
		}
	}
	// The comparison is of something: poms that are read, most of them
	// named, and enough of them modules that take their parent's group.
	srctest.MinCount(t, "distinct corpus poms the tree reader decodes", decoded, 1000)
	srctest.MinCount(t, "of them, named", named, 900)
	srctest.MinCount(t, "of them, named with the parent's group", inherited, 150)
	t.Logf("%d distinct poms decoded, %d named (%d with the parent's group); %d the tree reader does not read", decoded, named, inherited, unread)
}

// Each hostile shape is read to its end inside the deadline: the document
// is read once, whatever it holds. The shapes are pomHostileSize long:
// without the race detector, where the time is judged, sixteen times the
// largest file the distribution scanner hands over, so that a reader whose
// work grew with the square of the length (one that looked again from the
// start at every tag, or at every open element for every tag) would be far
// past the deadline, where a megabyte of such a shape could still pass.
func TestPomOwnCoordinatesReadsAHostileDocumentToItsEnd(t *testing.T) {
	const size = pomHostileSize
	const coordinates = "<groupId>g</groupId><artifactId>a</artifactId>"
	const project = "<project>" + coordinates + "</project>"
	for _, c := range []struct {
		what, doc string
		named     bool
	}{
		{"opening brackets and nothing else", strings.Repeat("<", size), false},
		{"tags that open a quote and never end", strings.Repeat("<a \"", size/4), false},
		{"comments before the root", strings.Repeat("<!---->", size/7) + project, true},
		{"comments opened <!--> before the root", strings.Repeat("<!--> -->", size/9) + project, true},
		{"comment openers <!-->, the last with no end, before the root", strings.Repeat("<!--><!-->", size/10) + "<!-->" + project, false},
		{"instructions before the root", strings.Repeat("<?p?>", size/5) + project, true},
		{"instruction openers <?>, the last with no end, before the root", strings.Repeat("<?><?>", size/6) + "<?>" + project, false},
		{"document types before the root", strings.Repeat("<!DOCTYPE p>", size/12) + project, true},
		{"elements that never close", "<project>" + strings.Repeat("<a>", size/3), false},
		{"elements nested to the end, then closed", "<project>" + strings.Repeat("<a>", size/7) + strings.Repeat("</a>", size/7) + coordinates + "</project>", true},
		{"elements nested to the end, closed by another name", "<project>" + strings.Repeat("<a>", size/7) + strings.Repeat("</b>", size/7) + coordinates + "</project>", false},
		{"end tags that close nothing", "<project>" + strings.Repeat("</a>", size/4) + project, false},
		{"empty elements, then the coordinates", "<project>" + strings.Repeat("<a/>", size/4) + coordinates + "</project>", true},
		{"dependencies, then the coordinates", "<project>" + strings.Repeat("<dependency><groupId>x</groupId><artifactId>y</artifactId></dependency>", size/70) + coordinates + "</project>", true},
		{"the group written again and again", "<project>" + strings.Repeat("<groupId>g</groupId>", size/20) + "<artifactId>a</artifactId></project>", false},
		{"parents, each with a group", "<project>" + strings.Repeat("<parent><groupId>g</groupId></parent>", size/37) + "<artifactId>a</artifactId></project>", false},
		{"CDATA sections that never end", "<project>" + strings.Repeat("<![CDATA[", size/9), false},
		{"one group as long as the document", "<project><groupId>" + strings.Repeat("g", size) + "</groupId><artifactId>a</artifactId></project>", false},
		{"one group of references as long as the document", "<project><groupId>" + strings.Repeat("&amp;", size/5) + "</groupId><artifactId>a</artifactId></project>", false},
		{"comments after the root", project + strings.Repeat("<!-- c -->", size/10), true},
		{"words after the root", project + strings.Repeat("x", size), false},
		{"roots after the root", strings.Repeat(project, size/len(project)), false},
		{"UTF-16 with its byte-order mark", "\xff\xfe" + pomCaseWide(2, false, project+strings.Repeat("<!-- c -->", size/20)), true},
		{"UTF-16 with no byte-order mark", pomCaseWide(2, false, strings.Repeat(project, size/(2*len(project)))), false},
	} {
		start := time.Now()
		group, artifact, ok := PomOwnCoordinates(c.doc)
		// The time is judged only without the race detector
		// (pomHostileDeadline says why and where).
		if took := time.Since(start); !raceEnabled && took > pomHostileDeadline {
			t.Errorf("%s: %v for %d bytes, more than %v", c.what, took, len(c.doc), pomHostileDeadline)
		}
		if c.named && (group != "g" || artifact != "a" || !ok) {
			t.Errorf("%s: coordinates = (%.20q, %.20q, %v), want g, a", c.what, group, artifact, ok)
		}
		if !c.named && (group != "" || artifact != "" || ok) {
			t.Errorf("%s: coordinates = (%.20q, %.20q, %v), want none", c.what, group, artifact, ok)
		}
	}
}
