// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// The names the dependency-name inventory takes from a pom are decided as
// its rows are. The rows of a pom the tree decodes (decodePom) are read by
// the staged reader, whose walk stops at markup that does not end
// (pomDependencies); the rows of a text it does not decode, by the reader
// of a pom's text, whose walk reads on behind such markup (pomTextOf). The
// names are taken by the same walk as the rows, chosen by the same
// question, so every name of a pom that has rows is the artifactId of a
// <dependency> the row reader read too. (A pom longer than the tree's
// bound on a build file has no rows and still has names; and the bound is
// on the file's bytes for the rows and on the text for the names, which
// differ for a UTF-16 pom: parsePomXML has both.)
//
// Each "maven" is what Maven 3.10.3 says of the file. The cases are the
// ones this rule has been wrong on, one way or the other: a name lost
// where the row was read (the walk that stops, used for every file), a
// name from the value of an entity of the document type on a pom the tree
// decodes (the walk that reads on, used for every file, or whenever the
// other stopped), and rows lost where a document type was passed over by
// a rule of this reader's own.

// pomNamesAndRows are the names of a pom's text and the artifacts of the
// rows read from the same text as a file of a clone, and whether the tree
// decodes it.
func pomNamesAndRows(t *testing.T, text string) (names, rows []string, decoded bool) {
	t.Helper()
	root := writeTree(t, map[string]string{"pom.xml": text})
	w := NewWalk(root, nil)
	decoded = w.pom.model(filepath.Join(root, "pom.xml")) != nil
	for _, d := range w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		rows = append(rows, d.Name[strings.LastIndex(d.Name, ":")+1:])
	}
	return parsePomXML(text), rows, decoded
}

const (
	namesHead = `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>svc</artifactId><version>1.0</version>`
	// namesEvil is a dependency written where it is no element of the pom.
	namesEvil = `<dependency><groupId>org.dep</groupId><artifactId>evil</artifactId><version>1</version></dependency>`
)

func namesDep(artifact, version string) string {
	return `<dependency><groupId>org.dep</groupId><artifactId>` + artifact + `</artifactId>` + version + `</dependency>`
}

func TestTheNamesOfAPomAreTheNamesOfTheRowsReadFromIt(t *testing.T) {
	head, dep, evil := namesHead, namesDep, namesEvil
	v1, v2 := "<version>1.0</version>", "<version>2.0</version>"
	for _, c := range []struct {
		name, maven, text string
		want              []string
		// decoded: the tree decodes the text.
		decoded bool
	}{
		// Texts the tree does not decode: both read by the walk that reads on.
		{"an instruction with an apostrophe inside the document type", "BUILD SUCCESS",
			"<?xml version=\"1.0\"?>\n<!DOCTYPE project [ <?note it is Bob's ?> ]>\n" + head + "\n<dependencies>\n" + dep("one", v1) + "\n</dependencies>\n</project>\n",
			[]string{"one"}, false},
		{"the same on one line, the dependency with no version", "refused: 'dependencies.dependency.version' for org.dep:one:jar is missing",
			"<!DOCTYPE project [ <?note it is Bob's ?> ]>\n" + head + "<dependencies>" + dep("one", "") + "</dependencies></project>",
			[]string{"one"}, false},
		{"the same, and a second apostrophe further on", "refused: Non-parseable POM, Duplicated tag: 'dependencies'",
			"<!DOCTYPE project [ <?note Bob's ?> ]>\n" + head + "<dependencies>" + dep("one", "") + "</dependencies><description>it's</description><dependencies>" + dep("two", "") + "</dependencies></project>",
			[]string{"one", "two"}, false},
		{"a less-than sign and an apostrophe in a description, on lines of their own", "refused: Non-parseable POM, unexpected character in markup",
			head + "\n<description>use when x < y; it's faster</description>\n<dependencies>\n" + dep("one", v1) + "\n</dependencies>\n</project>\n",
			[]string{"one"}, false},
		{"the same on one line, two dependencies", "refused: Non-parseable POM, unexpected character in markup",
			head + "<description>x < y's</description><dependencies>" + dep("one", v1) + dep("two", v2) + "</dependencies></project>",
			[]string{"one", "two"}, false},
		{"a CDATA section that never ends, before the dependencies", "refused: Non-parseable POM, CDATA section ... was not closed",
			head + "<description><![CDATA[ never ends </description><dependencies>" + dep("one", v1) + "</dependencies></project>",
			[]string{"one"}, false},
		{"an XML declaration that never ends", "refused: Non-parseable POM, unexpected character <",
			"<?xml version=\"1.0\"\n" + head + "<dependencies>" + dep("one", v1) + "</dependencies></project>",
			[]string{"one"}, false},
		// The walk that reads on is handed the text with its comments
		// taken out, as the rows' is: a dependency someone commented out
		// is no name.
		{"a text the tree does not decode, with a dependency in a comment", "refused: Non-parseable POM, unexpected character in markup",
			head + "<description>x < y's</description><dependencies>" + dep("one", v1) + "<!-- " + dep("gone", v1) + " --></dependencies></project>",
			[]string{"one"}, false},
		// And a comment that never ends takes the rest of the text with it
		// when the comments are taken out, for the rows and so for the
		// names: read with its comments, the walk that reads on goes past
		// the opener and finds the dependency.
		{"a text the tree does not decode, a comment that never ends before the dependencies", "refused: Non-parseable POM",
			head + "<description>x < y's</description><!-- never ends <dependencies>" + dep("one", v1) + "</dependencies></project>",
			nil, false},

		// Poms the tree decodes: both read by the staged walk.
		{"a well-formed pom", "BUILD SUCCESS",
			head + "<dependencies>" + dep("one", v1) + dep("two", v2) + "</dependencies></project>",
			[]string{"one", "two"}, true},
		{"an entity's value holds a dependency", "BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [\n<!ENTITY e \"" + evil + "\">\n]>\n" + head + "\n<dependencies>\n" + dep("one", v1) + "\n</dependencies>\n</project>\n",
			[]string{"one"}, true},
		{"the same on one line", "BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [ <!ENTITY e \"" + evil + "\"> ]>" + head + "<dependencies>" + dep("one", v1) + "</dependencies></project>",
			[]string{"one"}, true},
		{"a parameter entity's value holds a dependency, behind a comment", "BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [\n<!-- x -->\n<!ENTITY % pe \"" + evil + "\">\n]>\n" + head + "<dependencies>" + dep("one", v1) + "</dependencies></project>",
			[]string{"one"}, true},
		{"an entity's value holds a dependency, and the pom has none", "BUILD SUCCESS, no dependency",
			"<!DOCTYPE project [\n<!ENTITY e \"" + evil + "\">\n]>\n" + head + "</project>\n",
			nil, true},
		// The staged walk stops at the lone "<" behind the root, and the
		// tree decodes the text all the same (what stands behind the root
		// is not read by it). The names are the staged walk's: taken by
		// the walk that reads on, the entity's value gave one.
		{"an entity's value holds a dependency, and a lone less-than sign ends the file", "BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [ <!ENTITY e \"" + evil + "\"> ]>\n" + head + "<dependencies>" + dep("one", v1) + "</dependencies></project>\n<",
			[]string{"one"}, true},
		// A comment of the document type that holds a square bracket, and
		// an entity whose value is one: the declaration is read as it
		// always was, and the pom behind it has its rows. (Passed over by
		// a count of square brackets made after the comments were taken
		// out, the count stayed open and the pom's body went with it.)
		{"a square bracket in an entity's value and one in a comment of the document type", "BUILD SUCCESS, the dependencies are one and two",
			"<!DOCTYPE project [\n<!ENTITY a \"[\">\n<!-- ] -->\n]>\n" + head + "<dependencies>" + dep("one", v1) + dep("two", "<version>(,1.0]</version>") + "</dependencies></project>",
			[]string{"one", "two"}, true},
		{"a document type with no declarations of its own", "BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project>\n" + head + "<dependencies>" + dep("one", v1) + "</dependencies></project>",
			[]string{"one"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			names, rows, decoded := pomNamesAndRows(t, c.text)
			if decoded != c.decoded {
				t.Fatalf("the tree decodes the text = %v, want %v (the fixture moved)", decoded, c.decoded)
			}
			if !reflect.DeepEqual(names, c.want) {
				t.Errorf("the names are %q, want %q (Maven: %s)", names, c.want, c.maven)
			}
			if !reflect.DeepEqual(names, rows) {
				t.Errorf("the names are %q and the rows read from the file are for %q; want them alike", names, rows)
			}
		})
	}
}

// What stands inside a document type declaration is read as a tag that
// ends at its first ">" outside quotes, and as content behind it (0.30.3
// walked it as content too, by its own rules, and is right in two of these
// shapes where this reader is not). Maven reads none of it. These are the differences
// that leaves, each with what Maven 3.10.3 reads, pinned so that a change
// of any of them is seen. All are texts written to be misread; none was
// found in a real pom. In every one the names are the names of the rows.
func TestTheKnownDifferencesOfADocumentTypeDeclaration(t *testing.T) {
	head, dep, evil := namesHead, namesDep, namesEvil
	one := "<dependencies>" + dep("one", "<version>1.0</version>") + "</dependencies></project>"
	for _, c := range []struct {
		name, maven, text string
		// rows is what the reader stores, the names with them.
		rows    []string
		decoded bool
	}{
		{"an instruction of the document type holds a greater-than sign, then a dependency",
			"BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [\n<?x > \n" + evil + "\n?>\n]>\n" + head + one,
			[]string{"evil", "one"}, true},
		{"the same, and the pom has no dependency",
			"BUILD SUCCESS, no dependency",
			"<!DOCTYPE project [\n<?x > \n" + evil + "\n?>\n]>\n" + head + "</project>",
			[]string{"evil"}, true},
		{"a decoy project between two comments of the document type that hold square brackets",
			"BUILD SUCCESS, the dependency is one (the project behind the declaration)",
			"<!DOCTYPE project [ <!-- [ --> ]>\n" + head + "<dependencies>" + evil + "</dependencies></project>\n<!-- ] -->\n" + head + one,
			[]string{"evil", "one"}, true},
		// The comment's opener in the quotes is taken for a comment that
		// never ends when the comments are taken out of the text, and the
		// rest of the document goes with it (xmlWithout).
		{"an entity whose value is a comment's opener",
			"BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [\n<!ENTITY c \"<!--\">\n]>\n" + head + one,
			nil, true},
		{"a text the tree does not decode, an entity's value holds a dependency",
			"BUILD SUCCESS, the dependency is one",
			"<!DOCTYPE project [ <?note it is Bob's ?> <!ENTITY e \"" + evil + "\"> ]>\n" + head + one,
			[]string{"evil", "one"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			names, rows, decoded := pomNamesAndRows(t, c.text)
			if decoded != c.decoded {
				t.Errorf("the tree decodes the text = %v, want %v", decoded, c.decoded)
			}
			if !reflect.DeepEqual(rows, c.rows) {
				t.Errorf("the rows are for %q; today's answer is %q (Maven: %s). If this changed, a known difference is gone or new: correct the test and the page", rows, c.rows, c.maven)
			}
			if !reflect.DeepEqual(names, rows) {
				t.Errorf("the names are %q and the rows are for %q; want them alike", names, rows)
			}
		})
	}
}

// An opening tag in such an instruction opens its element for the pom
// behind the declaration too. Here a <dependencyManagement> is opened in
// the instruction; the pom's own, opened and closed once, then never ends,
// and its entry is stored as a dependency. Maven 3.10.3 builds the pom:
// two is an entry of dependencyManagement and one the only dependency.
func TestAnOpeningTagInADocumentTypesInstructionShiftsTheSpans(t *testing.T) {
	text := "<!DOCTYPE project [ <?x > <dependencyManagement> ?> ]>\n" + namesHead +
		"<dependencyManagement><dependencies>" + namesDep("two", "<version>1.0</version>") + "</dependencies></dependencyManagement>" +
		"<dependencies>" + namesDep("one", "<version>1.0</version>") + "</dependencies></project>"
	root := writeTree(t, map[string]string{"pom.xml": text})
	entries := map[string]bool{}
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		entries[d.Name] = d.ManagedEntry
	}
	if want := map[string]bool{"org.dep:two": false, "org.dep:one": false}; !reflect.DeepEqual(entries, want) {
		t.Errorf("the rows, each with whether it is an entry: %v; today's answer is %v (Maven: two is an entry). If this changed, a known difference is gone or new: correct the test and the page", entries, want)
	}
}

// A pom the tree does not decode is read by its text alone, and that
// reader stores the scope AS WRITTEN: it maps the text of <scope> by the
// one rule (mvnRowScope), does not put a property's value in its place,
// and gives a dependency that writes no scope none from
// dependencyManagement. Maven 3.10.3, for the GBK pom whose dependency
// writes <scope>${s}</scope> under <s>test</s>: "s1:lib:jar:1.0 [test]";
// stored here as runtime, the side that shows a finding.
func TestTheTextReaderStoresAScopeAsWritten(t *testing.T) {
	dep := func(artifact, inner string) string {
		return `<dependency><groupId>g</groupId><artifactId>` + artifact + `</artifactId><version>1.0</version>` + inner + `</dependency>`
	}
	text := "<?xml version=\"1.0\" encoding=\"GBK\"?>\n<!-- \xd6\xd0\xce\xc4 -->\n" +
		`<project><groupId>s1</groupId><artifactId>app</artifactId><version>1.0</version><properties><s>test</s></properties>` +
		`<dependencyManagement><dependencies>` + dep("managed", "<scope>test</scope>") + `</dependencies></dependencyManagement>` +
		`<dependencies>` + dep("by-property", "<scope>${s}</scope>") + dep("written-test", "<scope>test</scope>") +
		dep("written-provided", "<scope>provided</scope>") + dep("written-compile-only", "<scope>compile-only</scope>") +
		`<dependency><groupId>g</groupId><artifactId>managed</artifactId></dependency></dependencies></project>`
	root := writeTree(t, map[string]string{"pom.xml": text})
	w := NewWalk(root, nil)
	if w.pom.model(filepath.Join(root, "pom.xml")) != nil {
		t.Fatal("the tree decodes the GBK pom: this test is of the reader of a text it does not (the fixture moved)")
	}
	got := map[string]string{}
	for _, d := range w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		if !d.ManagedEntry {
			got[d.Name] = d.Type
		}
	}
	want := map[string]string{
		"g:by-property":          "runtime", // Maven: [test]
		"g:written-test":         "test",
		"g:written-provided":     "build",
		"g:written-compile-only": "build",
		"g:managed":              "runtime", // Maven: [test], the entry's scope
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the scopes stored are %v, want %v", got, want)
	}
}

// Every name of a pom the row reader reads (one inside the tree's bound on
// a build file) is the artifactId of a <dependency> element the row
// reader read from the same text: the staged reader's scan of a text the
// tree decodes (pomScanRows), the walk of the reader of a pom's text
// otherwise. Over every pom of the package's corpus and the texts of the
// tests above. (The rows can be fewer than the elements: a dependency
// whose coordinates cannot be made out is no row, and is logged; and a
// name is kept as written where the row has a property's value in it. So
// the names are held to the elements, in their order.)
func TestEveryNameOfAPomIsOfADependencyTheRowReaderRead(t *testing.T) {
	texts := map[string]string{
		"a text the tree does not decode":             namesHead + "<description>x < y's</description><dependencies>" + namesDep("one", "") + namesDep("two", "") + "</dependencies></project>",
		"an entity's value holds a dependency":        "<!DOCTYPE project [ <!ENTITY e \"" + namesEvil + "\"> ]>" + namesHead + "<dependencies>" + namesDep("one", "") + "</dependencies></project>",
		"the same, and a lone less-than sign":         "<!DOCTYPE project [ <!ENTITY e \"" + namesEvil + "\"> ]>" + namesHead + "<dependencies>" + namesDep("one", "") + "</dependencies></project>\n<",
		"an instruction in the document type":         "<!DOCTYPE project [\n<?x > \n" + namesEvil + "\n?>\n]>\n" + namesHead + "<dependencies>" + namesDep("one", "") + "</dependencies></project>",
		"an empty artifactId and one with an element": namesHead + "<dependencies>" + namesDep("", "") + namesDep("<b>x</b>", "") + namesDep("one", "") + "</dependencies></project>",
	}
	poms, undecoded := 0, 0
	for _, c := range loadCorpus(t, filepath.Join("testdata", "maven_corpus")) {
		for rel, body := range c.Files {
			if strings.HasSuffix(rel, ".xml") {
				texts[c.Source+" "+c.Name+" "+rel] = body
			}
		}
	}
	for label, text := range texts {
		poms++
		stripped := stripXMLComments(text)
		var artifacts []string
		if _, err := decodePom(text, ""); err == nil {
			for _, r := range pomScanRows(stripped) {
				artifacts = append(artifacts, r.artifact)
			}
		} else {
			undecoded++
			for _, d := range pomTextOf(stripped).deps {
				artifacts = append(artifacts, pomCharData(d.children["artifactId"]))
			}
		}
		// The names, in order, among the elements' artifacts, in order.
		at := 0
		for _, name := range parsePomXML(text) {
			for at < len(artifacts) && artifacts[at] != name {
				at++
			}
			if at == len(artifacts) {
				t.Errorf("%s: the name %q is of no dependency the row reader read (its elements: %q; the names: %q)", label, name, artifacts, parsePomXML(text))
				break
			}
			at++
		}
	}
	if poms < 400 || undecoded == 0 {
		t.Errorf("%d poms, %d of them not decoded by the tree: the corpus was not read, or holds no text of the second kind", poms, undecoded)
	}
}

// A zero byte is no character of a pom, and the reader of a pom's text
// takes every one out before it walks the text. The names must be taken
// from the text as that reader walks it: with the zero bytes left in, a
// comment or a section opener written with one in its middle hid a
// dependency from the rows and not from the names, and a tag written with
// one was a row and no name.
func TestTheNamesOfATextWithAZeroByteAreTheNamesOfItsRows(t *testing.T) {
	const head = `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>svc</artifactId><version>1.0</version>`
	const one = `<dependency><groupId>org.dep</groupId><artifactId>one</artifactId><version>1.0</version></dependency>`
	const evil = `<dependency><groupId>org.dep</groupId><artifactId>evil</artifactId><version>6.6</version></dependency>`
	for what, text := range map[string]string{
		"a section opener with a zero byte": head + "<description><![CDATA\x00[ > " + evil + " ]]></description><dependencies>" + one + "</dependencies></project>",
		"a comment written with zero bytes": head + "<dependencies><!-\x00- " + evil + " -\x00->" + one + "</dependencies></project>",
		"a tag written with a zero byte":    head + "<dependencies><depen\x00dency><groupId>org.dep</groupId><artifactId>nul</artifactId><version>1.0</version></depen\x00dency>" + one + "</dependencies></project>",
	} {
		names, rows, decoded := pomNamesAndRows(t, text)
		if decoded {
			t.Errorf("%s: the tree decodes the text; the case is of a text it does not", what)
		}
		if !reflect.DeepEqual(names, rows) {
			t.Errorf("%s: names %q, rows %q; the names of a text are the names of its rows", what, names, rows)
		}
	}
}

// The tree reader decodes no pom longer than MaxBuildFileBytes, and a
// decoding holds many times the text for a pom of many small elements. The
// names of such a text are taken by the walk of the text, without asking
// the decoder: asked, it held 65 times a pom of empty profiles, which let
// one large pom stop the reading of a whole repository's manifests.
func TestTheNamesOfAPomTooLargeForTheTreeAreTakenWithoutDecodingIt(t *testing.T) {
	var b strings.Builder
	b.WriteString(`<project><dependencies><dependency><groupId>g</groupId><artifactId>one</artifactId><version>1</version></dependency></dependencies><profiles>`)
	for int64(b.Len()) <= MaxBuildFileBytes {
		b.WriteString("<profile/>")
	}
	b.WriteString(`</profiles></project>`)
	text := b.String()

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	names := parsePomXML(text)
	runtime.ReadMemStats(&after)

	if !reflect.DeepEqual(names, []string{"one"}) {
		t.Errorf("names %q, want [one]", names)
	}
	// The walk of the text holds a few copies of it (the text without its
	// comments, the text without zero bytes, its pieces). A decoding held
	// 65 times this text.
	if allocated, limit := after.TotalAlloc-before.TotalAlloc, uint64(len(text))*8; allocated > limit {
		t.Errorf("the names of a %d-byte pom allocated %d bytes (%.1f times the text), want at most 8 times: it was decoded", len(text), allocated, float64(allocated)/float64(len(text)))
	}
}

// The bound on the names' question is the tree's bound, with its equality
// side: a text of exactly MaxBuildFileBytes is still asked of the decoder,
// as a shorter one is, and a text one byte longer is not. The pom here
// reads differently by the two walks (a dependency written in an attribute
// behind the root element: the decoder does not read behind the root, the
// walk that stops gives no name for it, the walk that reads on does), so
// the names say which walk was taken.
func TestTheNamesAreDecidedByTheDecoderUpToTheTreesBoundAndNotPastIt(t *testing.T) {
	const open = `<project><dependencies><dependency><groupId>g</groupId><artifactId>one</artifactId><version>1</version></dependency></dependencies>`
	const behind = `</project><x a="<dependency><groupId>g</groupId><artifactId>ghost</artifactId><version>1</version></dependency>`
	of := func(length int64) string {
		return open + strings.Repeat(" ", int(length)-len(open)-len(behind)) + behind
	}
	for _, c := range []struct {
		what   string
		length int64
		want   []string
	}{
		{"a short text", 4096, []string{"one"}},
		{"a text of five eighths of the bound", MaxBuildFileBytes / 8 * 5, []string{"one"}},
		{"a text of exactly the bound", MaxBuildFileBytes, []string{"one"}},
		{"a text one byte over the bound", MaxBuildFileBytes + 1, []string{"one", "ghost"}},
	} {
		text := of(c.length)
		if int64(len(text)) != c.length {
			t.Fatalf("%s: built %d bytes, want %d", c.what, len(text), c.length)
		}
		if names := parsePomXML(text); !reflect.DeepEqual(names, c.want) {
			t.Errorf("%s: names %q, want %q", c.what, names, c.want)
		}
	}
}

// The text is walked without its comments and THEN without its zero bytes,
// in that order: what becomes a comment's opener only when a zero byte is
// taken out of it was no comment to the reader of the text before, and is
// none now.
func TestATextIsWalkedWithoutItsCommentsAndThenWithoutItsZeroBytes(t *testing.T) {
	for text, want := range map[string]string{
		"a<!-- gone -->b":             "ab",
		"a\x00b":                      "ab",
		"a<!-\x00- kept -\x00->b":     "a<!-- kept -->b",
		"a<!-\x00- no end, <b/> c":    "a<!-- no end, <b/> c",
		"a<!-- gone -\x00-> -->b\x00": "ab",
	} {
		if got := pomTextAsItsReaderWalksIt(text); got != want {
			t.Errorf("%q is walked as %q, want %q", text, got, want)
		}
	}
}
