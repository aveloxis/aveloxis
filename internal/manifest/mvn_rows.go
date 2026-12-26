// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/xml"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The rows of one pom (0.29.29x): WHICH declarations of a pom are recorded
// is the inventory's rule and no step of Maven; WHAT each is valued at is
// the stages' (mvn_stages.go).
//
// The inventory's rule, unchanged: every <dependency> element of the
// document is a row. One inside a <plugin> is that plugin's own (build
// scope); one inside dependencyManagement is an entry, marked so; one inside
// a profile is a row whether or not the profile is part of the build. A
// declaration of the pom itself, written with a version, that a profile
// which is ON declares too is no row: Maven puts the profile's element in
// its place whole (probes A11a to A11e).

// pomRow is one <dependency> element of a pom, as written.
type pomRow struct {
	// at is where the element starts in the document.
	at                       int
	group, artifact, version string
	typ, classifier          string
	// scope is the row's scope by the scope written (mvnRowScope), and
	// writtenScope that scope as written: a scope written with a
	// reference is the one it interpolates to (valueRowsWith).
	scope, writtenScope string
	// scopeWritten: the element has a <scope>, empty or not. Maven gives a
	// managed scope only to a dependency that writes none (Maven 3.10.3:
	// <scope/> and <scope></scope> under an entry of scope test are
	// "[compile]").
	scopeWritten      bool
	inPlugin, managed bool
	bomImport         bool
	// versionUnread: the element has a <version> whose value was not read,
	// because it holds an element (pomValue). version is then that text as
	// written, so that the row still counts as one that writes a version;
	// the stages withhold it (valueRowsWith), and it is no version.
	versionUnread bool
}

// mvnRowScope is a row's scope by the scope a declaration has, as Maven
// reads it (trimmed, and compared as written: "Provided" is no scope). It
// is the one place a Maven scope is given a stored scope, for the scope a
// dependency writes, the one a property gives it and the one its
// dependencyManagement entry gives it (pomScanRows, valueRowsWith).
//
// Maven 3.10.3 accepts six scopes, by its own list ("must be one of
// [provided, compile, compile-only, runtime, test, system]"):
//
//   - test is test;
//   - provided is build tooling: compiled against, and supplied by whoever
//     runs the program;
//   - compile-only is build tooling, as provided is (decided for 0.30.4).
//     What is known of it, all from Maven 3.10.3 run offline: it is in the
//     list above; the dependency is logged as "[compile-only]", written,
//     written with a property or given by an entry; it is on the classpath
//     javac is handed for the main and the test sources, as a provided one
//     is; and it is NOT in the Class-Path that maven-jar-plugin 3.5.1
//     writes into the module's manifest (addClasspath: the project's
//     runtime classpath as Maven gives it to a plugin), which lists the
//     compile and the runtime dependencies and neither the provided nor
//     the compile-only one. Not observed: a run of the built program, and
//     what a packaging plugin (war, shade, assembly) does with it. The
//     mapping rests on those observations and no further;
//   - compile (and no scope at all) and runtime are runtime;
//   - system has no arm of its own and no decision: it falls to runtime
//     with every other text, as it always did. Maven logs it "[system]"
//     (and warns that the scope is deprecated), hands javac its jar and
//     leaves it out of the same Class-Path, so by Maven's classpaths it
//     stands with provided. It names a jar at a path, which may be a file
//     of the repository that is shipped by other means than Maven's
//     runtime classpath; it stays where a finding on it is shown.
//
// Any other text is no scope to Maven, which warns and builds on
// ("test-only", "none", "bogus": the dependency is logged with the text as
// written). It is stored as runtime: what is not known counts as exposure
// (model.IsRuntimeScope). A plugin's own dependency is build tooling
// whatever it writes.
func mvnRowScope(scope string, inPlugin bool) string {
	switch {
	case inPlugin, scope == "provided", scope == "compile-only":
		return model.ScopeBuild
	case scope == "test":
		return model.ScopeTest
	}
	return model.ScopeRuntime
}

// pomScanRows lists the <dependency> elements of a pom whose comments were
// taken out, in the order written (pomDependencies), each with its values
// and with what its place in the document says: inside a <plugin> it is the
// plugin's own, inside dependencyManagement an entry.
//
// A value is the text of the element's direct child (pomValue). A version
// that holds an element is not read: the row says so (versionUnread) and
// keeps the text as written. Every other value that holds one is left as
// written too, as it always was: a group or an artifact of that kind is no
// package name, and the inventory refuses it by its grammar.
func pomScanRows(content string) []pomRow {
	found, plugins, managed := pomDependencies(content)
	rows := make([]pomRow, 0, len(found))
	for _, d := range found {
		value := func(tag string) string { return pomCharData(d.children[tag]) }
		version, versionRead := pomVersion(d.children["version"])
		r := pomRow{at: d.at, group: value("groupId"), artifact: value("artifactId"),
			version: version, versionUnread: !versionRead, typ: value("type"), classifier: value("classifier"),
			inPlugin: plugins.contains(d.at), managed: managed.contains(d.at)}
		r.writtenScope = value("scope")
		_, r.scopeWritten = d.children["scope"]
		r.scope = mvnRowScope(r.writtenScope, r.inPlugin)
		r.bomImport = r.managed && r.writtenScope == "import" && r.typ == "pom"
		rows = append(rows, r)
	}
	return rows
}

// pomDependency is one <dependency> element of a pom's text: where its
// opening tag starts, and its DIRECT children as written (pomChildTexts).
type pomDependency struct {
	at       int
	children map[string]string
}

// pomDependencies are the <dependency> elements of a pom's text, in the
// order written, and the spans of its <plugin> and <dependencyManagement>
// elements. It is the reader of WHICH elements are dependencies in a pom
// the tree decodes: the rows of the version readers (pomScanRows) and the
// names of the dependency-name inventory (parsePomXML) are both made from
// it. The walk stops at markup that does not end: what stands behind that
// place is not read, for the rows and for the names alike. (A text the
// tree does not decode is walked by pomTextOf, which reads on behind such
// markup, for its rows and for its names; the two share
// pomDependencyScan.)
//
// A document type declaration is no piece of its own here: it is read as a
// tag, which ends at its first ">" outside quotes, and what follows in its
// square brackets is walked as content. 0.30.3 walked it as content too,
// by its own rules, so the two do not misread the same texts in the same
// way (two shapes Maven builds are right there and wrong here: an opening
// <dependencyManagement> in an instruction of the declaration, and an
// entity whose value is a comment's opener before a real comment). Maven
// reads nothing of a declaration, so a <dependency> written in an
// instruction inside one is a row and a name here and none to Maven: a
// known difference, pinned in
// TestTheKnownDifferencesOfADocumentTypeDeclaration. (It was passed
// over whole for a time, by a count of its square brackets, and a pom with
// a bracket in a comment of the declaration lost its rows.)
//
// The text is walked once with pomNextMarkup, the one reader of where a
// tag, a comment, an instruction and a CDATA section start and end. What
// stands inside a CDATA section, an instruction or a quoted attribute value
// is text, and no element is read out of it. Looked for by their text
// alone, a <dependency> written inside a CDATA section was a dependency (a
// package the pom does not depend on: SR-6), and a <plugin> or a
// <dependencyManagement> written inside one gave the real dependencies
// behind it a plugin's scope or made entries of them. Maven reads a section
// as the text of the element it stands in.
//
// What is read, as it was before the walk:
//
//   - a dependency opens at a <dependency> tag with nothing but white space
//     behind the name (pomPlainOpenTag; case c36 of
//     testdata/maven_corpus/r4-15a: Maven reads <dependency >, and it is a
//     row), and ends at the first </dependency> behind it. One with an
//     attribute is no row (Maven refuses the pom), and one that never ends
//     is none;
//   - a <plugin> and a <dependencyManagement> open the same way; one that
//     never ends spans nothing. A dependency is filed under the span its
//     opening tag stands in.
//
// A plugin ends at its OWN end tag (pomOpenSpan): a plugin's configuration
// may hold an element named plugin (the findbugs plugin's list of detectors
// is written so), with an attribute or with none, and the plugin's own
// dependencies stand behind it. Ended at the first </plugin>, the plugin
// had ended at the inner one, and its dependency was read as the pom's
// own. (The walk of a text the tree does not decode, pomTextOf, counts
// only plain opening tags: there an inner plugin that writes an attribute
// still ends the plugin, and the dependency is stored as the project's.)
//
// A tag is told by its name, so white space behind the name is read in the
// plugin's and the dependencyManagement's tags and in every end tag too, as
// Maven reads it: "</dependency >" ends a dependency (looked for by its
// exact text it did not, and the dependency behind it was lost inside the
// first), and "<plugin >" opens a plugin.
//
// The dependency's own elements are its DIRECT children: an <exclusion>
// written before the coordinates holds a groupId and an artifactId of its
// own, and the first of the block's was the excluded package's (SR-6: a row
// for a package the pom excludes).
//
// One walk; time and memory are linear in the text.
func pomDependencies(content string) (found []pomDependency, plugins, managed pomSpans) {
	var plugin, management pomOpenSpan
	deps := pomDependencyScan{content: content, at: -1}
	for i := 0; ; {
		m := pomNextMarkup(content, i)
		if m.kind == pomNoMarkup || m.kind == pomUnendedMarkup {
			return deps.found, plugin.spans, management.spans
		}
		i = m.end
		deps.tag(m)
		switch m.kind {
		case pomOpenTag:
			// Whether the tag is plain is asked last: of the tags of a
			// document, few have one of the names.
			switch {
			case m.name == "plugin" && (plugin.depth > 0 || pomPlainOpen(content, m)):
				// Inside a plugin every opening tag of the name counts,
				// plain or not: its end tag is its own, and must not end
				// the plugin (a configuration's <plugin implementation=..>,
				// behind which the plugin's dependencies stand: Maven
				// 3.10.3 names them the plugin's). Outside one, a tag that
				// writes an attribute opens nothing, as before.
				plugin.open(m.at)
			case m.name == "dependencyManagement" && pomPlainOpen(content, m):
				management.open(m.at)
			}
		case pomEndTag:
			switch m.name {
			case "plugin":
				plugin.shut(m.at)
			case "dependencyManagement":
				management.shut(m.at)
			}
		}
	}
}

// pomDependencyScan finds the <dependency> elements among the tags of a
// pom's text, handed to it in the order written. It is the one spelling of
// where a dependency opens and ends and of which elements are its own, for
// the walk of a pom the tree decodes (pomDependencies) and the walk of a
// text it does not (pomTextOf).
type pomDependencyScan struct {
	content string
	// at is where the <dependency> being read opened, its content starting
	// at body; -1: none is open.
	at, body int
	found    []pomDependency
}

func (s *pomDependencyScan) tag(m pomMarkup) {
	if m.name != "dependency" {
		return
	}
	switch {
	case m.kind == pomOpenTag && s.at < 0 && pomPlainOpen(s.content, m):
		s.at, s.body = m.at, m.end
	case m.kind == pomEndTag && s.at >= 0:
		block := "<dependency>" + s.content[s.body:m.at] + "</dependency>"
		s.found, s.at = append(s.found, pomDependency{at: s.at, children: pomChildTexts(block)}), -1
	}
}

// pomOpenSpan collects the spans of the elements of one name, each from its
// opening tag to its own end tag: an element of the same name inside it
// ends at an end tag of its own, and is part of the span. An element that
// never ends spans nothing.
type pomOpenSpan struct {
	// at is where the outermost element that is open started, and depth how
	// many of the name are open.
	at, depth int
	spans     pomSpans
}

func (o *pomOpenSpan) open(at int) {
	if o.depth == 0 {
		o.at = at
	}
	o.depth++
}

func (o *pomOpenSpan) shut(at int) {
	if o.depth == 0 {
		return
	}
	if o.depth--; o.depth == 0 {
		o.spans = append(o.spans, [2]int{o.at, at})
	}
}

// pomPlainOpenTag is an opening tag that Maven's reader takes for the
// element of its name: one with nothing but white space behind the name
// (<dependency> and <dependency >), and one whose attributes ALL have a
// colon in their names (xml:space, an xsi: attribute, a namespace
// declaration xmlns:q). Maven's reader passes over every attribute of such
// a name, on any element, and refuses the pom for any other on these
// elements: Maven 3.10.3 builds a pom with <dependency xml:space=
// "preserve">, with an xsi: attribute and with xmlns:q on the tag, and has
// the dependency; for note="x", for xmlns="urn:other" and for a tag with
// both kinds it says "Unknown attribute 'note' (or 'xmlns') for tag
// 'dependency'". A tag with an attribute of the second kind opens nothing
// here. (A tag with any attribute opened nothing before, and the
// dependency of the first kind had no row and no name.)
var pomPlainOpenTag = regexp.MustCompile(`^<[^\s<>/]+(?:\s+[^\s=<>/"':]*:[^\s=<>/"']*\s*=\s*(?:"[^"]*"|'[^']*'))*\s*>$`)

// pomPlainOpen reports whether the opening tag m of text is a plain one.
func pomPlainOpen(text string, m pomMarkup) bool {
	return pomPlainOpenTag.MatchString(text[m.at:m.end])
}

// mvnTrim is Java's String.trim, which Maven's reader of a pom applies to
// every text it reads: it removes the characters
// at or below U+0020 from both ends, and no other space (cases e26 to e29
// of review 16: a version ending in a no-break space keeps it). Go's
// strings.TrimSpace removes the Unicode spaces too, and keeps the other
// control characters, so every value of the Maven reader is trimmed here.
func mvnTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

// pomChildTexts are the texts of the DIRECT children of the one element a
// block is (a <dependency>, its comments taken out), by name, each as
// written between its tags: of a name written twice, the first (Maven
// refuses such a pom). A child written <name/> is "". An element inside a
// child is no child of the block: an <exclusion>'s groupId and artifactId
// are the excluded package's, and Maven reads the dependency's own
// whatever order they are written in (probe W1 of the whole-program review:
// exclusions first made a row of the excluded package). The markup is read
// by pomNextMarkup: a tag as Maven's parser reads one, and a comment, an
// instruction and a CDATA section passed over whole, never read as tags.
func pomChildTexts(block string) map[string]string {
	out := map[string]string{}
	depth := 0
	child, childAt := "", 0
	for i := 0; ; {
		m := pomNextMarkup(block, i)
		if m.kind == pomNoMarkup || m.kind == pomUnendedMarkup {
			break
		}
		i = m.end
		switch m.kind {
		case pomEndTag:
			depth--
			if depth == 1 && child != "" && m.name == child {
				if _, seen := out[child]; !seen {
					out[child] = block[childAt:m.at]
				}
				child = ""
			}
		case pomEmptyTag:
			if depth == 1 {
				if _, seen := out[m.name]; !seen {
					out[m.name] = ""
				}
			}
		case pomOpenTag:
			depth++
			if depth == 2 {
				child, childAt = m.name, m.end
			}
		}
	}
	return out
}

// pomMarkupKind is what a piece of a pom's markup is.
type pomMarkupKind int

const (
	// pomNoMarkup: no "<" is left; the rest of the text is text.
	pomNoMarkup pomMarkupKind = iota
	// pomUnendedMarkup: a "<" starts a piece that the text ends inside.
	pomUnendedMarkup
	pomOpenTag     // <name ...>
	pomEndTag      // </name>
	pomEmptyTag    // <name .../>
	pomComment     // <!-- ... -->
	pomInstruction // <? ... ?>
	pomCDATA       // <![CDATA[ ... ]]>
)

// pomMarkup is one piece of markup of a pom's text: text[at:end], from its
// "<" to behind its ">" (the end of the text for one that does not end, and
// both the end of the text when there is none).
type pomMarkup struct {
	kind pomMarkupKind
	// name is the element a tag names: what stands behind "<" or "</", up
	// to the first white space, without the "/" that ends an empty element.
	// An end tag's name is trimmed at both ends (</name >).
	name    string
	at, end int
}

// pomPassedOver are the pieces of markup that hold no element: each runs
// from its opener to the first end behind the opener.
var pomPassedOver = [...]struct {
	kind        pomMarkupKind
	opener, end string
}{
	{pomCDATA, "<![CDATA[", "]]>"},
	{pomComment, "<!--", "-->"},
	{pomInstruction, "<?", "?>"},
}

// pomNextMarkup is the next piece of markup of a pom's text at or behind i.
// It is the one place that says where a tag, a comment, an instruction and
// a CDATA section start and end (SR-17). The direct-child reader of the
// dependency rows (pomChildTexts), the reader of which elements are
// dependencies (pomDependencies) and the reader of a pom's own name
// (PomOwnName) walk the text with it, and the readers that go on behind
// markup that does not end walk it through pomLooseMarkup.
//
//   - A tag is read with white space or attributes behind its name (probe
//     W4: <groupId > is the groupId), and a > inside a quoted attribute
//     value does not end it (pomTagEnd).
//   - A comment, an instruction and a CDATA section are text to the
//     readers, never tags. Each ends at the first end BEHIND its opener.
//     The openers hold the first bytes of their own ends: looked for from
//     the opener's first byte, "<!-->", "<!--->" and "<?>" were each a
//     whole comment or instruction, where XML and Maven read on to the
//     next "-->" or "?>", and the element behind one, which is commented
//     out, was read as written.
//
// It does not decide whether the text is XML: a "<" in running text starts
// a tag here, and any name is a name.
func pomNextMarkup(text string, i int) pomMarkup {
	lt := strings.IndexByte(text[i:], '<')
	if lt < 0 {
		return pomMarkup{kind: pomNoMarkup, at: len(text), end: len(text)}
	}
	at := i + lt
	rest := text[at:]
	for _, p := range pomPassedOver {
		if !strings.HasPrefix(rest, p.opener) {
			continue
		}
		end := strings.Index(rest[len(p.opener):], p.end)
		if end < 0 {
			return pomMarkup{kind: pomUnendedMarkup, at: at, end: len(text)}
		}
		return pomMarkup{kind: p.kind, at: at, end: at + len(p.opener) + end + len(p.end)}
	}
	gt := pomTagEnd(rest)
	if gt < 0 {
		return pomMarkup{kind: pomUnendedMarkup, at: at, end: len(text)}
	}
	tag := rest[1:gt]
	m := pomMarkup{kind: pomOpenTag, at: at, end: at + gt + 1}
	if closing, isEnd := strings.CutPrefix(tag, "/"); isEnd {
		m.kind, m.name = pomEndTag, mvnTrim(closing)
		return m
	}
	if strings.HasSuffix(tag, "/") {
		m.kind, tag = pomEmptyTag, strings.TrimSuffix(tag, "/")
	}
	if k := strings.IndexFunc(tag, func(r rune) bool { return r <= ' ' }); k >= 0 {
		tag = tag[:k]
	}
	m.name = tag
	return m
}

// pomLooseMarkup reads the markup of a text that need not be well formed,
// for the readers that go on behind markup that does not end: the reader of
// a pom's text (pomTextOf, pomTextValues), and the one that takes the
// comments, or all that holds no element, out of an XML document
// (xmlWithout, which asks it for the pieces alone). It is a wrapper around
// pomNextMarkup, which stays the one place that says where a piece of
// markup starts and ends (SR-17), and differs from it in one thing: a "<"
// whose piece does not end is text, and the walk goes on behind it.
//
//   - A comment, an instruction or a CDATA section that never ends is none:
//     its opener is text, and what stands behind it is read.
//   - A tag ends before the next "<". One that does not (a tag cut short,
//     an attribute value whose quote never closes) is text. The bound is
//     what keeps a quote that never closes from joining a later tag's: a
//     tag read across a "<" took the elements between the two for its own.
//
// So a "<" inside a quoted value starts a tag here, as it did for the
// reader of a pom's text when it looked for a tag by its text: XML allows
// none in an attribute value, and one in the value of an entity declaration
// is read.
//
// next never answers pomUnendedMarkup. A walk is linear in the text: a tag
// is read up to the next "<", and the end of a kind of piece is not looked
// for again once none was found (unended).
type pomLooseMarkup struct {
	text string
	// unended[k] is set once the end of pomPassedOver[k] was looked for and
	// not found: no end stands behind that place either, and it is not
	// looked for again (a megabyte of openers would each read to the end).
	unended [len(pomPassedOver)]bool
}

// next is the next piece of markup at or behind i.
func (w *pomLooseMarkup) next(i int) pomMarkup {
	for {
		lt := strings.IndexByte(w.text[i:], '<')
		if lt < 0 {
			return pomMarkup{kind: pomNoMarkup, at: len(w.text), end: len(w.text)}
		}
		at := i + lt
		m, kind, ended := w.passedOver(at)
		if ended {
			return m
		}
		if kind < 0 {
			bound := len(w.text)
			if next := strings.IndexByte(w.text[at+1:], '<'); next >= 0 {
				bound = at + 1 + next
			}
			if m := pomNextMarkup(w.text[:bound], at); m.kind != pomUnendedMarkup {
				return m
			}
		}
		i = at + 1
	}
}

// passedOver is the comment, instruction or CDATA section whose opener
// stands at at (the place of a "<"): kind is its place in pomPassedOver, -1
// when no opener stands there, and ended whether the piece ends, m being
// the piece when it does.
func (w *pomLooseMarkup) passedOver(at int) (m pomMarkup, kind int, ended bool) {
	kind = pomPassedOverAt(w.text[at:])
	if kind < 0 || w.unended[kind] {
		return pomMarkup{}, kind, false
	}
	if m = pomNextMarkup(w.text, at); m.kind == pomUnendedMarkup {
		w.unended[kind] = true
		return pomMarkup{}, kind, false
	}
	return m, kind, true
}

// pomPassedOverAt is the index in pomPassedOver of the piece whose opener
// text starts with, -1 when it starts with none.
func pomPassedOverAt(text string) int {
	for k, p := range pomPassedOver {
		if strings.HasPrefix(text, p.opener) {
			return k
		}
	}
	return -1
}

// pomTagEnd is the index of the > that ends the tag tag starts with (its
// "<"), as XML reads one: a > inside an attribute value, quoted with " or
// ', is the value's (whole-chunk review 2, M2-3: <version note="a>b">1.0
// was the version b">1.0 in all three readers). -1: the tag, or a value in
// it, is not closed.
func pomTagEnd(tag string) int {
	for i := 1; i < len(tag); i++ {
		switch tag[i] {
		case '>':
			return i
		case '"', '\'':
			end := strings.IndexByte(tag[i+1:], tag[i])
			if end < 0 {
				return -1
			}
			i += end + 1
		}
	}
	return -1
}

// pomCharData is the text of an element as the pom's reader gives it
// (pomValue), for a caller that does not ask whether it is a value.
func pomCharData(s string) string {
	text, _ := pomValue(s)
	return text
}

// pomValue is the text of an element as the pom's reader gives it: a CDATA
// section is its content (case b14 of r4-15a), and a character or entity
// reference is the character, of XML's own entities and of the ones Maven's
// reader defines (mavenXMLEntities). A text that is not character data XML
// reads is left as written.
//
// ok is false for an element that holds an element, whatever that one is
// named: it is no value. Maven refuses the pom, and the text is left as
// written, which is no name and no version. The value is decoded inside a
// wrapper element of this reader's own, so the wrapper's start is the one
// start element there may be; a second, of the wrapper's name too, is the
// value's.
func pomValue(s string) (text string, ok bool) {
	if !strings.ContainsAny(s, "&<") {
		return mvnTrim(s), true
	}
	dec := xml.NewDecoder(strings.NewReader("<v>" + s + "</v>"))
	dec.Entity = mavenXMLEntities
	var out strings.Builder
	wrapped := false
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return mvnTrim(out.String()), true
		}
		if err != nil {
			return mvnTrim(s), true
		}
		switch tok := tok.(type) {
		case xml.CharData:
			out.Write(tok)
		case xml.StartElement:
			if wrapped {
				return s, false // an element inside a value: not a value
			}
			wrapped = true
		}
	}
}

// pomVersion is the text of a dependency's <version> as the pom's reader
// gives it (pomValue), and whether it is read as a version. It is not when
// it holds an element, and not when its text holds a "<" or a ">", which a
// CDATA section or a reference (&lt;) can write: no version has either, and
// Maven refuses the pom ("must not contain any of these characters
// \/:"<>|?*"). Such a text is markup more often than a version, the text of
// a comment written inside a section; cut at its white space by the rule
// for versions, "1.0 <!-- 2.0 -->" was the version 1.0. The one rule for
// the reader of a pom the tree decodes (pomScanRows) and the reader of a
// pom's text (parsePomVersions).
func pomVersion(written string) (text string, read bool) {
	text, read = pomValue(written)
	return text, read && !strings.ContainsAny(text, "<>")
}

// pomProfileSpansOf are the spans of the profiles of a pom, one for one with
// the profiles its decoding gives (project > profiles > profile), found by
// reading the document as XML: a <profile> element inside a plugin's
// configuration is no profile of the pom. ok is false when the document
// does not read.
func pomProfileSpansOf(content string) (spans pomSpans, ok bool) {
	text := pomXML10(content)
	shift := len(content) - len(text)
	dec := xml.NewDecoder(strings.NewReader(text))
	dec.CharsetReader = pomCharsetReader
	dec.Entity = mavenXMLEntities
	var stack []string
	open := -1
	for {
		tok, err := dec.Token()
		if err != nil {
			return spans, errors.Is(err, io.EOF)
		}
		switch el := tok.(type) {
		case xml.StartElement:
			stack = append(stack, el.Name.Local)
			if len(stack) == 3 && stack[0] == "project" && stack[1] == "profiles" && stack[2] == "profile" {
				open = int(dec.InputOffset()) + shift
			}
		case xml.EndElement:
			if len(stack) == 3 && stack[2] == "profile" && open >= 0 {
				spans = append(spans, [2]int{open, int(dec.InputOffset()) + shift})
				open = -1
			}
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		}
	}
}

// stagedRow is one row as one build context values it.
type stagedRow struct {
	dep model.LibyearDep
	// none: the row's own name could not be made out; dropped: a profile
	// that is on declares it in the pom's place.
	none, dropped bool
	// ask: what the entry asks the reactor for (mvnReactorAsk, 0.30.4).
	// Only a row that asks for a kind the module serves may be marked as a
	// module of the build
	// (markReactorModules). Not part of the row a root's reading is compared
	// by (mvnRootsFold): it decides no field of the row.
	ask mvnReactorAsk
	// managedType is the scope of the row (model.Scope*) by the scope a
	// dependencyManagement entry gives it, for a dependency that writes no
	// <scope> and whose entry is known and has a scope that is decided (an
	// entry that writes none gives compile, which is runtime here); "" for
	// every other row, whose scope is the one written (dep.Type). It rides
	// beside the row as ask does and is not part of what a root's reading
	// is compared by: two builds that manage one dependency at two scopes
	// still give one row, with its version, and the row then keeps the
	// scope it writes (mvnRootsFold). It becomes the row's scope where the
	// rows leave the stages (stagedRows), for a pom no pom inherits from.
	managedType string
	// writtenType is the scope of the row (model.Scope*) by the <scope> as
	// it is written, with no reference in it valued: what the row has where
	// its scope is not decided. The same in every reading of the pom.
	writtenType string
}

// stagedRows are the rows the stages give for a pom, each with its request
// of the reactor: a row that is named and not dropped, its scope the
// managed one where there is one (stagedRow.managedType).
//
// parent: another pom may inherit from this pom (pomMayBeAParent). Its
// rows then keep the scope they write. A module has its parents'
// dependencies, each with the scope the module's OWN effective
// dependencyManagement gives it, and the reader stores an inherited
// dependency once, as the row of the pom that declares it: the one row
// stands for that pom and for every module below it, and the scope the
// declaring pom's entry gives is not every module's. Maven 3.10.3, a
// parent that declares s1:lib and manages it at test, and each of these in
// a module below, gives the module's own modules "s1:lib:jar:1.0
// [compile]" and the parent's other modules "[test]": an entry for it with
// no scope; the property the parent's entry writes its scope with, set to
// compile; an import of a BOM that manages it with no scope, where the
// parent's entry is a BOM's too; another groupId, where the parent's entry
// is keyed by ${project.groupId}. What the modules below do is not worked
// out here: the row says what the declaration says, as it did before a
// managed scope was read. The request of the reactor (ask) is not changed
// by this: it is the declaring pom's own, as it was.
func stagedRows(valued []stagedRow, parent bool) (deps []model.LibyearDep, asks []mvnReactorAsk, unnamed int) {
	for _, r := range valued {
		if r.none {
			unnamed++
		}
		if r.none || r.dropped {
			continue
		}
		if r.managedType != "" && !parent {
			r.dep.Type = r.managedType
		}
		deps = append(deps, r.dep)
		asks = append(asks, r.ask)
	}
	return deps, asks, unnamed
}

// pomMayBeAParent reports a pom that another pom may inherit from, by the
// pom's own <packaging>: written pom, or written with a reference, which
// is not decided here.
//
// Maven accepts as a parent only a pom whose <packaging> is WRITTEN pom
// (Maven 3.10.3, the build of a child of a pom with no <packaging>, with
// war, and with ${p} that a property sets to pom: "Invalid packaging for
// parent POM s1:par:1.0 (...), must be "pom" but is "jar"", "... but is
// "war"", "... but is "${p}""; white space around pom is accepted). So a
// pom with another packaging has no module below it in any build Maven
// runs, and the scope its own entry gives a dependency is the dependency's.
//
// Before, the poms inherited from were looked for in the tree (each pom's
// parent at the place it names, or by coordinates).
// That search cannot see an heir the reader does not decode (a pom in
// ISO-8859-15 or GBK is a pom to Maven), an heir below such a pom, or one
// in a directory the walk leaves out (vendor), and the parent's row then
// took a scope the module does not have. The packaging needs no search and
// has none of those gaps; a pom packaged pom that nothing inherits from
// keeps the scope it writes too, as it did before a managed scope was
// read. The search found nothing the packaging does not: a pom it named
// that is not packaged pom is one whose child Maven refuses to build.
func pomMayBeAParent(m *pomModel) bool {
	packaging, written := m.fields["packaging"]
	return written && (packaging == "pom" || strings.Contains(packaging, "${"))
}

// readStaged is the roster's reader of a pom of the clone, by the stages.
//
// The build that is read is the one started at the root pom of the pom's
// build (mvn_context.go; pomTree.buildOfPom says which .mvn that is).
//
// asks says, row by row, what the row asks the reactor for
// (stagedRow.ask); it is nil for a pom the tree could not read.
func (t *pomTree) readStaged(path, content string) (deps []model.LibyearDep, asks []mvnReactorAsk) {
	m := t.model(path)
	if m == nil {
		// What the tree could not read is read by its text alone, as it was.
		deps, _ := parsePomVersions(content, pomProfileEnv{root: t.root, dir: filepath.Dir(filepath.Clean(path))})
		return deps, nil
	}
	stripped := stripXMLComments(content)
	rows := pomScanRows(stripped)
	var spans pomSpans
	if len(m.profiles) > 0 {
		// Only a pom with profiles is read a second time for where they are.
		var ok bool
		if spans, ok = pomProfileSpansOf(stripped); !ok || len(spans) != len(m.profiles) {
			spans = nil
		}
	}
	deps, asks, unnamed := stagedRows(t.valueRowsByRoot(m, rows, spans), pomMayBeAParent(m))
	if unnamed > 0 && t.logger != nil {
		// Never in silence: such a declaration names no package (Maven
		// refuses the build), and it is no row.
		t.logger.Info("maven: declarations of a pom whose group or artifact is written with a value that is not set or not known are not recorded",
			"path", path, "declarations", unnamed)
	}
	return deps, asks
}

// mvnValuer is what values rows: the effective model of the stages, or the
// literal one the tests compare it with.
type mvnValuer interface {
	value(s string, overlay map[string]string) (mvnValue, bool)
	managedEntry(rd *mvnReading, group, artifact string, kind pomDepKind) mvnManagedAnswer
	managedScope(rd *mvnReading, group, artifact string, kind pomDepKind) mvnManagedAnswer
}

// readsByRoot reports that every context that may read a pom of this walk,
// the merged ones and their roots' together, fits under mvnImportContexts
// (each reads the poms a pom imports in a context of its own, and a walk
// reads one imported pom in mvnImportContexts contexts at most; at 32
// roots a reading does not fit, and which one did would depend on the
// order poms were read in):
// then a pom several roots build is read by root, whatever the order its
// poms are read in; otherwise every such pom is read in its merged context
// alone. Worked out once.
func (t *pomTree) readsByRoot() bool {
	if t.byRoot == 0 {
		t.indexTree()
		sigs := map[string]bool{}
		for _, path := range t.pomFiles {
			m := t.model(path)
			if m == nil {
				continue
			}
			b := t.buildOfPom(m)
			// A merged context is one reading of its fields, as it was
			// before its parts were part of its identity.
			// An unread context reads every import in one context of its
			// own (importSignature: "\x00" and the reason), whatever else it
			// says: unread merges are one reading here (12 pairs of roots,
			// each naming a settings file of its own, are 12 unread roots
			// and one reading).
			switch {
			case b.unread != "":
				sigs["\x00"+b.unread] = true
			default:
				sigs[b.readingSignature()] = true
			}
			for _, part := range b.parts {
				sigs[part.readingSignature()] = true
			}
		}
		t.byRoot = 1
		if len(sigs) < mvnImportContexts {
			t.byRoot = 2
		}
	}
	return t.byRoot == 2
}

// valueRowsByRoot is the rows of the pom m. A pom that builds started at
// different roots build, with contexts that differ, is read with each of
// those builds whole (once for builds whose whole contexts are the same:
// a key naming only some of the inputs of Maven's evaluation misses one),
// and a row is the one every build gives (mvnRootsFold).
//
// What is held while that is decided is the merged context's rows, the
// first build's and the one being read, whatever the number of builds
// (holding every build's rows at once, up to mvnRootContexts of them, took
// 14.3 GB for 1,024 tops over a pom of 32,000 dependencies): each build's
// reading is folded into the decision as it is
// made, and the pom's effective model in that build is not kept past it.
// The work stays the builds times the rows.
func (t *pomTree) valueRowsByRoot(m *pomModel, rows []pomRow, spans pomSpans) []stagedRow {
	b := t.buildOfPom(m)
	rd := &mvnReading{}
	merged := t.valueRows(m, b, rows, spans, rd)
	// A merge whose parts differ in what it does not split by name (other
	// -P lists, a part that is unread) is not read (b.unread), and is read
	// root by root as any other.
	if len(b.parts) < 2 || !t.readsByRoot() {
		t.noteTakes(m, merged, func(i int) mvnTake { return rd.takes[i] })
		return merged
	}
	var fold mvnRootsFold
	read := map[string]bool{}
	for _, part := range b.parts {
		// Builds whose whole contexts are the same give the same rows.
		if read[part.sig] {
			continue
		}
		read[part.sig] = true
		key := mvnEffectiveKey{m: m, role: mvnRoleBuild, build: part.id}
		_, kept := t.effs[key]
		rd := &mvnReading{}
		reading := t.valueRows(m, part, rows, spans, rd)
		fold.takeIn(reading, rd.takes)
		fold.add(reading)
		if !kept {
			// Made for this reading alone; another reading makes it again.
			delete(t.effs, key)
		}
	}
	if mvnRootsTakenInHook != nil {
		mvnRootsTakenInHook()
	}
	out := fold.rows(merged)
	t.noteTakes(m, out, func(i int) mvnTake { return fold.take[i] })
	return out
}

// pomTakes is what the dependencies of one pom that were left with no
// version may yet take, by their names: any entry of the name (open), or
// an entry of the name at one of these versions.
type pomTakes struct {
	open     map[string]bool
	versions map[string]map[string]bool
}

// noteTakes keeps, for the pom m, what each of its rows that leaves with
// no version may yet take (take, by the row's place). Kept by the name of
// the dependency, one entry a name and version: no more than twice the
// rows of the pom (mvnRootsFold.spare). A second reading of the pom takes
// the place of the first.
func (t *pomTree) noteTakes(m *pomModel, rows []stagedRow, take func(i int) mvnTake) {
	var noted *pomTakes
	for i, r := range rows {
		if r.none || r.dropped || r.dep.ManagedEntry || r.dep.Version != "" {
			continue
		}
		tk := take(i)
		if !tk.open && !tk.has {
			continue
		}
		if noted == nil {
			noted = &pomTakes{open: map[string]bool{}, versions: map[string]map[string]bool{}}
		}
		if tk.open {
			noted.open[r.dep.Name] = true
			continue
		}
		if noted.versions[r.dep.Name] == nil {
			noted.versions[r.dep.Name] = map[string]bool{}
		}
		noted.versions[r.dep.Name][tk.version] = true
		for _, v := range tk.more {
			noted.versions[r.dep.Name][v] = true
		}
	}
	path := filepath.Clean(m.path)
	if noted == nil {
		delete(t.mayTake, path)
		return
	}
	if t.mayTake == nil {
		t.mayTake = map[string]*pomTakes{}
	}
	t.mayTake[path] = noted
}

// mvnRootsTakenInHook, when set, is called once every root's reading of a
// pom has been taken in, before its rows are decided: a test measures what
// is held then.
var mvnRootsTakenInHook func()

// mvnRootsFold decides, row by row, the row every root's reading gives,
// taking the readings one at a time: it keeps the first reading and the
// rows a later one gave otherwise.
type mvnRootsFold struct {
	first   []stagedRow
	differ  []bool
	started bool
	// ask, row by row: the requests of every reading taken in, joined
	// (mvnReactorAsk). Kept apart from differ, which compares the rows
	// without it: a kind that one root's reading values otherwise decides
	// no field of the row (0.30.4), so it withholds no version, and the row
	// is taken from the reactor only where every reading's request is
	// served.
	ask []mvnReactorAsk
	// managedDiffer, row by row: the readings do not all give the row one
	// managed scope (stagedRow.managedType). Kept apart from differ, as ask
	// is: a managed scope withholds no version.
	managedDiffer []bool
	// typeDiffer, row by row: the readings do not all give the row one
	// scope by the scope it writes (dep.Type): it is written with a
	// property the builds set otherwise. Kept apart from differ too: a
	// scope withholds no version (Maven 3.10.3, <version>1.0</version>
	// <scope>${s}</scope> under -Ds=test and under -Ds=provided:
	// "s1:lib:jar:1.0 [test]" and "s1:lib:jar:1.0 [provided]").
	typeDiffer []bool
	// take, row by row: what the row may take of the entries of its tree in
	// the readings taken in, joined (mvnTake). One for a row, whatever the
	// number of readings. It is used for a row that leaves with no version:
	// one reading gave it a version another did not give.
	take []mvnTake
	// spare is how many more versions take may hold beyond one a row. It
	// starts at the number of rows: a pom is read in as many builds as
	// mvnRootContexts, and what is held for it must not grow with them. A
	// row that would need one more is then not followed version by
	// version: it may take any entry of its name.
	spare int
}

// takeIn joins what the rows of one root's reading may take of the entries
// of their tree: the reading's own record (takes, mvnReading.takes), and
// for a dependency the reading gave an entry's version, that version.
func (f *mvnRootsFold) takeIn(rows []stagedRow, takes map[int]mvnTake) {
	if f.take == nil {
		f.take, f.spare = make([]mvnTake, len(rows)), len(rows)
	}
	for i := range rows {
		if rows[i].dep.ManagedEntry || rows[i].none {
			// An entry of dependencyManagement is no dependency, and a row
			// with no name is no row: neither takes anything, nor any of
			// what may be held for the pom.
			continue
		}
		tk := takes[i]
		if d := rows[i].dep; d.VersionSource == SourceManaged {
			tk = mvnTake{version: d.Version, has: true}
		}
		cur := &f.take[i]
		switch {
		case cur.open || (!tk.open && !tk.has):
			// Nothing more to say of it.
		case tk.open:
			*cur = mvnTake{open: true}
		case !cur.has:
			cur.version, cur.has = tk.version, true
		case cur.gives(tk.version):
			// One build more gives it a version another gave.
		case f.spare == 0:
			*cur = mvnTake{open: true}
		default:
			f.spare--
			cur.more = append(cur.more, tk.version)
		}
	}
}

// add takes in one root's reading.
func (f *mvnRootsFold) add(rows []stagedRow) {
	if !f.started {
		f.first, f.differ, f.started = rows, make([]bool, len(rows)), true
		f.ask, f.managedDiffer, f.typeDiffer = make([]mvnReactorAsk, len(rows)), make([]bool, len(rows)), make([]bool, len(rows))
		for i := range rows {
			f.ask[i] = rows[i].ask
		}
		return
	}
	for i := range rows {
		// A row one reading cannot name (none) is compared with the
		// readings that name it, and differs: it leaves with no version
		// (rows), so its request decides nothing.
		f.ask[i] |= rows[i].ask
		row, first := rows[i], f.first[i]
		if row.managedType != first.managedType {
			f.managedDiffer[i] = true
		}
		if row.dep.Type != first.dep.Type {
			f.typeDiffer[i] = true
		}
		row.ask, first.ask = 0, 0
		row.managedType, first.managedType = "", ""
		row.dep.Type, first.dep.Type = "", ""
		if !f.differ[i] && !reflect.DeepEqual(row, first) {
			f.differ[i] = true
		}
	}
}

// rows is, row by row, the row every root's reading gives; where they
// differ, the merged context's row, withheld when it has a version (the
// merged context cannot give a version the builds do not all give).
func (f *mvnRootsFold) rows(merged []stagedRow) []stagedRow {
	out := make([]stagedRow, len(merged))
	for i := range merged {
		switch {
		case f.started && !f.differ[i]:
			out[i] = f.first[i]
			// Every root's reading gives this row: it asks for what the
			// readings ask for, whatever the merged context (which is no
			// build Maven runs) makes of its kind.
			out[i].ask = f.ask[i]
			// And it has the managed scope every reading gives it; where
			// they give two, the scope it writes.
			if f.managedDiffer[i] {
				out[i].managedType = ""
			}
			// The scope it writes is the one every reading makes of it;
			// where they make two, it is not decided, and the row has the
			// scope of the text as written, as a row has whose scope is a
			// value that is not known.
			if f.typeDiffer[i] {
				out[i].dep.Type = out[i].writtenType
			}
			continue
		case merged[i].dep.Version != "":
			out[i] = merged[i]
			out[i].dep.Version, out[i].dep.VersionSource, out[i].dep.VersionHosts = "", "", nil
			out[i].dep.Requirement = out[i].dep.Name + ":"
			out[i].dep.VersionReason = model.VersionReasonValueNotRead
		default:
			out[i] = merged[i]
		}
		// A row the readings do not all give leaves here with no version
		// (withheld above, or none), so it is never marked, whatever it
		// asks for: its request is not joined. What is left of it, its
		// managed scope included, is the merged context's, which knows only
		// what the builds agree on.
	}
	return out
}

// valueRows values the rows of the pom m in the build b.
func (t *pomTree) valueRows(m *pomModel, b *mvnBuild, rows []pomRow, spans pomSpans, rd *mvnReading) []stagedRow {
	e := t.effective(m, mvnRoleBuild, b)
	return valueRowsWith(e, e.layers[0].states, m, e.tailGap, chainHosts(e.chain), rows, spans, rd)
}

func valueRowsWith(e mvnValuer, states []mvnTri, m *pomModel, tailGap string, chainHostList []string, rows []pomRow, spans pomSpans, rd *mvnReading) []stagedRow {
	out := make([]stagedRow, len(rows))
	type parts struct {
		key      string
		kind     pomDepKind
		profile  int
		version  mvnValue
		far      bool
		group    string
		artifact string
		// kindWhy is why the type or the classifier is not known.
		kindWhy string
		// written is the key as written, which a profile's declaration is
		// merged with the pom's by.
		written string
		// build: the declaration is one of the build's (the pom's own, or a
		// profile's that is on).
		build bool
	}
	made := make([]parts, len(rows))
	overlays := map[int]map[string]string{}
	overlayOf := func(pi int) map[string]string {
		if pi < 0 || pi >= len(states) || states[pi] == mvnOn {
			return nil
		}
		if o, ok := overlays[pi]; ok {
			return o
		}
		o := make(map[string]string, len(m.profiles[pi].props))
		for _, p := range m.profiles[pi].props {
			o[p.name] = p.value
		}
		overlays[pi] = o
		return o
	}
	// replaced are the keys a profile that is on declares; withVersion those
	// it declares with a version; maybe what the profiles whose state is not
	// known declare a key at.
	replaced, withVersion := map[string]bool{}, map[string]bool{}
	maybe := map[string][]mvnValue{}
	// maybeDeclared are the keys such a profile declares, with a version or
	// not: it would put its declaration, scope and all, in the place of the
	// pom's own.
	maybeDeclared := map[string]bool{}
	for i, r := range rows {
		pi := spans.at(r.at)
		overlay := overlayOf(pi)
		g, _ := e.value(r.group, overlay)
		a, _ := e.value(r.artifact, overlay)
		if g.why != "" || a.why != "" || g.text == "" || a.text == "" || strings.Contains(g.text+a.text, "${") {
			// A coordinate that is not known, or that nothing resolves,
			// names nothing.
			out[i].none = true
			continue
		}
		typ, _ := e.value(r.typ, overlay)
		classifier, _ := e.value(r.classifier, overlay)
		p := parts{profile: pi, kind: pomKindOf(typ.text, classifier.text), group: g.text, artifact: a.text,
			kindWhy: worseReason(typ.why, classifier.why)}
		p.key = p.kind.key(g.text, a.text)
		// Maven merges a profile's dependencies into the pom's BEFORE it
		// interpolates, by the coordinates as written (probes N9, I9): a
		// type written as a property that is jar is not the plain jar's
		// declaration there.
		p.written = pomKindOf(r.typ, r.classifier).key(mvnTrim(r.group), mvnTrim(r.artifact))
		p.version, p.far = e.value(r.version, overlay)
		if r.versionUnread {
			p.version = mvnValue{why: model.VersionReasonValueNotRead}
		}
		made[i] = p
		name := g.text + ":" + a.text
		scope, bomImport := r.scope, r.bomImport
		// The <scope> as Maven reads it, and whether that is decided.
		readScope, scopeDecided := r.writtenScope, true
		if strings.Contains(r.typ+r.writtenScope, "${") {
			// Maven decides on the model as interpolated: a scope or a type
			// written with a reference is what it interpolates to (Maven,
			// probes O to O3: ${bt} that is pom, with scope import, IS an
			// import). One that is not known decides
			// nothing here: the tree is then not whole (SettleMavenManaged).
			sv, _ := e.value(r.writtenScope, overlay)
			if sv.why == "" {
				scope = mvnRowScope(sv.text, r.inPlugin)
			}
			// A reference left in it (a property no context sets) is not a
			// scope: Maven refuses such a build.
			readScope, scopeDecided = sv.text, sv.why == "" && !strings.Contains(sv.text, "${")
			bomImport = r.managed && typ.why == "" && sv.why == "" && typ.text == "pom" && sv.text == "import"
		}
		out[i].dep = model.LibyearDep{Name: name, Requirement: name + ":", Type: scope, Manager: "maven", ManagedEntry: r.managed, BOMImport: bomImport}
		out[i].writtenType = r.scope
		// A system dependency is read from its systemPath, never from the
		// reactor.
		out[i].ask = mvnAskOf(p.kind, p.kindWhy == "", scopeDecided, readScope)
		if r.managed || r.inPlugin || pi < 0 || pi >= len(states) {
			continue
		}
		switch states[pi] {
		case mvnOn:
			replaced[p.written] = true
			if r.version != "" {
				withVersion[p.written] = true
			}
		case mvnUnknown:
			maybeDeclared[p.written] = true
			if r.version != "" {
				maybe[p.written] = append(maybe[p.written], p.version)
			}
		}
	}
	// The declarations of the build, and for each key they mean (once
	// interpolated) the last of them: Maven gives a managed version to ONE
	// declaration of a key, the last (its injector files the declarations by
	// key; case s1 088, where it then refuses the build for the other). Two
	// declarations WRITTEN alike are refused earlier, as duplicates, and are
	// each given the managed version as they were before the stages.
	last := map[string]int{}
	for i, r := range rows {
		if out[i].none || r.managed || r.inPlugin {
			continue
		}
		p := &made[i]
		pi := p.profile
		own := pi < 0 || pi >= len(states)
		if (own && !replaced[p.written]) || (!own && states[pi] == mvnOn) {
			p.build = true
			last[p.key] = i
		}
	}
	gap := tailGap
	for i, r := range rows {
		if out[i].none {
			continue
		}
		p := made[i]
		dep := &out[i].dep
		own := p.profile < 0 && !r.managed && !r.inPlugin
		withhold := func(why string) {
			dep.Version, dep.Requirement, dep.VersionSource, dep.VersionHosts = "", dep.Name+":", "", nil
			dep.VersionReason = why
		}
		// another: a later declaration of the build means the same key, and
		// the managed entry is that one's (below).
		another := p.build && last[p.key] != i && made[last[p.key]].written != p.written
		// takesScope: the row is a dependency that writes no <scope>, and so
		// takes the scope of the entry that manages it (mvnManagedAnswer).
		// Not an entry of dependencyManagement or a plugin's dependency,
		// which management does not reach; not a kind that is not known
		// (which entry manages it is told by its kind); and not a
		// declaration Maven gives no managed entry (another).
		takesScope := !r.managed && !r.inPlugin && !r.scopeWritten && p.kindWhy == "" && !another
		// displaced: the pom's own declaration that a profile declares too,
		// on or of a state that is not known. The profile's declaration is
		// put in its place whole, with whatever scope that one writes, so
		// the row is stored with the scope it writes. Where the pom's own
		// declaration stands, the managed scope is its scope, and that is
		// what says whether it is taken from the reactor (ask): Maven
		// 3.10.3 gives "[system]" for it under an entry at system, with the
		// profile on and with it off.
		displaced := own && (replaced[p.written] || maybeDeclared[p.written])
		// entry is the answer that gave the row what the entry manages, and
		// given that one did: with nothing before it whose content is not
		// known.
		var entry mvnManagedAnswer
		asked, given := false, false
		switch {
		case own && r.version != "" && replaced[p.written]:
			out[i].dropped = true
		case p.version.why != "":
			withhold(p.version.why)
		case p.version.text != "":
			dep.Version, dep.Requirement = p.version.text, dep.Name+":"+p.version.text
			if p.far && !strings.Contains(p.version.text, "${") {
				dep.VersionHosts = chainHostList
			}
			if own {
				for _, other := range maybe[p.written] {
					// A profile whose state is not known declares it too: the
					// same version either way is a version.
					if other.why != "" || other.text != p.version.text {
						withhold(model.VersionReasonProfileNotDetermined)
						break
					}
				}
			}
		case r.inPlugin:
			// A plugin's own dependency that writes no version is given
			// none. Maven applies dependencyManagement to the project's
			// dependencies and never to a plugin's: it refuses the pom
			// (Maven 3.10.3: "'build.plugins.plugin[...].dependencies
			// .dependency.version' for org.ow2.asm:asm:jar is missing",
			// with an entry for the artifact in the pom, in its parent, or
			// with the dependency written at a version in the plugin's
			// pluginManagement). No reason: nothing manages it.
		case p.kindWhy != "":
			// Which entry manages it is told by its type and classifier.
			withhold(p.kindWhy)
			// It may be of the kind of any entry of its name (Maven 3.10.3,
			// <type>${env.T}</type> under an entry for the jar at 4:
			// "g:m:jar:4" with T set to jar). What is recorded here and
			// below is read for a dependency only: a row that is itself an
			// entry of dependencyManagement takes nothing (noteTakes).
			rd.take(i, mvnTake{open: true})
		default:
			entry, asked = e.managedEntry(rd, p.group, p.artifact, p.kind), true
			v, found, stop, via, g, before := entry.version, entry.found, entry.stop, entry.hosts, entry.gap, entry.before
			if another {
				// Another declaration of the build means the same key and
				// comes after it: the managed version is that one's.
				break
			}
			if withVersion[p.written] {
				// A profile that is on declares it with a version: that
				// declaration is the build's, and no managed version is
				// given to this one.
				g, before = worseReason(g, model.VersionReasonProfileManaged), worseReason(before, model.VersionReasonProfileManaged)
			}
			if len(maybe[p.written]) > 0 {
				g, before = worseReason(g, model.VersionReasonProfileNotDetermined), worseReason(before, model.VersionReasonProfileNotDetermined)
			}
			gap = worseReason(gap, g)
			switch {
			case found && before == "":
				dep.Version, dep.VersionSource = v, SourceManaged
				dep.VersionHosts = mergeHosts(chainHostList, via)
				given = true
			case found:
				dep.VersionReason = before
				if !withVersion[p.written] {
					// The entry is the dependency's in the builds in which
					// no profile of the machine declares it with a version
					// (Maven 3.10.3, such a profile off: "g:m:jar:4", the
					// entry's). Not where a profile of the default build
					// declares the dependency with a version: that
					// declaration is the build's, and this one takes
					// nothing. (Where something before the entry is not
					// known, a parent or a BOM that could not be obtained,
					// the tree is not read whole and every entry of it
					// stays.)
					rd.take(i, mvnTake{version: v, has: true})
				}
			case gap != "":
				dep.VersionReason = gap
				if !entry.held {
					// Which entry manages it is not known: an entry keyed
					// by a value of the machine may, or one behind it
					// (Maven 3.10.3, an entry for ${env.G}:m before the one
					// for g:m at 4: "g:m:jar:4" with G set to x). Not so
					// where an entry that was read manages it and cannot
					// say at what version (held): no other entry is its.
					rd.take(i, mvnTake{open: true})
				}
			case stop:
				// An entry manages it and cannot say at what version: its
				// version is empty, or holds a reference nothing sets or
				// that names a value this reader does not read. Withheld
				// with the reason (a version ${project.url} is one such).
				dep.VersionReason = model.VersionReasonValueNotRead
			}
		}
		if !takesScope || out[i].dropped {
			continue
		}
		if !asked {
			// The dependency writes its version, and the entry that manages
			// it gives it a scope all the same: asked for that alone, with
			// a question that asks no package repository (managedScope).
			// The answer changes nothing else of the row, and joins no
			// reason another row is given (gap). An entry that cannot say
			// at what version gives its scope too: the version is the
			// dependency's own. Whether an entry answered at all is the
			// answer's scopeIs, below.
			entry = e.managedScope(rd, p.group, p.artifact, p.kind)
			given = entry.before == ""
		}
		if !given {
			// No entry is known to manage it: its scope is the one it had
			// before the managed scope was read (compile).
			if entry.stop {
				// The question stopped at an entry of a pom that was read,
				// and what that entry gives is not known: only a profile
				// whose state is not known holds it, its key or its version
				// is written with a value that is not known. The scope it
				// would give is not known either, and the row asks the
				// reactor for nothing that is decided (Maven 3.10.3, an
				// entry at system in a profile the machine activates:
				// "[system]" where it is on, "[compile]" where it is off).
				// A row with no version is never marked, so this is for the
				// row that writes its own.
				out[i].ask = mvnAskOf(p.kind, true, false, "")
			}
			continue
		}
		switch entry.scopeIs {
		case mvnScopeNone:
			// No entry answered: the row keeps the scope and the ask it
			// has.
		case mvnScopeKnown:
			// An entry that writes no scope gives compile, which is what
			// the row has already.
			if !displaced {
				out[i].managedType = mvnRowScope(entry.scope, false)
			}
			out[i].ask = mvnAskOf(p.kind, true, true, entry.scope)
		case mvnScopeUndecided:
			// The entry is known and its scope is not: the row keeps the
			// scope it had, and asks the reactor for nothing that is decided.
			out[i].ask = mvnAskOf(p.kind, true, false, "")
		}
	}
	return out
}

// readPomAlone reads one pom with no clone around it: by the stages, as a
// build of that one pom with no command line, no parent that can be found
// and no file to look for; and a text that is not a pom Maven can read, by
// its text alone (parsers.go: parsePomVersions).
//
// A dependency that writes no version is given none: what manages it is the
// tree's to say (pomTree.read), and a pom alone has no tree.
func readPomAlone(content string) []model.LibyearDep {
	m, err := decodePom(content, "")
	if err != nil {
		deps, _ := parsePomVersions(content, pomProfileEnv{})
		return deps
	}
	t := newPomTree("", nil)
	e := &mvnEffective{tree: t, role: mvnRoleBuild, chain: []*pomModel{m}, artifact: m.artifact, group: m.group, version: m.version}
	e.layers = []*mvnInjected{injectProfiles(m, t.profileStates(nil, m, mvnRoleBuild, ""))}
	if m.parent != nil {
		e.parentGroup, e.parentVer = m.parent.group, m.parent.version
		if e.group == "" {
			e.group = m.parent.group
		}
		if e.version == "" {
			e.version = m.parent.version
		}
	}
	stripped := stripXMLComments(content)
	var spans pomSpans
	if len(m.profiles) > 0 {
		var ok bool
		if spans, ok = pomProfileSpansOf(stripped); !ok || len(spans) != len(m.profiles) {
			spans = nil
		}
	}
	deps, _, _ := stagedRows(valueRowsWith(mvnUnmanaged{e}, e.layers[0].states, m, "", nil, pomScanRows(stripped), spans, nil), false)
	return deps
}

// mvnUnmanaged is an effective model that gives no managed version.
type mvnUnmanaged struct{ *mvnEffective }

func (mvnUnmanaged) managedEntry(*mvnReading, string, string, pomDepKind) mvnManagedAnswer {
	return mvnManagedAnswer{}
}

func (mvnUnmanaged) managedScope(*mvnReading, string, string, pomDepKind) mvnManagedAnswer {
	return mvnManagedAnswer{}
}
