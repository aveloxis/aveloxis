// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"

	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// PomOwnCoordinates are the group and the artifact a pom gives its own
// project, read as Maven reads them; ok is false, and both parts are "",
// when the pom does not say. It is PomOwnName without the reason.
func PomOwnCoordinates(content string) (group, artifact string, ok bool) {
	group, artifact, why := PomOwnName(content)
	return group, artifact, why == PomNamed
}

// PomNoName says why a pom was given no name (PomOwnName). The values are a
// fixed vocabulary: the distribution scanner counts them in its log, one
// count per value.
type PomNoName string

// The reasons, in the order PomOwnName looks for them.
const (
	// PomNamed: the pom has a name.
	PomNamed PomNoName = ""
	// PomNotDecodable: the text is in an encoding that was not made out.
	// UTF-16 is decoded when it starts with its byte-order mark
	// (decodeManifestBytes). UTF-16 without one, and UTF-32, leave a NUL
	// among the first four bytes, which is how XML itself tells them.
	PomNotDecodable PomNoName = "not_decodable"
	// PomNotWellFormed: the text is not one XML document as far as this
	// reader looks: something other than white space, comments,
	// instructions and a document type stands before the root; a tag, a
	// comment, an instruction or a CDATA section does not end; an
	// instruction has no name; an end tag does not close the element that
	// is open; the root never closes; or something other than white space,
	// comments and instructions follows it. A document type with an
	// internal subset is counted here too (pomProlog).
	PomNotWellFormed PomNoName = "not_well_formed"
	// PomNotAProject: the root element is not <project>.
	PomNotAProject PomNoName = "not_a_project_pom"
	// PomWrittenTwice: an element the name is read from is written twice.
	PomWrittenTwice PomNoName = "element_written_twice"
	// PomNoCoordinates: the project has no artifactId, or no group of its
	// own and none of a parent.
	PomNoCoordinates PomNoName = "no_coordinates"
	// PomProperty: a part of the name is written with a property.
	PomProperty PomNoName = "property"
	// PomNotAPackageName: the two parts are no Maven package name.
	PomNotAPackageName PomNoName = "not_a_package_name"
)

// PomNoNames are the reasons a pom has no name, in the order they are
// looked for.
var PomNoNames = []PomNoName{PomNotDecodable, PomNotWellFormed, PomNotAProject, PomWrittenTwice, PomNoCoordinates, PomProperty, PomNotAPackageName}

// PomOwnName are the group and the artifact a pom gives its own project,
// read as Maven reads them, from the DIRECT children of <project>:
//
//   - the group is <project><groupId>; a project that writes none has its
//     parent's, <project><parent><groupId> (a module inherits its group);
//   - the artifact is <project><artifactId>, which is never inherited.
//
// No other element of the document is a coordinate of the project. A
// <groupId> or an <artifactId> of a dependency, a managed entry, a plugin,
// a profile, an exclusion or a relocation is another package's, and the
// parent's artifactId is the parent's (SR-6: a name put together from them
// is a package that does not exist, or somebody else's). The text is cut
// into markup by the reader the dependency rows are read with
// (pomNextMarkup, which pomChildTexts walks) and an element's text is
// pomCharData's (SR-17), so a comment, a CDATA section, an attribute and
// white space inside a tag are read here as they are there.
//
// When the pom does not say, both parts are "" and why is the reason:
//
//   - PomNotDecodable: the text is in an encoding that is not made out;
//   - PomNotWellFormed: the text is not one document whose tags nest
//     (pomProlog, pomOwnElements). Which element stands where is then not
//     known, and an element of a dependency could be taken for the
//     project's;
//   - PomNotAProject: the root element is not <project> (a namespace
//     prefix makes it another name, and Maven refuses the pom);
//   - PomWrittenTwice: the project has two groupId or two artifactId
//     elements or two parents, or its parent has two groupId elements.
//     Maven refuses the pom, and which of the two is meant is a guess;
//   - PomNoCoordinates: the project has no artifactId, or no group and no
//     parent's group; a <groupId> written empty is not inherited (Maven
//     refuses it);
//   - PomProperty and PomNotAPackageName: the two parts are not a Maven
//     package name by the grammar the dependency inventory uses
//     (pkgid.ValidName, the one rule that decides both). The first is a
//     part written with a property (${project.groupId}, ${revision}):
//     Maven works it out from the whole build, and it is not worked out
//     here. The second is a template placeholder, a space, a slash, a
//     letter that is not ASCII or an element inside the value (Maven
//     refuses each), and a part that starts with a dot or a dash or a name
//     longer than the grammar's bound (Maven names those; no project is
//     known to have one).
//
// It does not decide whether Maven would build the pom. A pom Maven refuses
// for a reason that leaves no doubt about the name still gives what its own
// elements say: an element Maven does not know, an entity Maven does not
// define in another element, a comment that holds two dashes, and a second
// copy of an element the name is not read from.
//
// The document is read once from its first byte to its last, whatever it
// holds, and copied a fixed number of times: for the decoding, and each of
// the two values when it is read. The caller bounds its size (the
// distribution scanner reads files the forge serves inline, under one
// megabyte). What is kept while it is read is one name for each element
// that is open, each a piece of the document.
func PomOwnName(content string) (group, artifact string, why PomNoName) {
	// The text as the manifest readers take a file's bytes: UTF-16 with its
	// byte-order mark decoded, one UTF-8 byte-order mark dropped.
	doc := string(decodeManifestBytes([]byte(content)))
	// A NUL among the first four bytes: UTF-16 without its mark, or UTF-32.
	if strings.IndexByte(doc[:min(len(doc), 4)], 0) >= 0 {
		return "", "", PomNotDecodable
	}
	own, why := pomOwnElements(doc)
	if why != PomNamed {
		return "", "", why
	}
	written := own.group.text
	if own.group.n == 0 {
		written = own.parentGroup.text
	}
	group, artifact = pomCharData(written), pomCharData(own.artifact.text)
	if pkgid.ValidName(pomNameManager, group+":"+artifact) {
		return group, artifact, PomNamed
	}
	// The grammar decided; what follows only says which kind of no it is.
	switch {
	case group == "" || artifact == "":
		return "", "", PomNoCoordinates
	case strings.Contains(group+artifact, "${"):
		return "", "", PomProperty
	}
	return "", "", PomNotAPackageName
}

// pomNameManager is the package manager a Maven package's name is checked
// under (pkgid.ValidName), as the libyear writers spell it.
const pomNameManager = "maven"

// pomWritten is an element the name of a pom is read from: how many times
// it is written where it is looked for, and its text as written between its
// tags. The text is of use when the element is written once: a pom that
// writes it twice has no name.
type pomWritten struct {
	n    int
	text string
}

// pomOwn are the elements the name of a pom is read from: the project's
// groupId and artifactId and its parent's groupId, and how many parent
// elements the project has.
type pomOwn struct {
	group, artifact, parentGroup pomWritten
	parents                      int
}

// pomOwnElements reads a pom's text once and gives the elements its name is
// read from, when the text is one well-formed element named project:
//
//   - before the root stand only what pomProlog passes over;
//   - every end tag closes the element that is open, by its name. Counting
//     the tags is not enough: a file whose tags balance in number and not
//     in name put the coordinates of a dependency at the depth of the
//     project's own;
//   - the root closes, and behind it stand only white space, comments and
//     instructions. A second root, words and a CDATA section are each
//     refused by Maven, and one rule covers the three: with a second
//     project behind the first, which of the two is the pom's is a guess;
//   - every instruction has a name (pomNextOwnMarkup).
//
// An element the name is read from that is written twice is PomWrittenTwice
// and no name: Maven refuses the pom, and the first of the two is a guess.
//
// One pass, with the names of the open elements kept on a stack: time and
// memory are linear in the text.
func pomOwnElements(doc string) (own pomOwn, why PomNoName) {
	root, why := pomProlog(doc)
	if why != PomNamed {
		return pomOwn{}, why
	}
	if root.name != "project" {
		return pomOwn{}, PomNotAProject
	}
	var open []string
	if root.kind == pomOpenTag {
		open = append(open, root.name)
	}
	i := root.end
	// reading is the element whose text is being read, from readingAt, and
	// readingDepth the number of open elements with it open. No second one
	// opens before it closes: each is looked for at one depth, and what
	// opens inside it stands deeper.
	var reading *pomWritten
	readingAt, readingDepth := 0, 0
	for len(open) > 0 {
		m := pomNextOwnMarkup(doc, i)
		i = m.end
		switch m.kind {
		case pomNoMarkup, pomUnendedMarkup:
			return pomOwn{}, PomNotWellFormed
		case pomOpenTag, pomEmptyTag:
			var written *pomWritten
			switch {
			case len(open) == 1 && m.name == "groupId":
				written = &own.group
			case len(open) == 1 && m.name == "artifactId":
				written = &own.artifact
			case len(open) == 1 && m.name == "parent":
				own.parents++
			case len(open) == 2 && open[1] == "parent" && m.name == "groupId":
				written = &own.parentGroup
			}
			if written != nil {
				written.n++
			}
			if m.kind == pomEmptyTag {
				continue
			}
			open = append(open, m.name)
			if written != nil {
				reading, readingAt, readingDepth = written, m.end, len(open)
			}
		case pomEndTag:
			if m.name != open[len(open)-1] {
				return pomOwn{}, PomNotWellFormed
			}
			if reading != nil && len(open) == readingDepth {
				reading.text, reading = doc[readingAt:m.at], nil
			}
			open = open[:len(open)-1]
		}
	}
	for {
		m := pomNextOwnMarkup(doc, i)
		if strings.Trim(doc[i:m.at], pomWhiteSpace) != "" {
			return pomOwn{}, PomNotWellFormed
		}
		i = m.end
		switch m.kind {
		case pomComment, pomInstruction:
			continue
		case pomNoMarkup:
			if own.group.n > 1 || own.artifact.n > 1 || own.parents > 1 || own.parentGroup.n > 1 {
				return pomOwn{}, PomWrittenTwice
			}
			return own, PomNamed
		}
		return pomOwn{}, PomNotWellFormed
	}
}

// pomNextOwnMarkup is pomNextMarkup for the reader of a pom's own name,
// which does not read on from one piece more: an instruction with no name,
// where white space, a second question mark or the > stands right behind
// "<?". Maven refuses each where it stands ("<?>", "<??>", "<? x?>"), and
// where "<?>" ends is a guess between two names: at its own > (the element
// behind it is then the pom's) or at the next "?>" (the element is then
// inside the instruction). It is given as markup that does not end, and
// the pom has no name.
func pomNextOwnMarkup(doc string, i int) pomMarkup {
	m := pomNextMarkup(doc, i)
	if m.kind != pomInstruction {
		return m
	}
	// An instruction is "<?" and "?>" at least: the byte behind "<?" is there.
	if c := doc[m.at+len("<?")]; c <= ' ' || c == '?' || c == '>' {
		m.kind = pomUnendedMarkup
	}
	return m
}

// pomWhiteSpace is XML's white space: what may stand between the pieces of
// a document outside its root.
const pomWhiteSpace = " \t\r\n"

// pomProlog is the tag of the root element of a pom's text, found behind
// what may stand before it: white space, comments, processing instructions
// (the XML declaration is one) and a document type. Anything else there,
// and no root at all, is PomNotWellFormed: words before the root are no
// part of a pom (Maven refuses them), and so are an end tag and a CDATA
// section. The one byte-order mark a file may start with is gone already
// (decodeManifestBytes); a second is text before the root. Maven passes
// over two.
//
// A document type is taken to end at its first >. That is not where it
// ends for Maven. Maven 3.10.3 reads a pom whose document type declares
// something of its own (an internal subset), with a > inside the subset
// too, and gives no meaning to an entity declared there (a pom that uses
// one is refused); and it refuses a pom whose system identifier holds a >.
// Here both leave text before the root, and the pom has no name: a subset
// is not read. That is a known difference for a subset that holds a > and
// declares nothing the pom uses, which Maven reads.
func pomProlog(doc string) (root pomMarkup, why PomNoName) {
	i := 0
	for {
		rest := strings.TrimLeft(doc[i:], pomWhiteSpace)
		i = len(doc) - len(rest)
		if strings.HasPrefix(rest, "<!DOCTYPE") {
			end := strings.IndexByte(rest, '>')
			if end < 0 {
				return pomMarkup{}, PomNotWellFormed
			}
			i += end + 1
			continue
		}
		if !strings.HasPrefix(rest, "<") {
			return pomMarkup{}, PomNotWellFormed
		}
		switch m := pomNextOwnMarkup(doc, i); m.kind {
		case pomComment, pomInstruction:
			i = m.end
		case pomOpenTag, pomEmptyTag:
			return m, PomNamed
		default:
			return pomMarkup{}, PomNotWellFormed
		}
	}
}
