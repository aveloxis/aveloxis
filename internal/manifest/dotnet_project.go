// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/xml"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// The reader of a .NET project file (*.csproj, *.fsproj, *.vbproj): its
// <PackageReference> ELEMENTS, wherever they stand and however they are
// laid out. Until 0.30.4 the file was read a line at a time, and a valid
// project file lost dependencies and versions: a version written as a child
// element, attributes on the lines after the tag's name, a second element
// on a line, single quotes, white space round "=", a VersionOverride, and a
// list of packages in one Include.
//
// MSBuild is not run, and was not run to write this reader. What it reads
// rests on two kinds of rule.
//
// Rules of XML, which every XML reader keeps:
//   - an element is its tag, from "<" to ">", on however many lines, with a
//     ">" inside a quoted value belonging to the value (pomNextMarkup);
//   - an attribute is a name, "=", and a value in double or single quotes,
//     with white space allowed round the "=" and a reference such as &amp;
//     read as its character (xmlStartTagAttributes);
//   - a tag that is not XML (a value without quotes, a bare "&") is no
//     element;
//   - what stands inside a comment, a CDATA section or a processing
//     instruction is no element.
//
// Documented behaviour of MSBuild and NuGet, not run here:
//   - a child element of an item is its metadata, as an attribute of the
//     same name is: <Version>1.0</Version> inside the element is the
//     version;
//   - Include is a list of items separated by semicolons, each trimmed, an
//     empty one none;
//   - VersionOverride is the version of a reference under central package
//     management.
//
// What is not modelled is left as the reader of lines left it, or answered
// with no version. Never with a guessed one:
//   - A property, item or metadata reference ($(X), @(X), %(X)) is not
//     expanded. A version that holds one is stored as written, which is no
//     version to the readers behind this one. An Include that holds one is
//     one name as written, not split: a semicolon inside an expression
//     separates no items, and what a property stands for is not known.
//   - Update and Remove declare no reference, and are not applied to the
//     references there are.
//   - An Exclude is not applied. The Include of an element that writes one
//     is one name as written, not split: which items of the list stay is
//     not worked out.
//   - A Condition, on the element or on a group round it, is not evaluated:
//     each element is a reference.
//   - The names of the element and of its attributes are matched as
//     written (PackageReference, Include, Version, VersionOverride,
//     PrivateAssets), as they always were.
//   - A version written more than once for one element (an attribute and a
//     child, Version and VersionOverride, two children) is read when every
//     writing says the same, and is not read when they differ.
//   - A child version that is more than plain text (it has an attribute of
//     its own, such as a Condition, or holds an element, a CDATA section, an
//     instruction or a reference) is not read.
//   - PrivateAssets marks a build-only package where it is written as an
//     attribute, as before. The child-element form is not read.
//   - A file in an encoding other than UTF-8 and UTF-16 is not decoded. Its
//     ASCII is read as written. A value of a start tag that holds a byte
//     that is not UTF-8 is handed on with that byte, as the file writes it
//     (xmlStartTagAttributes).
//
// What one element gives its rows is no more text than the element holds,
// and one value's worth of version for the packages of a list
// (dotnetVersion.text), so that a file is never read into many times its
// own size of rows.

// dotnetReferenceElement is the element that names a package. Its name is
// matched whole: <GlobalPackageReference> and a project's own item types
// whose names hold the word are other elements. (The reader of lines took
// any line with the word and an Include on it, so that
// <None Include="UsesPackageReference.pfx" /> was a dependency.)
const dotnetReferenceElement = "PackageReference"

// dotnetProjectNames are the names of the packages a project file
// references: the names of the rows dotnetProjectVersions reads, so that
// the name inventory and the version reader cannot disagree about one file.
func dotnetProjectNames(content string) []string {
	var names []string
	for _, d := range dotnetProjectVersions(content) {
		names = append(names, d.Name)
	}
	return names
}

// dotnetProjectVersions are the package references of a project file, one
// row for each name of each <PackageReference> element that has an
// Include, in the order written, a name written twice twice.
//
// A row's requirement is the element's start tag as written, which is the
// line it always was for an element written on one line. For a package of a
// list it is the package's own item of the list: the tag is one text, and
// stored with every row of a long list it would be the square of itself.
// A row's type is "runtime", or "build" for PrivateAssets="all" (v0.27.44:
// a build or analyzer package that never flows to the output).
//
// The document is read once: its comments are taken out
// (stripXMLComments, as before: a comment that never ends takes the rest of
// the document), and its markup is walked a piece at a time
// (pomLooseMarkup, which passes over a CDATA section and an instruction
// whole and reads on behind markup that does not end). One element is open
// at a time, so the walk is linear in the document whatever it holds.
func dotnetProjectVersions(content string) []model.LibyearDep {
	content = stripXMLComments(content)
	walk := pomLooseMarkup{text: content}
	var deps []model.LibyearDep
	// open is the reference whose children are being read: nil outside
	// one. Its rows are the last ones of deps.
	//
	// At its own end tag its rows take the version its children wrote too.
	// A reference that does not end there (the next one starts inside it,
	// another element's end tag closes it, the document ends) is not well
	// formed: what its children wrote may be another element's, and is
	// left. Its rows keep the version its start tag wrote, which is the
	// element's own, as they always did.
	var open *dotnetOpenReference
	for i := 0; ; {
		m := walk.next(i)
		if m.kind == pomNoMarkup {
			break
		}
		i = m.end
		isStart := m.kind == pomOpenTag || m.kind == pomEmptyTag
		if !isStart || m.name != dotnetReferenceElement {
			if open != nil && open.read(content, m) {
				if m.name == dotnetReferenceElement {
					for row := open.first; row < len(deps); row++ {
						deps[row].Version = open.version.text(len(deps) - open.first)
					}
				}
				open = nil
			}
			continue
		}
		open = nil
		tag := content[m.at:m.end]
		ref := dotnetReferenceOf(tag)
		first := len(deps)
		// Room for a list's rows at once: grown a row at a time, a long
		// list is copied over and over.
		deps = slices.Grow(deps, len(ref.names))
		for _, name := range ref.names {
			requirement := tag
			if len(ref.names) > 1 {
				requirement = name
			}
			deps = append(deps, model.LibyearDep{Name: name, Version: ref.version.text(len(ref.names)),
				Requirement: requirement, Type: ref.scope, Manager: "nuget"})
		}
		if m.kind == pomOpenTag {
			open = &dotnetOpenReference{first: first, version: ref.version}
		}
	}
	return deps
}

// dotnetReference is what one <PackageReference> start tag says.
type dotnetReference struct {
	names   []string
	version dotnetVersion
	scope   string
}

// dotnetReferenceOf reads one start tag of the reference element. A tag
// without an Include has no names, and so no rows: an Update, a Remove, an
// item definition, and a tag that is not XML, which has no attributes and
// is no element.
func dotnetReferenceOf(tag string) dotnetReference {
	ref := dotnetReference{scope: "runtime"}
	include, exclude := "", false
	seen := map[string]bool{}
	for _, a := range xmlStartTagAttributes(tag) {
		// Of an attribute written twice the first is read, as it was.
		// A name with a prefix is another name.
		if a.Name.Space != "" || seen[a.Name.Local] {
			continue
		}
		seen[a.Name.Local] = true
		switch {
		case a.Name.Local == "Include":
			include = a.Value
		case a.Name.Local == "Exclude":
			exclude = true
		case dotnetIsVersionMetadata(a.Name.Local):
			ref.version.write(a.Value)
		case a.Name.Local == "PrivateAssets" && strings.EqualFold(a.Value, "all"):
			ref.scope = model.ScopeBuild
		}
	}
	ref.names = dotnetIncludeNames(include, exclude)
	return ref
}

// dotnetIsVersionMetadata reports whether a reference's version is written
// under the name, as an attribute or as a child element: Version, and
// VersionOverride, which is the version of a reference under central
// package management.
func dotnetIsVersionMetadata(name string) bool {
	return name == "Version" || name == "VersionOverride"
}

// dotnetIncludeNames are the packages one Include names: its items,
// separated by semicolons, each without the white space round it, an empty
// one none (MSBuild's documented reading of an item list; the .NET
// runtime's own Microsoft.Windows.Compatibility.csproj writes
// "A; B; C").
//
// An Include that holds a property, item or metadata reference is one name
// as written, as it was: it is not a package name (no registry is asked for
// it), and it is not split, because a semicolon inside an expression such
// as $(X.Replace(';', '-')) separates no items, and a part of one could
// read as a name nobody wrote.
//
// So is the Include of an element that writes an Exclude (whole): an
// Exclude takes items out of the list, and which ones is not worked out.
// A list left whole is no package name, as it was before lists were read;
// one package is its row, as it always was.
func dotnetIncludeNames(include string, whole bool) []string {
	for _, opener := range []string{"$(", "@(", "%("} {
		whole = whole || strings.Contains(include, opener)
	}
	if whole && include != "" {
		return []string{include}
	}
	var names []string
	for _, item := range strings.Split(include, ";") {
		if item = strings.TrimSpace(item); item != "" {
			names = append(names, item)
		}
	}
	return names
}

// dotnetVersion is the version of one reference, from every place the
// element writes it.
type dotnetVersion struct {
	written bool
	value   string
	// unsure: the writings differ, or one of them is not plain text.
	// Which one the build takes is MSBuild's to say, and it was not asked:
	// the version is not read.
	unsure bool
}

// write records one writing of the version.
func (v *dotnetVersion) write(value string) {
	if v.written && v.value != value {
		v.unsure = true
	}
	v.written, v.value = true, value
}

// text is the version each of the rows of one element stores: "" when none
// is written or it is not sure.
//
// The packages of a list share one value's worth of version text between
// them (pkgid.MaxNameBytes, the most one stored value holds): a list whose
// rows would hold more has rows without a version. A real list is far
// inside it (two hundred packages at a version of thirteen bytes). Without
// it one element is read into the square of its length: half a megabyte of
// one-letter names, each with the other half as its version. One package
// keeps its version whatever its length, as it always did: that is the
// element's own text once.
func (v dotnetVersion) text(rows int) string {
	if v.unsure || (rows > 1 && rows*len(v.value) > pkgid.MaxNameBytes) {
		return ""
	}
	return v.value
}

// dotnetOpenReference is a <PackageReference> element whose start tag was
// read and whose end tag was not yet: its rows are deps[first:], and its
// children are read for the version.
type dotnetOpenReference struct {
	first   int
	version dotnetVersion
	// depth is the number of elements open inside the reference.
	depth int
	// child is the direct child being read when it is a version ("" for
	// none, which it is whenever depth is 0), childAt where its text
	// starts, and childPlain whether its start tag is its name alone.
	child      string
	childAt    int
	childPlain bool
}

// read takes the next tag inside the reference, and reports whether it
// ended the reference. Only a DIRECT child is the reference's metadata: a
// <Version> inside another child is that child's. A CDATA section and an
// instruction are passed over here, and are seen in the text of the child
// they stand in.
func (o *dotnetOpenReference) read(content string, m pomMarkup) (ended bool) {
	switch m.kind {
	case pomOpenTag:
		if o.depth == 0 && dotnetIsVersionMetadata(m.name) {
			o.child, o.childAt, o.childPlain = m.name, m.end, dotnetPlainTag(content, m)
		}
		o.depth++
	case pomEmptyTag:
		if o.depth == 0 && dotnetIsVersionMetadata(m.name) {
			// <Version/> writes an empty version, whatever attribute it
			// has: beside another writing it differs from it, and alone
			// it is no version.
			o.version.write("")
		}
	case pomEndTag:
		if o.depth == 0 {
			return true // the end tag that closes the reference
		}
		o.depth--
		// The child's own end tag. (The depth says so. Without it an end
		// tag inside the child would end it early, and the value would
		// be refused all the same, for the "<" of that element: the test
		// is here for what it says, and no input shows its absence.)
		if o.depth == 0 && o.child != "" {
			// The child's text is plain when no markup stands in it (an
			// element, a CDATA section, an instruction and a "<" that
			// opens no tag each hold a "<") and no reference (&amp;).
			// One that is not plain, or whose start tag has an attribute
			// of its own (a Condition), is not read, and neither is the
			// version of its reference.
			text := content[o.childAt:m.at]
			if m.name != o.child || !o.childPlain || strings.ContainsAny(text, "&<") {
				o.version.unsure = true
			}
			o.version.write(strings.TrimSpace(text))
			o.child = ""
		}
	}
	return false
}

// dotnetPlainTag reports whether a tag is its name alone: it writes no
// attribute.
func dotnetPlainTag(content string, m pomMarkup) bool {
	tag := strings.TrimSuffix(strings.TrimSuffix(content[m.at:m.end], ">"), "/")
	return strings.TrimRight(tag, pomWhiteSpace) == "<"+m.name
}

// xmlStartTagAttributes are the attributes of one start tag (from its "<"
// to its ">"), as XML reads them: a value in double or single quotes, white
// space allowed round the "=", a character or entity reference read as its
// character. A tag XML does not read (a value without quotes, a bare "&", a
// character XML forbids) has none.
//
// It is Go's XML decoder asked for one token, so that this package has no
// rule of its own for what an attribute is. xmlAttrFold (packages.config)
// and extractXMLAttr (Directory.Packages.props) look for name=" in an
// element's text, and know neither single quotes nor white space round the
// "=".
//
// The decoder reads UTF-8 alone, and a manifest in an 8-bit encoding is
// not decoded when it is read: a tag with a letter outside ASCII in a
// label or a condition was refused whole, and its reference lost. So each
// byte that is not UTF-8 is handed to the decoder as a stand-in it gives
// back (dotnetByteStandIn), and each value is handed on with the stand-ins
// put back as the bytes the file wrote. The values in ASCII are read as
// written. A value that holds such a byte is handed on with it, as the
// reader of lines handed it on: a NAME is identity and is never repaired,
// so a name with such a byte is one the text cleaning would change, and
// the collector leaves it out and counts it (scanDependencies); a version
// with one is no version. (The first form of this repair handed the
// decoder U+FFFD and kept it: the cleaning keeps that character, so a
// repaired name was stored in the name inventory, and two names that
// differed in one such byte became one; review of 0.30.4.) An attribute
// whose NAME holds such a byte is no name to the decoder, and its tag is
// still refused.
//
// A stand-in is a character a file can write too, and put back as a byte
// it would be a byte nobody wrote ("Evil" and U+F741 would be the package
// "EvilA"). Two rules keep that from happening. A character of the range
// that the file writes in a repaired tag is handed to the decoder as the
// stand-ins of its own three bytes, so it comes back as those bytes: as
// written. (Its bytes are ordinary text of an 8-bit or double-byte
// encoding, 0xEF and then 0x9C to 0x9F and 0x80 to 0xBF, so such a tag is
// one a real file can hold, and it was a row before this reader.) And the
// stand-ins written are counted: a tag whose decoded values hold any other
// number of them wrote one as a character reference, which cannot be told
// from the repair's, and is refused whole, like a tag XML does not read.
// A tag that is valid UTF-8 is never repaired, and what it writes in that
// range stays as written.
func xmlStartTagAttributes(tag string) []xml.Attr {
	repaired, written := !utf8.ValidString(tag), 0
	if repaired {
		tag, written = dotnetBytesAsStandIns(tag)
	}
	// The decoder gives no token with an error, so the token alone would
	// say as much; the error is asked for what it is.
	tok, err := xml.NewDecoder(strings.NewReader(tag)).RawToken()
	if err != nil {
		return nil
	}
	start, _ := tok.(xml.StartElement)
	if repaired {
		// Every stand-in the repair wrote is in a value: one in an
		// attribute's name is no name character, and the decoder has
		// refused the tag already.
		decoded := 0
		for _, a := range start.Attr {
			for _, r := range a.Value {
				if isDotnetByteStandIn(r) {
					decoded++
				}
			}
		}
		if decoded != written {
			return nil
		}
		for i := range start.Attr {
			start.Attr[i].Value = dotnetStandInsAsBytes(start.Attr[i].Value)
		}
	}
	return start.Attr
}

// dotnetByteStandIn is the first of 256 characters of Unicode's private use
// area that stand, one for one, for the bytes of a tag that are not UTF-8
// while the XML decoder reads it: dotnetByteStandIn+b for the byte b. They
// are characters XML allows in a value and not in a name.
const dotnetByteStandIn = 0xF700

// dotnetBytesAsStandIns is tag with each byte that is not part of a UTF-8
// sequence written as its stand-in, each character of the stand-in range
// that the tag itself holds written as the stand-ins of its bytes, and how
// many stand-ins it wrote. One pass over the tag; the result is at most
// three times its length.
func dotnetBytesAsStandIns(tag string) (repaired string, written int) {
	var b strings.Builder
	b.Grow(len(tag) + len(tag)/2)
	for i := 0; i < len(tag); {
		r, size := utf8.DecodeRuneInString(tag[i:])
		if r == utf8.RuneError && size == 1 {
			b.WriteRune(rune(dotnetByteStandIn) + rune(tag[i]))
			written++
		} else if isDotnetByteStandIn(r) {
			for k := 0; k < size; k++ {
				b.WriteRune(rune(dotnetByteStandIn) + rune(tag[i+k]))
				written++
			}
		} else {
			b.WriteString(tag[i : i+size])
		}
		i += size
	}
	return b.String(), written
}

// dotnetStandInsAsBytes is value with each stand-in written as the byte it
// stands for: the value as the file wrote it. It is asked only of the values
// of a repaired tag in which every stand-in is the repair's own
// (xmlStartTagAttributes counts them), so each comes back as the byte the
// file wrote there.
func dotnetStandInsAsBytes(value string) string {
	if !strings.ContainsFunc(value, isDotnetByteStandIn) {
		return value
	}
	b := make([]byte, 0, len(value))
	for _, r := range value {
		if isDotnetByteStandIn(r) {
			b = append(b, byte(r-dotnetByteStandIn))
			continue
		}
		b = utf8.AppendRune(b, r)
	}
	return string(b)
}

func isDotnetByteStandIn(r rune) bool {
	return r >= dotnetByteStandIn && r <= dotnetByteStandIn+0xFF
}
