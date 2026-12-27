// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// A .NET project file (*.csproj, *.fsproj, *.vbproj) is XML, and its
// packages are <PackageReference> ELEMENTS. The reader used to look at one
// line at a time, so a valid project file lost dependencies and versions:
// an element with its version in a child element, attributes written on the
// lines after the tag's name, a second element on a line, single quotes,
// spaces round "=", a VersionOverride and a list in Include.
//
// MSBuild was not run for these tests (there is no dotnet on the machine
// they were written on). An expectation rests on XML's own rule, which
// every XML reader keeps, or on documented behaviour of MSBuild and NuGet,
// and its comment says which.

// dotnetProjectExtensionsRead are the three extensions every case is read
// under: the three are one format and one reader.
var dotnetProjectExtensionsRead = []string{".csproj", ".fsproj", ".vbproj"}

// dotnetProjectRead reads items, written inside one ItemGroup of a project,
// as a project file of the extension, through the roster as an analysis
// does: the rows as name@version, and the names of the name inventory.
func dotnetProjectRead(t *testing.T, ext, items string) (rows, names []string) {
	t.Helper()
	deps, names := dotnetProjectReadDeps(t, ext, "<Project Sdk=\"Microsoft.NET.Sdk\">\n  <ItemGroup>\n"+items+"\n  </ItemGroup>\n</Project>\n")
	rows = []string{}
	for _, d := range deps {
		rows = append(rows, d.Name+"@"+d.Version)
	}
	return rows, names
}

// dotnetProjectReadDeps reads one whole document as a project file of the
// extension through the roster.
func dotnetProjectReadDeps(t *testing.T, ext, document string) (deps []model.LibyearDep, names []string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "App"+ext)
	if err := os.WriteFile(path, []byte(document), 0o644); err != nil {
		t.Fatal(err)
	}
	decl := NewWalk(filepath.Dir(path), nil).Read(path, Options{})
	if !decl.Claimed || decl.Kind != "*"+ext || decl.Failure != nil {
		t.Fatalf("%s: claimed %v as %q, failure %v", ext, decl.Claimed, decl.Kind, decl.Failure)
	}
	language, names, matched, err := Names(path)
	if err != nil || !matched || language != ".NET" {
		t.Fatalf("%s: names read as language %q, matched %v, err %v", ext, language, matched, err)
	}
	if names == nil {
		names = []string{}
	}
	return decl.Deps, names
}

// dotnetNamesOf are the names of rows written name@version.
func dotnetNamesOf(rows []string) []string {
	names := []string{}
	for _, r := range rows {
		names = append(names, r[:strings.LastIndex(r, "@")])
	}
	return names
}

// The shapes a valid project file writes a reference in. Each is read under
// every extension, and the name inventory names the same packages in the
// same order as the rows.
func TestADotNetProjectFileIsReadByItsElements(t *testing.T) {
	for _, c := range []struct {
		what, items string
		want        []string
	}{
		// XML: an element ends at its ">", wherever on a line that is.
		{"two elements on one line",
			`    <PackageReference Include="A" Version="1.0.0" /><PackageReference Include="B" Version="2.0.0" />`,
			[]string{"A@1.0.0", "B@2.0.0"}},
		// XML: an attribute value is quoted with " or with '.
		{"single-quoted attributes",
			`    <PackageReference Include='C' Version='3.0.0' />`,
			[]string{"C@3.0.0"}},
		// MSBuild (documented, not run): a child element of an item is
		// its metadata, as an attribute of that name is. This is the form
		// Visual Studio writes for a project of the older style.
		{"the version as a child element",
			"    <PackageReference Include=\"D\">\n      <Version>4.0.0</Version>\n    </PackageReference>",
			[]string{"D@4.0.0"}},
		// XML: white space between attributes is any white space.
		{"attributes on the lines after the name",
			"    <PackageReference\n        Include=\"E\"\n        Version=\"5.0.0\" />",
			[]string{"E@5.0.0"}},
		// MSBuild (documented, not run): Update changes items there
		// already are and declares none.
		{"an Update declares no reference",
			`    <PackageReference Update="F" Version="6.0.0" />`,
			[]string{}},
		// XML: attributes have no order.
		{"the version written before the name",
			`    <PackageReference Version="7.0.0" Include="G" />`,
			[]string{"G@7.0.0"}},
		// NuGet (documented, not run): under central package management
		// VersionOverride is the version of the reference that writes it.
		{"a VersionOverride",
			`    <PackageReference Include="H" VersionOverride="8.0.0" />`,
			[]string{"H@8.0.0"}},
		{"a version range, as written",
			`    <PackageReference Include="I" Version="[1.0,2.0)" />`,
			[]string{"I@[1.0,2.0)"}},
		// MSBuild (documented, not run): Include is a list of items
		// separated by semicolons.
		{"two packages in one Include",
			`    <PackageReference Include="J;K" Version="1.0.0" />`,
			[]string{"J@1.0.0", "K@1.0.0"}},
		// Not decided, and left as it was: the names of the element and
		// of its attributes are matched as written.
		{"the element and its attributes in lower case",
			`    <packagereference include="L" version="1.0.0" />`,
			[]string{}},
		// A property is not expanded: the version is stored as written,
		// as it was, and is no version to the readers behind this one.
		{"a property for a version, as written",
			`    <PackageReference Include="M" Version="$(MVersion)" />`,
			[]string{"M@$(MVersion)"}},
		// XML: white space may stand on both sides of "=".
		{"spaces round the equals signs",
			`    <PackageReference Include = "N" Version = "9.0.0" />`,
			[]string{"N@9.0.0"}},
		// MSBuild (documented, not run): Remove takes items away and
		// declares none.
		{"a Remove declares no reference",
			`    <PackageReference Remove="O" />`,
			[]string{}},
		// A condition is not evaluated: each element is a reference, as
		// it was.
		{"one package under two conditions",
			"    <PackageReference Include=\"P\" Version=\"1.0.0\" Condition=\"'$(TargetFramework)' == 'net48'\" />\n" +
				"    <PackageReference Include=\"P\" Version=\"2.0.0\" Condition=\"'$(TargetFramework)' == 'net8.0'\" />",
			[]string{"P@1.0.0", "P@2.0.0"}},
		// XML: a value without quotes is no attribute, and the tag no
		// element.
		{"attribute values without quotes",
			`    <PackageReference Include=Q Version=3.0.0 />`,
			[]string{}},
	} {
		for _, ext := range dotnetProjectExtensionsRead {
			rows, names := dotnetProjectRead(t, ext, c.items)
			if !reflect.DeepEqual(rows, c.want) {
				t.Errorf("%s, %s: rows %q, want %q", ext, c.what, rows, c.want)
			}
			if want := dotnetNamesOf(c.want); !reflect.DeepEqual(names, want) {
				t.Errorf("%s, %s: names %q, want %q", ext, c.what, names, want)
			}
		}
	}
}

// A CDATA section, a processing instruction and a comment hold no element,
// and taking one out loses no element beside it. The reader of lines read
// the document with one space for each section: a section that began on
// the line of one reference and ended on the line of the next made one line
// of the two, and the second reference was lost.
func TestWhatHoldsNoElementHidesNoDotNetReferenceBesideIt(t *testing.T) {
	const a, b = `<PackageReference Include="A" Version="1.0" />`, `<PackageReference Include="B" Version="2.0" />`
	const hidden = `<PackageReference Include="Hidden" Version="9.9" />`
	for _, c := range []struct {
		what, items string
		want        []string
	}{
		{"a section from the line of one reference to the line of the next",
			a + "<Note><![CDATA[\n" + hidden + "\n]]></Note>" + b,
			[]string{"A@1.0", "B@2.0"}},
		{"an instruction from the line of one reference to the line of the next",
			a + "<?note\n" + hidden + "\n?>" + b,
			[]string{"A@1.0", "B@2.0"}},
		{"a comment from the line of one reference to the line of the next",
			a + "<!--\n" + hidden + "\n-->" + b,
			[]string{"A@1.0", "B@2.0"}},
		{"a section, an instruction and a comment on the line of two references",
			a + "<![CDATA[" + hidden + "]]><?n " + hidden + "?><!-- " + hidden + " -->" + b,
			[]string{"A@1.0", "B@2.0"}},
		// A comment that never ends takes the rest of the document, as it
		// did: a parser reads nothing behind it either.
		{"a comment that never ends, between two references",
			a + "\n<!-- " + hidden + "\n" + b,
			[]string{"A@1.0"}},
	} {
		for _, ext := range dotnetProjectExtensionsRead {
			rows, names := dotnetProjectRead(t, ext, c.items)
			if !reflect.DeepEqual(rows, c.want) {
				t.Errorf("%s, %s: rows %q, want %q", ext, c.what, rows, c.want)
			}
			if want := dotnetNamesOf(c.want); !reflect.DeepEqual(names, want) {
				t.Errorf("%s, %s: names %q, want %q", ext, c.what, names, want)
			}
		}
	}
}

// dotnetProjectCase is one text of items and the rows it is read as.
type dotnetProjectCase struct {
	what, items string
	want        []string
}

// dotnetProjectCases reads each case under every extension and compares
// its rows, and the names of the name inventory with them.
func dotnetProjectCases(t *testing.T, cases []dotnetProjectCase) {
	t.Helper()
	for _, c := range cases {
		for _, ext := range dotnetProjectExtensionsRead {
			rows, names := dotnetProjectRead(t, ext, c.items)
			if !reflect.DeepEqual(rows, c.want) {
				t.Errorf("%s, %s: rows %q, want %q", ext, c.what, rows, c.want)
			}
			if want := dotnetNamesOf(c.want); !reflect.DeepEqual(names, want) {
				t.Errorf("%s, %s: names %q, want %q", ext, c.what, names, want)
			}
		}
	}
}

// A child element of a reference is its metadata, as an attribute of the
// same name is (MSBuild's documented rule; not run). The version is read
// from a DIRECT child that is plain text, and from nothing less sure: where
// the element writes its version more than once and the writings differ,
// or a writing is more than text, which one the build takes was not asked
// of MSBuild, and the row has no version. A row is never lost for it.
func TestADotNetReferenceReadsItsVersionFromAChildElement(t *testing.T) {
	ref := func(attrs, children string) string {
		return "<PackageReference Include=\"D\"" + attrs + ">" + children + "</PackageReference>"
	}
	dotnetProjectCases(t, []dotnetProjectCase{
		{"on lines of its own", ref("", "\n      <Version>\n        4.0.0\n      </Version>\n    "), []string{"D@4.0.0"}},
		{"on the line of its reference", ref("", "<Version>4.0.0</Version>"), []string{"D@4.0.0"}},
		{"beside other children",
			ref("", "<PrivateAssets>all</PrivateAssets><Version>4.0.0</Version><IncludeAssets>runtime; build</IncludeAssets>"),
			[]string{"D@4.0.0"}},
		{"with a comment in it", ref("", "<Version>4.0.0<!-- pinned --></Version>"), []string{"D@4.0.0"}},
		{"with white space behind its name", ref("", "<Version >4.0.0</Version >"), []string{"D@4.0.0"}},
		{"a VersionOverride child", ref("", "<VersionOverride>8.0.0</VersionOverride>"), []string{"D@8.0.0"}},
		{"for every package of the Include",
			"<PackageReference Include=\"J;K\"><Version>4.0.0</Version></PackageReference>", []string{"J@4.0.0", "K@4.0.0"}},
		{"not for the reference before it",
			"<PackageReference Include=\"A\" />" + ref("", "<Version>4.0.0</Version>") + "<PackageReference Include=\"Z\" />",
			[]string{"A@", "D@4.0.0", "Z@"}},
		{"not for an empty reference a version element stands behind",
			"<PackageReference Include=\"A\" Version=\"1.0\" /><Version>9.9</Version>", []string{"A@1.0"}},
		// Only a direct child is the reference's.
		{"a version inside another child", ref("", "<Meta><Version>9.9</Version></Meta>"), []string{"D@"}},
		{"a version inside another child, behind an attribute", ref(" Version=\"4.0.0\"", "<Meta><Version>9.9</Version></Meta>"), []string{"D@4.0.0"}},
		{"an empty version inside another child, behind an attribute", ref(" Version=\"4.0.0\"", "<Meta><Version/></Meta>"), []string{"D@4.0.0"}},
		// An empty element opens no level, and an element inside another
		// child is counted: the version behind either is still the
		// reference's own child. (An XML parser gives 1.0 and 1 for the
		// direct Version children of these two.)
		{"behind an empty sibling", ref("", "<PrivateAssets/><Version>1.0</Version>"), []string{"D@1.0"}},
		{"behind a child that holds elements and a version of its own",
			ref("", "<Foo><Bar>x</Bar><Version>9</Version></Foo><Version>1</Version>"), []string{"D@1"}},
		// The names are matched as written.
		{"a child named in lower case", ref("", "<version>9.9</version>"), []string{"D@"}},
		// A child that is more than plain text is not read.
		{"a child with a condition", ref("", "<Version Condition=\"'$(A)' == '1'\">9.9</Version>"), []string{"D@"}},
		{"a child that holds a section", ref("", "<Version><![CDATA[9.9]]></Version>"), []string{"D@"}},
		{"a child that holds text and a section", ref("", "<Version>9.9<![CDATA[.1]]></Version>"), []string{"D@"}},
		{"a child that holds an instruction", ref("", "<Version>9.9<?n .1?></Version>"), []string{"D@"}},
		{"a child that holds a reference", ref("", "<Version>9.9&#46;1</Version>"), []string{"D@"}},
		{"a child that holds an element", ref("", "<Version>9.9<b>.1</b></Version>"), []string{"D@"}},
		{"a child that holds an empty element", ref("", "<Version>9.9<b/></Version>"), []string{"D@"}},
		{"a child that holds a bracket", ref("", "<Version>9.9 < 10</Version>"), []string{"D@"}},
		{"a child ended by another name", ref("", "<Version>9.9</Other>"), []string{"D@"}},
		{"an empty child", ref("", "<Version/>"), []string{"D@"}},
		// Written more than once: read where every writing agrees.
		{"an attribute and a child that agree", ref(" Version=\"4.0.0\"", "<Version>4.0.0</Version>"), []string{"D@4.0.0"}},
		{"an attribute and a child that differ", ref(" Version=\"4.0.0\"", "<Version>9.9</Version>"), []string{"D@"}},
		{"an attribute and an empty child", ref(" Version=\"4.0.0\"", "<Version />"), []string{"D@"}},
		{"an attribute and an empty child with a condition", ref(" Version=\"\"", "<Version Condition=\"x\" />"), []string{"D@"}},
		{"an attribute and a child that is not plain", ref(" Version=\"4.0.0\"", "<Version Condition=\"x\">4.0.0</Version>"), []string{"D@"}},
		{"two children that agree", ref("", "<Version>4.0.0</Version><Version>4.0.0</Version>"), []string{"D@4.0.0"}},
		{"two children that differ", ref("", "<Version>4.0.0</Version><Version>9.9</Version>"), []string{"D@"}},
		{"Version and VersionOverride that agree", "<PackageReference Include=\"D\" Version=\"4.0.0\" VersionOverride=\"4.0.0\" />", []string{"D@4.0.0"}},
		{"Version and VersionOverride that differ", "<PackageReference Include=\"D\" Version=\"4.0.0\" VersionOverride=\"9.9\" />", []string{"D@"}},
		{"VersionOverride and a Version child that differ", ref(" VersionOverride=\"4.0.0\"", "<Version>9.9</Version>"), []string{"D@"}},
		// A reference that does not end at its own end tag is not well
		// formed: its row stays, and what its children wrote is not
		// taken for its version.
		{"a reference closed by another element's end tag",
			"<PackageReference Include=\"D\"><Version>9.9</Version></Other>", []string{"D@"}},
		{"a reference the next one starts inside",
			"<PackageReference Include=\"D\"><Version>9.9</Version><PackageReference Include=\"E\" Version=\"5.0.0\" />", []string{"D@", "E@5.0.0"}},
		{"a reference that never ends, with its version in an attribute",
			"<PackageReference Include=\"D\" Version=\"4.0.0\">\n<PackageReference Include=\"E\" Version=\"5.0.0\" />", []string{"D@4.0.0", "E@5.0.0"}},
		// The version its start tag writes is the element's own, and is
		// kept, as it always was: only what the children wrote is left.
		{"a reference closed by another element's end tag, with a version in an attribute",
			"<PackageReference Include=\"D\" Version=\"4.0.0\"><Version>9.9</Version></Other>", []string{"D@4.0.0"}},
		// A reference that has ended, or that is one empty tag, is not
		// open: a version and an end tag behind it are not its own.
		{"a version and an end tag behind a reference that has ended",
			"<PackageReference Include=\"D\"><Version>1.0</Version></PackageReference><Version>9.9</Version></PackageReference>", []string{"D@1.0"}},
		{"a version and an end tag behind a reference that is one empty tag",
			"<PackageReference Include=\"D\" Version=\"1.0\" /><Version>9.9</Version></PackageReference>", []string{"D@1.0"}},
		{"a reference the next one starts inside, and an end tag behind the two",
			"<PackageReference Include=\"D\"><Version>9.9</Version><PackageReference Include=\"E\" Version=\"5.0.0\" /></PackageReference>",
			[]string{"D@", "E@5.0.0"}},
		{"a reference the next one starts inside, with a version in an attribute",
			"<PackageReference Include=\"D\" Version=\"4.0.0\"><Version>9.9</Version><PackageReference Include=\"E\" Version=\"5.0.0\" />",
			[]string{"D@4.0.0", "E@5.0.0"}},
	})
	// The document may end inside a reference.
	for _, ext := range dotnetProjectExtensionsRead {
		for document, want := range map[string]string{
			"<Project><PackageReference Include=\"D\"><Version>9.9</Version>":                   "",
			"<Project><PackageReference Include=\"D\" Version=\"4.0.0\"><Version>9.9</Version>": "4.0.0",
		} {
			deps, _ := dotnetProjectReadDeps(t, ext, document)
			if len(deps) != 1 || deps[0].Name != "D" || deps[0].Version != want {
				t.Errorf("%s, a document that ends inside a reference (%s): %+v, want D at %q", ext, document, deps, want)
			}
		}
	}
}

// Include is a list of items separated by semicolons (MSBuild's documented
// rule; not run): each is a package, without the white space round it. An
// Include that holds a property, item or metadata reference is left whole,
// as written, as it always was: it names no package a registry is asked
// for, and it is not split.
func TestADotNetIncludeNamesEachPackageOfItsList(t *testing.T) {
	inc := func(include string) string {
		return "<PackageReference Include=\"" + include + "\" Version=\"1.0\" />"
	}
	dotnetProjectCases(t, []dotnetProjectCase{
		{"two packages", inc("J;K"), []string{"J@1.0", "K@1.0"}},
		{"white space and an empty item", inc(" J ; K ;; "), []string{"J@1.0", "K@1.0"}},
		{"a list over several lines", inc("J;\n        K;\n        L"), []string{"J@1.0", "K@1.0", "L@1.0"}},
		{"one package with white space round it", inc(" J "), []string{"J@1.0"}},
		{"a package named twice", inc("J;J"), []string{"J@1.0", "J@1.0"}},
		{"nothing but separators", inc(" ; ; "), []string{}},
		{"an empty Include", inc(""), []string{}},
		{"a property", inc("$(Pkg)"), []string{"$(Pkg)@1.0"}},
		{"a package and a property", inc("J;$(Pkg)"), []string{"J;$(Pkg)@1.0"}},
		{"a semicolon inside an expression", inc("$(Pkg.Replace(';x;', '-'))"), []string{"$(Pkg.Replace(';x;', '-'))@1.0"}},
		{"an item list", inc("@(Other);J"), []string{"@(Other);J@1.0"}},
		{"metadata", inc("%(Other.Identity);J"), []string{"%(Other.Identity);J@1.0"}},
		// An Exclude takes items out of the list, and is not applied: the
		// Include of an element that writes one is left whole, as written.
		{"a list and an Exclude", `<PackageReference Include="J;K" Exclude="K" Version="1.0" />`, []string{"J;K@1.0"}},
		{"an Exclude written before the list", `<PackageReference Exclude="K" Include="J;K" Version="1.0" />`, []string{"J;K@1.0"}},
		{"a list and an empty Exclude", `<PackageReference Include="J;K" Exclude="" Version="1.0" />`, []string{"J;K@1.0"}},
		{"one package and an Exclude", `<PackageReference Include="J" Exclude="K" Version="1.0" />`, []string{"J@1.0"}},
		{"an empty Include and an Exclude", `<PackageReference Include="" Exclude="K" Version="1.0" />`, []string{}},
	})
	// A list left whole is no package name: the analysis gives it no row
	// and asks no registry for it.
	if pkgid.ValidName("nuget", "J;K") {
		t.Error("J;K is a valid NuGet name: a list left whole would be looked up as a package")
	}
	// A project file's path in a list is still a dependency no registry
	// holds, and the package beside it is a package.
	for _, ext := range dotnetProjectExtensionsRead {
		deps, _ := dotnetProjectReadDeps(t, ext, "<Project>"+inc(`..\Lib\Lib.csproj;Dapper`)+"</Project>")
		if len(deps) != 2 || deps[0].Name != `..\Lib\Lib.csproj` || !deps[0].NonRegistry || deps[1].Name != "Dapper" || deps[1].NonRegistry {
			t.Errorf("%s, a project path and a package in one Include: %+v", ext, deps)
		}
	}
}

// Only the <PackageReference> element is a reference, and only as XML
// writes an element. The reader of lines took any line that held the word
// and an Include: an item of another type whose name, value or condition
// held it was stored as a dependency.
func TestOnlyAPackageReferenceElementIsADotNetReference(t *testing.T) {
	dotnetProjectCases(t, []dotnetProjectCase{
		{"an item type of the project's own", `<AspireProjectOrPackageReference Include="Aspire.Hosting" />`, []string{}},
		{"a longer name that starts with it", `<PackageReferenceTrimmed Include="X" Version="1.0" />`, []string{}},
		{"a global reference", `<GlobalPackageReference Include="X" Version="1.0" />`, []string{}},
		{"a file whose name holds the word", `<None Include="UsesPackageReference_TemporaryKey.pfx" />`, []string{}},
		{"a condition that holds the word", `<Content Include="X.dll" Condition="'@(PackageReference)' != ''" />`, []string{}},
		{"a project reference", `<ProjectReference Include="..\Core\Core.csproj" />`, []string{}},
		{"the word with a prefix", `<m:PackageReference Include="X" Version="1.0" />`, []string{}},
		{"an end tag", `</PackageReference Include="X">`, []string{}},
		{"the element with nothing behind its name", `<PackageReference/><PackageReference></PackageReference>`, []string{}},
		// A ">" inside a quoted value is the value's.
		{"a bracket inside a double-quoted value",
			`<PackageReference Include="A" Condition="'$(V)' > '1'" Version="1.0" />`, []string{"A@1.0"}},
		{"a bracket inside a single-quoted value",
			`<PackageReference Include='A' Condition='"$(V)" > "1"' Version='1.0' />`, []string{"A@1.0"}},
		{"a quote of the other kind inside a value",
			`<PackageReference Include="A" Label="it's" Version='1.0' />`, []string{"A@1.0"}},
		// A reference in a value is its character.
		{"a reference in a value", `<PackageReference Include="A" Version="1&#46;0" Condition="'$(A)' == '1' &amp;&amp; '$(B)' == '2'" />`, []string{"A@1.0"}},
		// A tag XML does not read is no element.
		{"a bare ampersand in a value", `<PackageReference Include="A" Version="1.0" Condition="'$(A)' == '1' && '$(B)' == '2'" />`, []string{}},
		{"a value without quotes beside quoted ones", `<PackageReference Include="A" Version="1.0" Pack=true />`, []string{}},
		{"a tag that never ends", `<PackageReference Include="A" Version="1.0"`, []string{}},
		// Of an attribute written twice the first is read, as it was.
		{"an attribute written twice", `<PackageReference Include="A" Include="B" Version="1.0" Version="2.0" />`, []string{"A@1.0"}},
		{"an attribute with a prefix", `<PackageReference m:Include="A" Version="1.0" />`, []string{}},
		{"attributes in lower case", `<PackageReference include="A" version="1.0" />`, []string{}},
		{"a version in lower case", `<PackageReference Include="A" version="1.0" />`, []string{"A@"}},
		// An element that is not closed is read as far as it goes.
		{"a start tag with no end tag, then a reference",
			"<PackageReference Include=\"A\" Version=\"1.0\">\n<PackageReference Include=\"B\" Version=\"2.0\" />", []string{"A@1.0", "B@2.0"}},
	})
}

// What a row keeps of its element: the start tag as written (the line it
// always was for an element on one line) or, for a package of a list, its
// own item of the list; "nuget" for its manager; and "build" for a package
// marked PrivateAssets="all" in an attribute, "runtime" for every other.
// The child-element form of PrivateAssets is not read, as it never was.
func TestADotNetReferenceRowKeepsItsTagAndItsScope(t *testing.T) {
	const multi = "<PackageReference\n        Include=\"Analyzers\"\n        Version=\"1.1.118\"\n        PrivateAssets=\"All\" />"
	const open = `<PackageReference Include="Tool" Version="2.0">`
	const list = `<PackageReference Include="J; K" Version="1.0" PrivateAssets="all" />`
	document := "<Project>\n  <ItemGroup>\n" +
		"    <PackageReference Include=\"Dapper\" Version=\"2.1.28\" />\n" +
		"    " + multi + "\n" +
		"    " + open + "\n      <PrivateAssets>all</PrivateAssets>\n    </PackageReference>\n" +
		"    " + list + "\n" +
		"    <PackageReference Include=\"Some\" Version=\"3.0\" PrivateAssets=\"compile\" />\n" +
		"  </ItemGroup>\n</Project>\n"
	want := []model.LibyearDep{
		{Name: "Dapper", Version: "2.1.28", Requirement: `<PackageReference Include="Dapper" Version="2.1.28" />`, Type: "runtime", Manager: "nuget"},
		{Name: "Analyzers", Version: "1.1.118", Requirement: multi, Type: model.ScopeBuild, Manager: "nuget"},
		{Name: "Tool", Version: "2.0", Requirement: open, Type: "runtime", Manager: "nuget"},
		{Name: "J", Version: "1.0", Requirement: "J", Type: model.ScopeBuild, Manager: "nuget"},
		{Name: "K", Version: "1.0", Requirement: "K", Type: model.ScopeBuild, Manager: "nuget"},
		{Name: "Some", Version: "3.0", Requirement: `<PackageReference Include="Some" Version="3.0" PrivateAssets="compile" />`, Type: "runtime", Manager: "nuget"},
	}
	for _, ext := range dotnetProjectExtensionsRead {
		deps, _ := dotnetProjectReadDeps(t, ext, document)
		if !reflect.DeepEqual(deps, want) {
			t.Errorf("%s: rows\n%+v\nwant\n%+v", ext, deps, want)
		}
	}
}

// dotnetHostileShapes are documents written to make the reader of a project
// file work: of a size, with the number of rows each is read as. A project
// file is written by the owner of the repository it is read from.
func dotnetHostileShapes(size int) []struct {
	what, doc string
	rows      int
} {
	rep := func(unit string) string { return strings.Repeat(unit, size/len(unit)) }
	const item = `<PackageReference Include="Live" Version="1.0" />`
	longName := strings.Repeat("n", 250)
	unended := `<PackageReference Include="` + longName + `"><Version>1.0</Version>`
	notUTF8 := "<PackageReference Include=\"" + longName + "\" Label=\"\xe9\" />"
	return []struct {
		what, doc string
		rows      int
	}{
		{"one tag with a very long list of attributes",
			`<PackageReference Include="Live" Version="1.0"` + rep(` a="v"`) + ` />`, 1},
		{"one tag with a very long list of attributes, each with another name",
			`<PackageReference Include="Live" Version="1.0"` + func() string {
				var b strings.Builder
				for i := 0; b.Len() < size; i++ {
					b.WriteString(" a")
					b.WriteString(strconv.Itoa(i))
					b.WriteString(`="v"`)
				}
				return b.String()
			}() + ` />`, 1},
		{"start tags that never end, then a reference", rep(`<PackageReference Include="a" `) + "\n" + item, 1},
		{"start tags whose quote never closes, then a reference", rep(`<PackageReference Include="a `) + "\n" + item, 1},
		{"a long quoted value of closing brackets",
			`<PackageReference Include="Live" Version="1.0" Condition="` + rep(">") + `" />`, 1},
		{"a quoted value of closing brackets that never closes, then a reference",
			`<PackageReference Include="a" Condition="` + rep(">") + "\n" + item, 1},
		{"references that never end, each with a version child", rep(unended), size / len(unended)},
		{"one reference with elements open inside it to the end", `<PackageReference Include="Live">` + rep("<x>"), 1},
		{"one reference with a version child many times over",
			`<PackageReference Include="Live">` + rep("<Version>1.0</Version>") + `</PackageReference>`, 1},
		{"one reference with one version child that holds elements",
			`<PackageReference Include="Live"><Version>` + rep("<x/>") + `</Version></PackageReference>`, 1},
		{"one Include with a very long list",
			`<PackageReference Include="` + rep(longName+";") + `" Version="1.0" />`, size / (len(longName) + 1)},
		{"one Include with a very long list, and a version as long",
			`<PackageReference Include="` + strings.Repeat("a;", size/4) + `" Version="` + strings.Repeat("1", size/2) + `" />`, size / 4},
		{"lists whose rows share as much version as they may",
			rep(`<PackageReference Include="` + strings.Repeat("a;", 37) + `" Version="` + strings.Repeat("1", pkgid.MaxNameBytes/37) + `" />`),
			37 * (size / (len(`<PackageReference Include="" Version="" />`) + 2*37 + pkgid.MaxNameBytes/37))},
		{"one tag with a long value of bytes that are not UTF-8",
			`<PackageReference Include="Live" Version="1.0" Label="` + rep("\xe9") + `" />`, 1},
		{"tags that each hold a byte that is not UTF-8", rep(notUTF8), size / len(notUTF8)},
		{"end tags of the reference", rep(`</PackageReference>`) + item, 1},
		{"quotes of both kinds, one by one", rep(`<PackageReference Include='a" `) + "\n" + item, 1},
	}
}

// The reader of a project file reads a document once, inside the deadline,
// whatever it holds. A megabyte and a half is read in milliseconds by a
// reader that is linear; one whose time grows with the square of the length
// takes minutes for the shapes with the smallest units.
//
// And what it reads a document into is no square of it either: the names,
// versions and requirements of the rows together are a small multiple of
// the document. The most is a list that shares as much version text as it
// may (dotnetVersion.text): 37 one-letter packages at a version of 73
// bytes are about fifteen times their element.
func TestTheDotNetProjectReaderReadsAHostileDocumentOnce(t *testing.T) {
	const size = 3 << 19
	const mostText = 16
	for _, c := range dotnetHostileShapes(size) {
		start := time.Now()
		deps := dotnetProjectVersions(c.doc)
		// The time is judged only without the race detector
		// (pomHostileDeadline says why and where).
		if took := time.Since(start); !raceEnabled && took > pomHostileDeadline {
			t.Errorf("%s: %v for %d bytes, more than %v", c.what, took, len(c.doc), pomHostileDeadline)
		}
		if len(deps) != c.rows {
			t.Errorf("%s: %d rows, want %d", c.what, len(deps), c.rows)
		}
		text := 0
		for _, d := range deps {
			text += len(d.Name) + len(d.Version) + len(d.Requirement)
		}
		if text > mostText*len(c.doc) {
			t.Errorf("%s: the rows hold %d bytes of text for a document of %d, more than %d times", c.what, text, len(c.doc), mostText)
		}
	}
}

// The packages of one list share one value's worth of version text
// (pkgid.MaxNameBytes): inside it each has the element's version, past it
// each is a row without one. One package keeps its version whatever its
// length, as it always did.
func TestTheDotNetPackagesOfAListShareOneValueOfVersionText(t *testing.T) {
	half := strings.Repeat("1", pkgid.MaxNameBytes/2)
	long := strings.Repeat("1", pkgid.MaxNameBytes+1)
	twenty := strings.TrimSuffix(strings.Repeat("P;", 20), ";")
	for _, c := range []struct {
		what, items  string
		rows         int
		wantVersions string
	}{
		{"twenty packages at an ordinary version", `<PackageReference Include="` + twenty + `" Version="1.0.0" />`, 20, "1.0.0"},
		{"two packages at half the bound each", `<PackageReference Include="J;K" Version="` + half + `" />`, 2, half},
		{"two packages at a byte more", `<PackageReference Include="J;K" Version="` + half + `1" />`, 2, ""},
		{"two packages at a byte more, in a child", `<PackageReference Include="J;K"><Version>` + half + `1</Version></PackageReference>`, 2, ""},
		{"two packages at half the bound each, in a child", `<PackageReference Include="J;K"><Version>` + half + `</Version></PackageReference>`, 2, half},
		{"one package at more than the bound", `<PackageReference Include="J" Version="` + long + `" />`, 1, long},
		{"one package at more than the bound, in a child", `<PackageReference Include="J"><Version>` + long + `</Version></PackageReference>`, 1, long},
	} {
		for _, ext := range dotnetProjectExtensionsRead {
			deps, _ := dotnetProjectReadDeps(t, ext, "<Project>"+c.items+"</Project>")
			if len(deps) != c.rows {
				t.Errorf("%s, %s: %d rows, want %d", ext, c.what, len(deps), c.rows)
			}
			for _, d := range deps {
				if d.Version != c.wantVersions {
					t.Errorf("%s, %s: %s has a version of %d bytes, want %d", ext, c.what, d.Name, len(d.Version), len(c.wantVersions))
				}
			}
		}
	}
}

// A project file in an 8-bit encoding (it declares iso-8859-1 or
// windows-1252; only UTF-16 is decoded when a manifest is read) holds bytes
// that are not UTF-8 wherever it writes a letter outside ASCII. A reference
// whose start tag holds one is still a reference: its Include and its
// Version are read as they always were.
func TestADotNetTagWithBytesThatAreNotUTF8IsStillRead(t *testing.T) {
	for _, c := range []struct {
		what, document string
		want           []string
	}{
		{"a label in iso-8859-1",
			"<?xml version=\"1.0\" encoding=\"iso-8859-1\"?>\n<Project Sdk=\"Microsoft.NET.Sdk\">\n<ItemGroup>\n<!-- d\xe9j\xe0 -->\n" +
				"<PackageReference Include=\"Y1\" Version=\"1.0\" Label=\"d\xe9j\xe0\" />\n" +
				"<PackageReference Include=\"Y2\" Version=\"2.0\" />\n" +
				"<PackageReference Include=\"Y3\"><Version>3.0</Version><Note>\xe9</Note></PackageReference>\n</ItemGroup>\n</Project>\n",
			[]string{"Y1@1.0", "Y2@2.0", "Y3@3.0"}},
		{"a condition in windows-1252",
			"<?xml version=\"1.0\" encoding=\"windows-1252\"?>\n<Project Sdk=\"Microsoft.NET.Sdk\">\n<ItemGroup>\n" +
				"<PackageReference Include=\"Z1\" Version=\"1.0\" Condition=\"'$(Configuration)'=='D\xe9bug'\" />\n" +
				"<PackageReference Include=\"Z2\" Version=\"2.0\" />\n</ItemGroup>\n</Project>\n",
			[]string{"Z1@1.0", "Z2@2.0"}},
	} {
		for _, ext := range dotnetProjectExtensionsRead {
			deps, names := dotnetProjectReadDeps(t, ext, c.document)
			rows := []string{}
			for _, d := range deps {
				rows = append(rows, d.Name+"@"+d.Version)
			}
			if !reflect.DeepEqual(rows, c.want) {
				t.Errorf("%s, %s: rows %q, want %q", ext, c.what, rows, c.want)
			}
			if want := dotnetNamesOf(c.want); !reflect.DeepEqual(names, want) {
				t.Errorf("%s, %s: names %q, want %q", ext, c.what, names, want)
			}
		}
	}
}

// A name or a version that itself holds bytes that are not UTF-8 is handed
// on as the file wrote it, bytes and all, as the reader of lines handed it
// on: never a repaired text nobody wrote. A name with such a byte is one
// the text cleaning would change, so the collector leaves it out of the
// name inventory and counts it; it is no NuGet package name, so it gets no
// row in the version inventory and no registry is asked. A version with
// one is no version. The requirement is the tag as written, byte for byte.
func TestADotNetNameOrVersionThatIsNotUTF8IsNoPackageAndNoVersion(t *testing.T) {
	const tag = "<PackageReference Include=\"D\xe9\xe8j\xe0\" Version=\"1.0\xe9\" />"
	for _, ext := range dotnetProjectExtensionsRead {
		deps, names := dotnetProjectReadDeps(t, ext, "<Project>\n"+tag+"\n"+
			"<PackageReference Include=\"Plain\"><Version>2.0\xe9</Version></PackageReference>\n</Project>\n")
		want := []model.LibyearDep{
			// The bytes of the file, not a replacement for them.
			{Name: "D\xe9\xe8j\xe0", Version: "1.0\xe9", Requirement: tag, Type: "runtime", Manager: "nuget"},
			// A child's text is the document's own bytes.
			{Name: "Plain", Version: "2.0\xe9", Requirement: `<PackageReference Include="Plain">`, Type: "runtime", Manager: "nuget"},
		}
		if !reflect.DeepEqual(deps, want) {
			t.Errorf("%s: rows\n%+v\nwant\n%+v", ext, deps, want)
		}
		if wantNames := []string{"D\xe9\xe8j\xe0", "Plain"}; !reflect.DeepEqual(names, wantNames) {
			t.Errorf("%s: names %q, want %q", ext, names, wantNames)
		}
		// An attribute whose NAME holds such a byte is no attribute XML's
		// reader takes a name for, and its tag is no element. (MSBuild's
		// documentation gives item metadata names ASCII letters, digits,
		// "_" and "-" alone; not run.)
		if deps, names := dotnetProjectReadDeps(t, ext, "<Project><PackageReference Include=\"A\" Version=\"1.0\" Gr\xf6\xdfe=\"1\" /></Project>"); len(deps) != 0 || len(names) != 0 {
			t.Errorf("%s: a tag with an attribute name that is not UTF-8 is read as %+v, names %q; want no row", ext, deps, names)
		}
		for _, d := range deps {
			if d.Name != "Plain" && pkgid.ValidName("nuget", d.Name) {
				t.Errorf("%s: %q is a valid NuGet name", ext, d.Name)
			}
			if v := NormalizeParsedVersion("nuget", d.Version); v != "" {
				t.Errorf("%s: the version %q of %s is stored as %q, want no version", ext, d.Version, d.Name, v)
			}
		}
	}
}

// An `Exclude` keeps the `Include` of its element WHOLE, exactly as written:
// it is not split, and it is not trimmed. So one package whose `Include` is
// padded, ends in a semicolon or stands on a line of its own is, with an
// `Exclude`, a value that is no package name, and has no row in the version
// inventory, as in 0.30.3 (whose reader of lines never split or trimmed).
// The attribute is matched as written, like every other: `exclude` in
// another case is another attribute, and the list beside it is split.
func TestADotNetExcludeKeepsItsIncludeAsWritten(t *testing.T) {
	for _, c := range []struct {
		what, element string
		wantNames     []string
	}{
		{"one padded name", `<PackageReference Include=" U15 " Exclude="U14" Version="6.0" />`, []string{" U15 "}},
		{"one name and a semicolon", `<PackageReference Include="U15;" Exclude="U14" Version="6.0" />`, []string{"U15;"}},
		{"one plain name", `<PackageReference Include="U15" Exclude="U14" Version="6.0" />`, []string{"U15"}},
		{"a list, Exclude in lower case", `<PackageReference Include="U13;U14" exclude="U14" Version="6.0" />`, []string{"U13", "U14"}},
		{"a list, Exclude in upper case", `<PackageReference Include="U13;U14" EXCLUDE="U14" Version="6.0" />`, []string{"U13", "U14"}},
	} {
		for _, ext := range dotnetProjectExtensionsRead {
			deps, names := dotnetProjectReadDeps(t, ext, "<Project><ItemGroup>"+c.element+"</ItemGroup></Project>")
			if !reflect.DeepEqual(names, c.wantNames) {
				t.Errorf("%s, %s: names %q, want %q", ext, c.what, names, c.wantNames)
			}
			got := []string{}
			for _, d := range deps {
				got = append(got, d.Name)
			}
			if !reflect.DeepEqual(got, c.wantNames) {
				t.Errorf("%s, %s: rows named %q, want %q", ext, c.what, got, c.wantNames)
			}
		}
	}
	// What is kept whole and is no package name gets no stored row: the
	// grammar of a NuGet name refuses it.
	for _, name := range []string{" U15 ", "U15;"} {
		if pkgid.ValidName("nuget", name) {
			t.Errorf("%q is a valid NuGet name; a padded or semicolon-ended Include kept whole must not be one", name)
		}
	}
}

// The stand-in characters that carry a tag's bytes through the XML decoder
// are characters a file can write too (U+F700 to U+F7FF). Two things must
// hold of a tag that has bytes that are not UTF-8 and such a character.
//
// The character the file wrote is never read as a byte nobody wrote: "Evil"
// and U+F741 is not the package "EvilA", and a lone byte 0xC3 beside U+F7A9
// is not a valid letter. It is handed on as the three bytes the file wrote,
// so the tag reads as the same tag does without its other byte.
//
// And the tag is still read. The three bytes of such a character are
// ordinary text in an 8-bit or double-byte encoding (0xEF, then 0x9C to
// 0x9F, then 0x80 to 0xBF: in GBK and Shift-JIS the end of one character
// and the start of the next), and a reference with such a label was a row
// before this reader and must stay one.
//
// Only a character REFERENCE to the range in such a tag cannot be told from
// the stand-ins the repair wrote, so that tag is not read: no row, no name.
func TestADotNetTagWithBytesThatAreNotUTF8KeepsACharacterOfTheStandInRangeAsWritten(t *testing.T) {
	const tail = "\n<PackageReference Include=\"Tail\" Version=\"2.0\" />\n</Project>\n"
	type row struct{ name, version, kind string }
	read := func(ext, tag string) (rows []row, names []string) {
		deps, names := dotnetProjectReadDeps(t, ext, "<Project>\n"+tag+tail)
		for _, d := range deps {
			rows = append(rows, row{d.Name, d.Version, d.Type})
		}
		return rows, names
	}
	for _, ext := range dotnetProjectExtensionsRead {
		// Every one of the 256 three-byte sequences, between two other
		// bytes of a legacy encoding, in a label.
		for b2 := 0x9C; b2 <= 0x9F; b2++ {
			for b3 := 0x80; b3 <= 0xBF; b3++ {
				label := string([]byte{0xB0, 0xEF, byte(b2), byte(b3), 0xB3})
				rows, names := read(ext, "<PackageReference Include=\"Newtonsoft.Json\" Version=\"13.0.1\" Label=\""+label+"\" />")
				want := []row{{"Newtonsoft.Json", "13.0.1", "runtime"}, {"Tail", "2.0", "runtime"}}
				if !reflect.DeepEqual(rows, want) || !reflect.DeepEqual(names, []string{"Newtonsoft.Json", "Tail"}) {
					t.Fatalf("%s, a label with the bytes EF %X %X: rows %+v, names %q; want the reference read", ext, b2, b3, rows, names)
				}
			}
		}
		// A character of the range in a value reads as it does in the same
		// tag without the other byte (a tag that is valid UTF-8, which is
		// never repaired).
		for _, c := range []struct{ what, tag string }{
			{"in the name", "<PackageReference Include=\"Evil\uF741\" Version=\"1.0\" Label=\"caf%s\" />"},
			{"in the version", "<PackageReference Include=\"Evil\" Version=\"1.\uF730\" Label=\"caf%s\" />"},
			{"as the whole name", "<PackageReference Include=\"\uF741\uF742\" Version=\"1.0\" Label=\"caf%s\" />"},
			{"in a label only", "<PackageReference Include=\"Evil\" Version=\"1.0\" Label=\"\uF741 caf%s\" />"},
			{"spelling PrivateAssets", "<PackageReference Include=\"Evil\" Version=\"1.0\" PrivateAssets=\"\uF761ll\" Label=\"caf%s\" />"},
		} {
			rows, names := read(ext, fmt.Sprintf(c.tag, "\xe9"))
			wantRows, wantNames := read(ext, fmt.Sprintf(c.tag, "e"))
			if len(wantRows) != 2 {
				t.Fatalf("%s, %s: the tag without the byte reads as %+v, want two rows", ext, c.what, wantRows)
			}
			if !reflect.DeepEqual(rows, wantRows) || !reflect.DeepEqual(names, wantNames) {
				t.Errorf("%s, a character of the range %s: rows %+v, names %q; without the other byte: rows %+v, names %q", ext, c.what, rows, names, wantRows, wantNames)
			}
		}
		// A lone byte beside such a character stays a lone byte: the name
		// is handed on with the bytes the file wrote.
		if _, names := read(ext, "<PackageReference Include=\"Caf\xc3\uF7A9\" Version=\"1.0\" />"); !reflect.DeepEqual(names, []string{"Caf\xc3\xef\x9e\xa9", "Tail"}) {
			t.Errorf("%s: a lone byte beside a character of the range is handed on as %+q, want the bytes as written", ext, names)
		}
		// A character reference to the range, in a tag with such a byte:
		// the tag is not read.
		for _, tag := range []string{
			"<PackageReference Include=\"Evil&#xF741;\" Version=\"1.0\" Label=\"caf\xe9\" />",
			"<PackageReference Include=\"Evil\" Version=\"1.&#63280;\" Label=\"caf\xe9\" />",
			"<PackageReference Include=\"Evil\uF741\" Version=\"1.0\" Label=\"&#xF741;caf\xe9\" />",
		} {
			rows, names := read(ext, tag)
			if !reflect.DeepEqual(rows, []row{{"Tail", "2.0", "runtime"}}) || !reflect.DeepEqual(names, []string{"Tail"}) {
				t.Errorf("%s, %+q: rows %+v, names %q; want only Tail: the tag is not read", ext, tag, rows, names)
			}
		}
		// The whole range of bytes is carried: 0xFF, the last, comes back
		// as the byte, never as its stand-in.
		if _, names := read(ext, "<PackageReference Include=\"N\xffme\" Version=\"1.0\" />"); !reflect.DeepEqual(names, []string{"N\xffme", "Tail"}) {
			t.Errorf("%s: a name with the byte 0xFF is handed on as %+q, want the bytes as written", ext, names)
		}
		// A character U+FFFD that the file writes in such a tag is three
		// valid bytes, not a byte that is not UTF-8: it stays whole.
		if _, names := read(ext, "<PackageReference Include=\"N\xef\xbf\xbd\xffme\" Version=\"1.0\" />"); !reflect.DeepEqual(names, []string{"N\xef\xbf\xbd\xffme", "Tail"}) {
			t.Errorf("%s: a name with U+FFFD and the byte 0xFF is handed on as %+q, want the bytes as written", ext, names)
		}
		// A tag that is valid UTF-8 is never repaired, so a character
		// reference to the range in it is read as the character, in a
		// label and in the name.
		rows, names := read(ext, "<PackageReference Include=\"Good\" Version=\"1.0\" Label=\"&#xF741;\" />")
		if !reflect.DeepEqual(rows, []row{{"Good", "1.0", "runtime"}, {"Tail", "2.0", "runtime"}}) || !reflect.DeepEqual(names, []string{"Good", "Tail"}) {
			t.Errorf("%s: a valid tag with a reference to the range in a label: rows %+v, names %q; want it read", ext, rows, names)
		}
		if _, names := read(ext, "<PackageReference Include=\"Evil&#xF741;\" Version=\"1.0\" />"); !reflect.DeepEqual(names, []string{"Evil\uF741", "Tail"}) {
			t.Errorf("%s: a valid tag's name with a reference to the range is handed on as %+q, want the character", ext, names)
		}
		// A tag that is valid UTF-8 is read as written: a character of
		// the range in it is a character of the file, and stays one.
		if _, names := read(ext, "<PackageReference Include=\"Evil\uF741\" Version=\"1.0\" />"); !reflect.DeepEqual(names, []string{"Evil\uF741", "Tail"}) {
			t.Errorf("%s: a valid tag's name is handed on as %+q, want it as written", ext, names)
		}
	}
}
