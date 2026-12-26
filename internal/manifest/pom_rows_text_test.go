// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// Which <dependency> elements of a pom's text are rows (pomScanRows, by the
// walk of pomDependencies), what each row's values are, and the names the
// dependency-name inventory takes from the same walk (parsePomXML).
//
// Each pom Maven was asked about is a module beside org.example.f8:parent:1.0,
// given to Maven 3.10.3 offline with "mvn -o -B validate". A dependency that
// writes no version is how Maven is made to say what it read: it names such
// a dependency, and the place it stands in, in the error
// "'dependencies.dependency.version' for org.dep:dep-art:jar is missing".
// A pom Maven builds without that error holds no dependency Maven read.

const (
	pomRowsOwn = `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version>`
	// pomRowsReal is a dependency of the pom; pomRowsFake is text that looks
	// like one and stands where no element is read.
	pomRowsReal   = `<dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency>`
	pomRowsFake   = `<dependency><groupId>org.cdata</groupId><artifactId>in-cdata</artifactId></dependency>`
	pomRowsPlugin = `<build><plugins><plugin><groupId>org.apache.maven.plugins</groupId><artifactId>maven-jar-plugin</artifactId><version>3.4.2</version></plugin></plugins></build>`
)

// pomRowsNoTagSpace writes the tags the row scan reads without the white
// space behind their names.
var pomRowsNoTagSpace = strings.NewReplacer("</dependency >", "</dependency>", "<plugin >", "<plugin>", "</plugin >", "</plugin>",
	"<dependencyManagement >", "<dependencyManagement>", "</dependencyManagement >", "</dependencyManagement>")

// pomRowsOf are the dependencies the readers of a pom's rows give for one
// pom, read in a tree and read alone, each as "name=version scope", with
// " managed" for an entry of dependencyManagement and the reason a version
// is withheld for.
func pomRowsOf(t *testing.T, pom string) (tree, alone []string) {
	t.Helper()
	rows := func(deps []model.LibyearDep) []string {
		out := []string{}
		for _, d := range deps {
			row := d.Name + "=" + d.Version + " " + d.Type
			if d.ManagedEntry {
				row += " managed"
			}
			if d.VersionReason != "" {
				row += " (" + d.VersionReason + ")"
			}
			out = append(out, row)
		}
		sort.Strings(out)
		return out
	}
	root := writeTree(t, map[string]string{"pom.xml": pom})
	return rows(NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps), rows(ParsePomXMLVersions(pom))
}

// pomRowsByText are the dependencies the reader of a text that is no pom
// the tree can decode gives (parsePomVersions), asked directly.
func pomRowsByText(pom string) []model.LibyearDep {
	deps, _ := parsePomVersions(pom, pomProfileEnv{})
	return deps
}

// pomRowScopes are the same dependencies as "name scope" alone, with
// " managed" for an entry: for the rows whose place in the document is the
// question, whatever the stages make of their versions.
func pomRowScopes(t *testing.T, pom string) (tree, alone []string) {
	t.Helper()
	scopes := func(deps []model.LibyearDep) []string {
		out := []string{}
		for _, d := range deps {
			row := d.Name + " " + d.Type
			if d.ManagedEntry {
				row += " managed"
			}
			out = append(out, row)
		}
		sort.Strings(out)
		return out
	}
	root := writeTree(t, map[string]string{"pom.xml": pom})
	return scopes(NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps), scopes(ParsePomXMLVersions(pom))
}

// A CDATA section is text. A <dependency> written inside one is no
// dependency, a <plugin> or a <dependencyManagement> written inside one
// opens nothing, and a real dependency behind one is read as it stands.
// Looked for by their text alone, the first was a row for a package the pom
// does not depend on, and the others gave the dependency behind them a
// plugin's scope or made an entry of it.
func TestTheRowScanReadsNoElementOutOfACDATASection(t *testing.T) {
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"a dependency in a section in the description",
			"builds the pom; names no dependency",
			pomRowsOwn + `<description><![CDATA[ <dependencies>` + pomRowsFake + `</dependencies> ]]></description></project>` + "\n",
			[]string{}},
		{"a dependency in a section in a plugin's configuration",
			"builds the pom; names no dependency",
			pomRowsOwn + `<build><plugins><plugin><groupId>org.apache.maven.plugins</groupId><artifactId>maven-jar-plugin</artifactId><version>3.4.2</version><configuration><note><![CDATA[ ` + pomRowsFake + ` ]]></note></configuration></plugin></plugins></build></project>` + "\n",
			[]string{}},
		{"a dependencies block in a section in a property",
			"builds the pom; names no dependency",
			pomRowsOwn + `<properties><snippet><![CDATA[<dependencies>` + pomRowsFake + `</dependencies>]]></snippet></properties></project>` + "\n",
			[]string{}},
		{"a dependency in a section, and a real one behind it",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing; org.cdata is not named",
			pomRowsOwn + `<description><![CDATA[ ` + pomRowsFake + ` ]]></description><dependencies>` + pomRowsReal + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"the opening tag alone in a section, and a real dependency behind it",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomRowsOwn + `<description><![CDATA[<dependency>]]></description><dependencies>` + pomRowsReal + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"<plugin> in a section, a real dependency, then a real plugin",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: the pom's own dependency, not a plugin's",
			pomRowsOwn + `<description><![CDATA[<plugin>]]></description><dependencies>` + pomRowsReal + `</dependencies>` + pomRowsPlugin + `</project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"<dependencyManagement> in a section, a real dependency, then real entries",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: a dependency, not an entry",
			pomRowsOwn + `<description><![CDATA[<dependencyManagement>]]></description><dependencies>` + pomRowsReal + `</dependencies><dependencyManagement><dependencies><dependency><groupId>org.other</groupId><artifactId>other</artifactId><version>2.0</version></dependency></dependencies></dependencyManagement></project>` + "\n",
			[]string{"org.dep:dep-art= runtime", "org.other:other=2.0 runtime managed"}},
		{"a dependency whose group and artifact are written as sections",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: the sections are the values' text",
			pomRowsOwn + `<dependencies><dependency><groupId><![CDATA[org.dep]]></groupId><artifactId><![CDATA[dep]]>-<![CDATA[art]]></artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
	} {
		tree, alone := pomRowsOf(t, c.pom)
		if !reflect.DeepEqual(tree, c.want) || !reflect.DeepEqual(alone, c.want) {
			t.Errorf("%s: in a tree %q, alone %q; want %q. Maven: %s", c.what, tree, alone, c.want, c.maven)
		}
	}
}

// The same at the scan itself, for what the rows above do not show: the
// type a section gives, and the places where Maven refuses the pom and the
// scan still reads no element out of a section.
func TestTheRowScanOfSectionsInsideAndAroundADependency(t *testing.T) {
	type row struct {
		name, typ         string
		inPlugin, managed bool
	}
	for _, c := range []struct {
		what, maven, text string
		want              []row
	}{
		// Maven reads this dependency with the type "</dependency>":
		// 'dependencies.dependency.version' for org.dep:dep-art:</dependency> is missing.
		{"an end tag of the dependency written in a section of its type",
			"reads org.dep:dep-art with the type </dependency>",
			`<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><type><![CDATA[</dependency>]]></type></dependency></dependencies>`,
			[]row{{name: "org.dep:dep-art", typ: "</dependency>"}}},
		{"a section inside <dependencies>, before a real dependency",
			"refuses the pom: expected START_TAG or END_TAG not TEXT",
			`<dependencies><![CDATA[` + pomRowsFake + `]]>` + pomRowsReal + `</dependencies>`,
			[]row{{name: "org.dep:dep-art"}}},
		{"a section around a whole dependencies block",
			"refuses the pom: expected START_TAG or END_TAG not TEXT",
			`<![CDATA[<dependencies>` + pomRowsFake + `</dependencies>]]>`,
			nil},
		{"a section that does not end",
			"refuses the pom: CDATA section started on line 1 and column 149 was not closed",
			`<description><![CDATA[ ` + pomRowsFake + ` </description>`,
			nil},
		{"a section that does not end, behind a real dependency",
			"refuses the pom, as above",
			`<dependencies>` + pomRowsReal + `</dependencies><description><![CDATA[ ` + pomRowsFake,
			[]row{{name: "org.dep:dep-art"}}},
		{"a plugin's dependency, and a section that holds </plugin> in the plugin",
			"not asked: the section is text, and the dependency is the plugin's",
			`<plugin><note><![CDATA[</plugin>]]></note><dependencies>` + pomRowsReal + `</dependencies></plugin>`,
			[]row{{name: "org.dep:dep-art", inPlugin: true}}},
		{"an entry, and a section that holds </dependencyManagement> before it",
			"not asked: the section is text, and the dependency is an entry",
			`<dependencyManagement><note><![CDATA[</dependencyManagement>]]></note><dependencies>` + pomRowsReal + `</dependencies></dependencyManagement>`,
			[]row{{name: "org.dep:dep-art", managed: true}}},
	} {
		var got []row
		for _, r := range pomScanRows(stripXMLComments(pomRowsOwn + c.text + "</project>\n")) {
			got = append(got, row{r.group + ":" + r.artifact, r.typ, r.inPlugin, r.managed})
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: rows %+v, want %+v. Maven: %s", c.what, got, c.want, c.maven)
		}
	}
}

// An instruction and a quoted value are text too: Maven builds each of
// these poms and names no dependency. A document type's entity is not read
// either.
func TestTheRowScanReadsNoElementOutOfAnInstructionOrAQuotedValue(t *testing.T) {
	for what, text := range map[string]string{
		"an instruction that holds a dependency":        pomRowsOwn + `<?note ` + pomRowsFake + ` ?></project>`,
		"an entity of the document type that holds one": `<!DOCTYPE project [ <!ENTITY d "` + pomRowsFake + `"> ]>` + "\n" + pomRowsOwn + `</project>`,
		"an attribute value that holds one":             pomRowsOwn + `<name note='` + pomRowsFake + `'>n</name></project>`,
	} {
		if rows := pomScanRows(stripXMLComments(text)); len(rows) != 0 {
			t.Errorf("%s: rows %+v, want none", what, rows)
		}
	}
}

// A tag is read with white space behind its name, an end tag too, as Maven
// reads them. Looked for by their exact text, "</dependency >" did not end
// a dependency (the next one was lost inside it), and "<plugin >" and
// "<dependencyManagement >" opened nothing.
func TestTheRowScanReadsATagWithWhiteSpaceBehindItsName(t *testing.T) {
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"an end tag </dependency > between two dependencies",
			"'dependencies.dependency.version' is missing for org.dep:dep-art:jar and for org.dep:second:jar",
			pomRowsOwn + `<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency ><dependency><groupId>org.dep</groupId><artifactId>second</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art runtime", "org.dep:second runtime"}},
		{"a plugin written <plugin > with a dependency of its own",
			"'build.plugins.plugin[org.apache.maven.plugins:maven-jar-plugin].dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomRowsOwn + `<build><plugins><plugin ><groupId>org.apache.maven.plugins</groupId><artifactId>maven-jar-plugin</artifactId><version>3.4.2</version><dependencies>` + pomRowsReal + `</dependencies></plugin ></plugins></build></project>` + "\n",
			[]string{"org.dep:dep-art build"}},
		{"entries written under <dependencyManagement >",
			"builds the pom: an entry may write no version, a dependency may not",
			pomRowsOwn + `<dependencyManagement ><dependencies>` + pomRowsReal + `</dependencies></dependencyManagement ></project>` + "\n",
			[]string{"org.dep:dep-art runtime managed"}},
	} {
		tree, alone := pomRowScopes(t, c.pom)
		if !reflect.DeepEqual(tree, c.want) || !reflect.DeepEqual(alone, c.want) {
			t.Errorf("%s: in a tree %q, alone %q; want %q. Maven: %s", c.what, tree, alone, c.want, c.maven)
		}
		// The white space changes nothing: both readers give, versions and
		// reasons too, what they give for the same pom with its tags
		// written without it.
		spacedTree, spacedAlone := pomRowsOf(t, c.pom)
		plainTree, plainAlone := pomRowsOf(t, pomRowsNoTagSpace.Replace(c.pom))
		if !reflect.DeepEqual(spacedTree, plainTree) || !reflect.DeepEqual(spacedAlone, plainAlone) {
			t.Errorf("%s: in a tree %q, alone %q; without the white space %q and %q", c.what, spacedTree, spacedAlone, plainTree, plainAlone)
		}
	}
	// What is not changed. A <dependency> tag with an attribute is no row
	// (Maven refuses the pom: "Unknown attribute 'note' for tag
	// 'dependency'"), and neither is an empty element.
	for _, text := range []string{
		`<dependencies><dependency note="x"><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency></dependencies>`,
		`<dependencies><dependency/></dependencies>`,
	} {
		if rows := pomScanRows(pomRowsOwn + text + "</project>"); len(rows) != 0 {
			t.Errorf("%s: rows %+v, want none", text, rows)
		}
	}
	// A <plugin> or a <dependencyManagement> tag with an attribute opens
	// nothing, and a <dependency> inside a dependency starts no second one:
	// the row is the outer element's, to the first end tag.
	for text, want := range map[string]string{
		`<plugin note="x"><dependencies>` + pomRowsReal + `</dependencies></plugin>`:                                                                              "org.dep:dep-art false false",
		`<dependencyManagement note="x"><dependencies>` + pomRowsReal + `</dependencies></dependencyManagement>`:                                                  "org.dep:dep-art false false",
		`<dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><extra><dependency><groupId>org.inner</groupId></dependency></extra></dependency>`: "org.dep:dep-art false false",
	} {
		rows := pomScanRows(pomRowsOwn + text + "</project>")
		if len(rows) != 1 || fmt.Sprintf("%s:%s %v %v", rows[0].group, rows[0].artifact, rows[0].inPlugin, rows[0].managed) != want {
			t.Errorf("%s: rows %+v, want one: %s", text, rows, want)
		}
	}
}

// A comment written inside a CDATA section is the section's text, and a
// value written as such a section is read with it, as Maven reads it. (It
// was taken out before the rows were read, so the group below was org.dep
// and the version 1.0: values the pom does not write.) Maven, for the
// group: "'dependencies.dependency.groupId' for org.dep<!-- c -->:dep-art:jar
// with value 'org.dep<!-- c -->' does not match a valid id pattern"; for
// the version: "'dependencies.dependency.version' for org.dep:dep-art:jar
// must not contain any of these characters \/:"<>|?* but found >".
//
// The group is no part of a package name, and the name is refused where
// every name is checked (pkgid.ValidName): the dependency gets no row. The
// version is withheld (TestAVersionThatHoldsAnElementIsWithheld).
func TestACommentInASectionOfAValueIsTheValuesText(t *testing.T) {
	group := pomRowsOwn + `<dependencies><dependency><groupId><![CDATA[org.dep<!-- c -->]]></groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n"
	version := pomRowsOwn + `<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version><![CDATA[1.0<!-- c -->]]></version></dependency></dependencies></project>` + "\n"
	for _, c := range []struct {
		what, pom string
		want      []string
	}{
		{"a group", group, []string{"org.dep<!-- c -->:dep-art= runtime"}},
		{"a version", version, []string{"org.dep:dep-art= runtime (value_not_read)"}},
	} {
		tree, alone := pomRowsOf(t, c.pom)
		if !reflect.DeepEqual(tree, c.want) || !reflect.DeepEqual(alone, c.want) {
			t.Errorf("%s: in a tree %q, alone %q; want %q", c.what, tree, alone, c.want)
		}
		// The same pom read by its text.
		rows := pomRowsByText(c.pom)
		if len(rows) != 1 || rows[0].Name+"="+rows[0].Version+" "+rows[0].Type != strings.TrimSuffix(c.want[0], " (value_not_read)") {
			t.Errorf("%s, read by its text: %+v, want one row: %s", c.what, rows, c.want[0])
		}
	}
	if pkgid.ValidName("maven", "org.dep<!-- c -->:dep-art") {
		t.Error("the name with the comment's text in its group is taken for a package name")
	}
}

// A plugin ends at its own end tag. Its configuration may hold an element
// named plugin too (the findbugs plugin's list of detectors is written so),
// and the plugin's own dependencies stand behind it. Ended at the first
// </plugin>, the plugin had ended at the inner one, and its dependency was
// read as the pom's own, at the scope of a dependency of the project.
func TestTheRowScanFilesADependencyUnderThePluginThatHoldsIt(t *testing.T) {
	const inner = `<configuration><plugins><plugin><groupId>org.inner</groupId><artifactId>inner</artifactId></plugin></plugins></configuration>`
	const plugin = `<groupId>org.apache.maven.plugins</groupId><artifactId>maven-jar-plugin</artifactId><version>3.4.2</version>`
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"a plugin's dependency behind a configuration that holds a plugin element",
			"'build.plugins.plugin[org.apache.maven.plugins:maven-jar-plugin].dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomRowsOwn + `<build><plugins><plugin>` + plugin + inner + `<dependencies>` + pomRowsReal + `</dependencies></plugin></plugins></build></project>` + "\n",
			[]string{"org.dep:dep-art build"}},
		{"the pom's own dependency behind such a plugin",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomRowsOwn + `<build><plugins><plugin>` + plugin + inner + `</plugin></plugins></build><dependencies>` + pomRowsReal + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art runtime"}},
	} {
		tree, alone := pomRowScopes(t, c.pom)
		if !reflect.DeepEqual(tree, c.want) || !reflect.DeepEqual(alone, c.want) {
			t.Errorf("%s: in a tree %q, alone %q; want %q. Maven: %s", c.what, tree, alone, c.want, c.maven)
		}
	}
	// A plugin that never ends spans nothing, as before: the dependencies
	// behind its opening tag are not filed under it.
	for _, text := range []string{
		`<plugin><dependencies>` + pomRowsReal + `</dependencies>`,
		`<plugin><plugin></plugin><dependencies>` + pomRowsReal + `</dependencies>`,
	} {
		rows := pomScanRows(pomRowsOwn + text + "</project>")
		if len(rows) != 1 || rows[0].inPlugin {
			t.Errorf("%s: rows %+v, want one that is no plugin's", text, rows)
		}
	}
}

// A version that holds an element is not a version, whatever the element is
// named. Maven refuses each of these poms ("parser must be on START_TAG or
// TEXT to read text"), so no version of the row is Maven's. Nor is a
// version whose text holds a "<" or a ">", which a CDATA section or a
// reference can write: Maven refuses it too ("'dependencies.dependency.
// version' for org.dep:dep-art:jar must not contain any of these characters
// \/:"<>|?* but found <", and "but found >" for the text of a comment). The
// row keeps its name, and its version is withheld as a value that was not
// read:
//
//   - it has no version, and the reason value_not_read;
//   - it still counts as a dependency that writes a version, so the entry
//     that manages the same name at 9.9 does not give it 9.9;
//   - its requirement is the name and an empty version, as that of every
//     dependency whose version is withheld: the text that was written is
//     markup, not a requirement, and is not handed on.
func TestAVersionThatHoldsAnElementIsWithheld(t *testing.T) {
	const shape = pomRowsOwn + `<dependencyManagement><dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>9.9</version></dependency></dependencies></dependencyManagement><dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>VERSION</version></dependency></dependencies></project>` + "\n"
	own := func(deps []model.LibyearDep) model.LibyearDep {
		t.Helper()
		for _, d := range deps {
			if !d.ManagedEntry {
				return d
			}
		}
		t.Fatalf("no dependency among %+v", deps)
		return model.LibyearDep{}
	}
	for _, version := range []string{"<b>1.0</b>", "<v>1.0</v>", "1.<b/>0", "<b/>",
		// A comment inside a section is the section's text. Cut at its
		// white space, the second of these was the version 1.0.
		"<![CDATA[1.0<!-- c -->]]>", "<![CDATA[1.0 <!-- 2.0 -->]]>", "&lt;2.0", "1.0 &gt; 0.9", "<![CDATA[<1.0>]]>"} {
		pom := strings.ReplaceAll(shape, "VERSION", version)
		root := writeTree(t, map[string]string{"pom.xml": pom})
		for reader, deps := range map[string][]model.LibyearDep{
			"in a tree": NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps,
			"alone":     ParsePomXMLVersions(pom),
			// A text that is not a pom the tree can decode is read by its
			// text alone, by the other reader of a pom's rows.
			"by its text": pomRowsByText(pom),
		} {
			d := own(deps)
			if d.Name != "org.dep:dep-art" || d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead {
				t.Errorf("version %s, %s: %s=%q (%q), want org.dep:dep-art with no version and the reason %q", version, reader, d.Name, d.Version, d.VersionReason, model.VersionReasonValueNotRead)
			}
			if d.VersionSource != "" {
				t.Errorf("version %s, %s: the version source is %q: the entry that manages the name gave the row its version", version, reader, d.VersionSource)
			}
			if d.Requirement != "org.dep:dep-art:" {
				t.Errorf("version %s, %s: the requirement is %q, want %q", version, reader, d.Requirement, "org.dep:dep-art:")
			}
		}
	}
	// What must still work: a version written plainly, as a section or with
	// a reference to a character is the version, and one written empty is
	// the managed one where the tree is read.
	for version, want := range map[string]string{"1.0": "1.0", "<![CDATA[1.0]]>": "1.0", "1&#46;0": "1.0", " 1.0<!-- c --> ": "1.0"} {
		pom := strings.ReplaceAll(shape, "VERSION", version)
		root := writeTree(t, map[string]string{"pom.xml": pom})
		for reader, deps := range map[string][]model.LibyearDep{
			"in a tree": NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps,
			"alone":     ParsePomXMLVersions(pom),
		} {
			if d := own(deps); d.Version != want || d.VersionReason != "" || d.Requirement != "org.dep:dep-art:"+want {
				t.Errorf("version %s, %s: %q (%q) with the requirement %q, want %q", version, reader, d.Version, d.VersionReason, d.Requirement, want)
			}
		}
	}
	root := writeTree(t, map[string]string{"pom.xml": strings.ReplaceAll(shape, "<version>VERSION</version>", "")})
	if d := own(NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps); d.Version != "9.9" || d.VersionSource != SourceManaged {
		t.Errorf("no version written: %q from %q, want the managed 9.9", d.Version, d.VersionSource)
	}
}

// A name that holds an element is no package name. Maven refuses the pom
// ("TEXT must be immediately followed by END_TAG and not START_TAG"). The
// row leaves the readers with the name as written, which the grammar of
// package names refuses: the inventory gives such a dependency no row and
// counts it with the names that are no package names.
func TestANameThatHoldsAnElementIsNoPackageName(t *testing.T) {
	const shape = pomRowsOwn + `<dependencies><dependency><groupId>GROUP</groupId><artifactId>ARTIFACT</artifactId><version>1.0</version></dependency></dependencies></project>` + "\n"
	for _, c := range [][2]string{{"<b>org.dep</b>", "dep-art"}, {"org.dep", "dep-<b>art</b>"}, {"org.<v>dep</v>", "dep-art"}} {
		pom := strings.ReplaceAll(strings.ReplaceAll(shape, "GROUP", c[0]), "ARTIFACT", c[1])
		root := writeTree(t, map[string]string{"pom.xml": pom})
		for reader, deps := range map[string][]model.LibyearDep{
			"in a tree":   NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps,
			"alone":       ParsePomXMLVersions(pom),
			"by its text": pomRowsByText(pom),
		} {
			if len(deps) != 1 {
				t.Errorf("%s:%s, %s: %d rows %+v, want one", c[0], c[1], reader, len(deps), deps)
				continue
			}
			if name := deps[0].Name; name != c[0]+":"+c[1] || pkgid.ValidName("maven", name) {
				t.Errorf("%s:%s, %s: the name is %q, want it as written, which is no package name", c[0], c[1], reader, name)
			}
		}
	}
}

// The names the dependency-name inventory takes from a pom are the
// artifactIds of the rows the scan finds: one reader of which elements are
// dependencies, and not a second that reads by line. Read by line, a pom
// written on one line declared nothing, an exclusion's artifactId was a
// dependency, and a line that held two elements gave a name made of markup.
func TestThePomNameInventoryIsTheRowScans(t *testing.T) {
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"a pom on one line, the exclusions written first",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: the dependency, not the package it excludes",
			pomRowsOwn + `<dependencies><dependency><exclusions><exclusion><groupId>org.excl</groupId><artifactId>excluded</artifactId></exclusion></exclusions><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"dep-art"}},
		{"the same shape over several lines",
			"as above",
			pomRowsOwn + "\n<dependencies>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId>dep-art</artifactId>\n<exclusions>\n<exclusion>\n<groupId>org.excl</groupId>\n<artifactId>excluded</artifactId>\n</exclusion>\n</exclusions>\n</dependency>\n</dependencies>\n</project>\n",
			[]string{"dep-art"}},
		{"two elements on one line, and an artifactId over three",
			"not asked: the shape of the keycloak and the white-space cases of the pom's own name",
			pomRowsOwn + "\n<dependencies>\n<dependency>\n<groupId>org.dep</groupId><artifactId>first</artifactId>\n</dependency>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId>\n  second\n</artifactId>\n</dependency>\n</dependencies>\n</project>\n",
			[]string{"first", "second"}},
		{"a dependency, a plugin's dependency and an entry",
			"not asked: every <dependency> element is a name, as it was",
			pomRowsOwn + "\n<dependencyManagement><dependencies><dependency><groupId>g</groupId><artifactId>entry</artifactId><version>1</version></dependency></dependencies></dependencyManagement>\n<dependencies><dependency><groupId>g</groupId><artifactId>own</artifactId><version>1</version></dependency></dependencies>\n<build><plugins><plugin><artifactId>p</artifactId><dependencies><dependency><groupId>g</groupId><artifactId>tool</artifactId><version>1</version></dependency></dependencies></plugin></plugins></build>\n</project>\n",
			[]string{"entry", "own", "tool"}},
		{"a dependency in a CDATA section, and one in a comment",
			"builds the pom; names no dependency",
			pomRowsOwn + "\n<description><![CDATA[\n<dependency>\n<artifactId>in-cdata</artifactId>\n</dependency>\n]]></description>\n<!--\n<dependency>\n<artifactId>in-comment</artifactId>\n</dependency>\n-->\n</project>\n",
			[]string{}},
		{"an artifactId written as a section, with a reference, and with a property",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing, for the first two",
			pomRowsOwn + "\n<dependencies>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId><![CDATA[dep-art]]></artifactId>\n</dependency>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId>dep&#45;art</artifactId>\n</dependency>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId>dep-${flavour}</artifactId>\n</dependency>\n</dependencies>\n</project>\n",
			[]string{"dep-art", "dep-art", "dep-${flavour}"}},
		// The text of the artifactId, as written: the name inventory stores
		// a name it cannot check as it stands, as one written with a
		// property.
		{"an artifactId written as a section that holds a whole comment",
			"reads the section as it stands, and refuses the id",
			pomRowsOwn + "\n<dependencies>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId><![CDATA[dep-art<!-- c -->]]></artifactId>\n</dependency>\n</dependencies>\n</project>\n",
			[]string{"dep-art<!-- c -->"}},
		{"an artifactId that holds an element, and one written empty",
			"refuses the pom: TEXT must be immediately followed by END_TAG and not START_TAG",
			pomRowsOwn + "\n<dependencies>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId>dep-<b>art</b></artifactId>\n</dependency>\n<dependency>\n<groupId>org.dep</groupId>\n<artifactId/>\n</dependency>\n</dependencies>\n</project>\n",
			[]string{}},
	} {
		got := append([]string{}, parsePomXML(c.pom)...)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: names %q, want %q. Maven: %s", c.what, got, c.want, c.maven)
		}
		// One reader: the names are those of the rows, in their order.
		var ofRows []string
		for _, r := range pomScanRows(stripXMLComments(c.pom)) {
			// An artifactId that holds an element is left as written, with
			// the element's end tag.
			if !strings.Contains(r.artifact, "</") && r.artifact != "" {
				ofRows = append(ofRows, r.artifact)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(ofRows) {
			t.Errorf("%s: names %q, and the rows of the scan give %q", c.what, got, ofRows)
		}
	}
}

// The scan reads a hostile document once, inside the deadline: the text is
// walked from its first markup to its last, and a row is filed under its
// plugin and its dependencyManagement by halving.
func TestTheRowScanReadsAHostileDocumentOnce(t *testing.T) {
	const size = pomHostileSize
	const dependency = `<dependency><groupId>g</groupId><artifactId>a</artifactId><version>1</version></dependency>`
	for _, c := range []struct {
		what, doc string
		rows      int
	}{
		{"nothing but openers of sections", strings.Repeat("<![CDATA[", size/9), 0},
		{"one section as long as the document", "<project><description><![CDATA[" + strings.Repeat("<dependency>", size/12) + "]]></description><dependencies>" + dependency + "</dependencies></project>", 1},
		{"sections alternating with dependencies", strings.Repeat("<![CDATA[<dependency>]]>"+dependency, size/(24+len(dependency))), size / (24 + len(dependency))},
		{"sections that hold a dependency, and none outside", strings.Repeat("<![CDATA["+dependency+"]]>", size/(12+len(dependency))), 0},
		{"openers of dependencies that never close", strings.Repeat("<dependency>", size/12), 0},
		{"dependencies, each in a plugin of its own", strings.Repeat("<plugin>"+dependency+"</plugin>", size/(17+len(dependency))), size / (17 + len(dependency))},
		{"openers of plugins, then dependencies", strings.Repeat("<plugin>", size/16) + strings.Repeat(dependency, size/(2*len(dependency))), size / (2 * len(dependency))},
		{"end tags of dependencies that close nothing", strings.Repeat("</dependency>", size/13), 0},
		{"instructions that hold a dependency", strings.Repeat("<?x "+dependency+"?>", size/(6+len(dependency))), 0},
	} {
		start := time.Now()
		rows := pomScanRows(c.doc)
		names := parsePomXML(c.doc)
		// The time is judged only without the race detector
		// (pomHostileDeadline says why and where).
		if took := time.Since(start); !raceEnabled && took > pomHostileDeadline {
			t.Errorf("%s: %v for %d bytes, more than %v", c.what, took, len(c.doc), pomHostileDeadline)
		}
		if len(rows) != c.rows || len(names) != c.rows {
			t.Errorf("%s: %d rows and %d names, want %d of each", c.what, len(rows), len(names), c.rows)
		}
	}
}
