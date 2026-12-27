// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// The reader of a pom's text (parsePomVersions): the reader of a file the
// tree reader cannot decode. Such a file is not always one Maven refuses.
// Maven reads a pom in GBK; the tree reader decodes UTF-8, UTF-16 and three
// single-byte encodings, and takes any other for ASCII up to its first byte
// that is not. So the poms below that Maven was asked about are written in
// GBK with two two-byte characters in a comment: the tree reader does not
// decode them, the text reader reads them, and Maven 3.10.3 ("mvn -o -B
// validate", each as a module beside org.example.f8:parent:1.0) says what
// is right.
//
// As in the tests of the row scan, a dependency that writes no version is
// how Maven is made to say what it read ("'dependencies.dependency.version'
// for org.dep:dep-art:jar is missing", with the place it stands in), and a
// version written ${v} how it says whether the property v is set ("must be
// a valid version but is '${v}'" when it is not).

const (
	// pomTextHead makes a pom one the tree reader does not decode.
	pomTextHead = "<?xml version=\"1.0\" encoding=\"GBK\"?>\n<!-- \xd6\xd0\xce\xc4 -->\n"
	pomTextOwn  = pomTextHead + `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version>`
	// pomTextUsesV is a dependency whose version is the property v.
	pomTextUsesV      = `<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>${v}</version></dependency></dependencies>`
	pomTextPluginHead = `<groupId>org.apache.maven.plugins</groupId><artifactId>maven-jar-plugin</artifactId><version>3.4.2</version>`
)

// pomTextReaderRows are the dependencies the reader of a pom's text gives, asked
// directly and through the reader of one pom (which hands a text the tree
// cannot decode to it), each as "name=version scope", with " managed" for
// an entry of dependencyManagement and the reason a version is withheld
// for. The test fails for a pom the tree reader decodes: it would not be
// the text reader that is asked.
func pomTextReaderRows(t *testing.T, pom string) (direct, pipeline []string) {
	t.Helper()
	if _, err := decodePom(pom, ""); err == nil {
		t.Fatalf("the tree reader decodes this pom, so the reader of its text is not asked: %.80q", pom)
	}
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
	deps, _ := parsePomVersions(pom, pomProfileEnv{})
	return rows(deps), rows(ParsePomXMLVersions(pom))
}

// What stands inside a CDATA section or an instruction is text: no
// dependency, no plugin, no dependencyManagement, no property, no parent
// and no coordinate of the project is read out of it. Maven reads each of
// these poms, and the reader of the text now gives Maven's answer; before,
// it looked for every element by its text alone.
func TestTheTextReaderReadsNoElementOutOfASectionOrAnInstruction(t *testing.T) {
	const real = pomRowsReal
	const fake = pomRowsFake
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"a plain pom in GBK",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<dependencies>` + real + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"a dependencies block in a section",
			"builds the pom; names no dependency",
			pomTextOwn + `<description><![CDATA[ <dependencies>` + fake + `</dependencies> ]]></description></project>` + "\n",
			[]string{}},
		{"a dependency in a section, and a real one behind it",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing; org.cdata is not named",
			pomTextOwn + `<description><![CDATA[ ` + fake + ` ]]></description><dependencies>` + real + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"a dependency in an instruction",
			"builds the pom; names no dependency",
			pomTextOwn + `<?note ` + fake + ` ?></project>` + "\n",
			[]string{}},
		{"the opening tag alone in a section, and a real dependency behind it",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<description><![CDATA[<dependency>]]></description><dependencies>` + real + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"<plugin> in a section, a real dependency, then a real plugin",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: the pom's own dependency",
			pomTextOwn + `<description><![CDATA[<plugin>]]></description><dependencies>` + real + `</dependencies>` + pomRowsPlugin + `</project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"<dependencyManagement> in a section, a real dependency, then real entries",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: a dependency, not an entry",
			pomTextOwn + `<description><![CDATA[<dependencyManagement>]]></description><dependencies>` + real + `</dependencies><dependencyManagement><dependencies><dependency><groupId>org.other</groupId><artifactId>other</artifactId><version>2.0</version></dependency></dependencies></dependencyManagement></project>` + "\n",
			[]string{"org.dep:dep-art= runtime", "org.other:other=2.0 runtime managed"}},
		{"a section that holds a whole comment with a dependencies block in it",
			"builds the pom; names no dependency",
			pomTextOwn + `<description><![CDATA[ <!-- <dependencies>` + fake + `</dependencies> --> ]]></description></project>` + "\n",
			[]string{}},
		{"a group written as a section",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: the section is the value's text",
			pomTextOwn + `<dependencies><dependency><groupId><![CDATA[org.dep]]></groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"a comment's opener in an instruction, a real dependency, then a comment",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing: the instruction ends at its own end",
			pomTextOwn + `<?note <!-- ?><dependencies>` + real + `</dependencies><!-- x --></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"a whole comment in an instruction, then a real dependency",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<?note <!-- x --> ?><dependencies>` + real + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
	} {
		direct, pipeline := pomTextReaderRows(t, c.pom)
		if !reflect.DeepEqual(direct, c.want) || !reflect.DeepEqual(pipeline, c.want) {
			t.Errorf("%s: asked directly %q, through the reader of one pom %q; want %q. Maven: %s", c.what, direct, pipeline, c.want, c.maven)
		}
	}
}

// The properties, the parent and the project's own coordinates, which the
// reader of the text takes its values from: none is read out of a section
// or an instruction. Each row is the reader's answer asked directly; the
// version is the property's value where Maven has one, and the reference
// as written where Maven says the property is not set.
func TestTheTextReaderTakesNoValueOutOfASectionOrAnInstruction(t *testing.T) {
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"a property of the pom",
			"builds the pom: v is 9.9",
			pomTextOwn + `<properties><v>9.9</v></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=9.9 runtime"}},
		{"a property written inside a section that is another property's value",
			"'dependencies.dependency.version' for org.dep:dep-art:jar must be a valid version but is '${v}'",
			pomTextOwn + `<properties><w><![CDATA[<v>9.9</v>]]></w></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a properties block inside a section",
			"must be a valid version but is '${v}'",
			pomTextOwn + `<description><![CDATA[<properties><v>9.9</v></properties>]]></description>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a properties block inside an instruction",
			"must be a valid version but is '${v}'",
			pomTextOwn + `<?note <properties><v>9.9</v></properties> ?>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a parent inside a section",
			"must be a valid version but is '${project.parent.version}': the pom has no parent",
			pomTextHead + `<project><modelVersion>4.0.0</modelVersion><description><![CDATA[<parent><groupId>org.fake</groupId><artifactId>fake</artifactId><version>7.7</version></parent>]]></description><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>${project.parent.version}</version></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art=${project.parent.version} runtime"}},
		{"a property written inside an instruction, in the properties",
			"must be a valid version but is '${v}'",
			pomTextOwn + `<properties><?note <v>9.9</v> ?></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a property commented out inside a section that is another property's value",
			"must be a valid version but is '${v}'",
			pomTextOwn + `<properties><w><![CDATA[<!-- <v>9.9</v> -->]]></w></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"the version of a real parent",
			"builds the pom: the parent's version is 1.0",
			pomTextHead + `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>${project.parent.version}</version></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art=1.0 runtime"}},
		{"a groupId inside a section, before the project's own",
			"'dependencies.dependency.version' for org.example.g2:dep-art:jar is missing: the group is the project's own",
			pomTextHead + `<project><modelVersion>4.0.0</modelVersion><description><![CDATA[<groupId>org.fake</groupId>]]></description><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><dependencies><dependency><groupId>${project.groupId}</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.example.g2:dep-art= runtime"}},
	} {
		if direct, _ := pomTextReaderRows(t, c.pom); !reflect.DeepEqual(direct, c.want) {
			t.Errorf("%s: %q; want %q. Maven: %s", c.what, direct, c.want, c.maven)
		}
	}
}

// The project's own coordinates are the first of each name outside its
// parent and outside the blocks that hold coordinates of other things, and
// a profile's activation is the profile's own. Unchanged rules, read from
// the walk now: each pom is one Maven reads.
func TestTheTextReaderFindsTheProjectsOwnCoordinates(t *testing.T) {
	const head = pomTextHead + `<project><modelVersion>4.0.0</modelVersion>`
	const activation = `<activation><activeByDefault>true</activeByDefault></activation>`
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"the artifactId of a project with a parent",
			"'dependencies.dependency.version' for org.dep:svc-api:jar is missing: the project's artifactId, not the parent's",
			head + `<parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><dependencies><dependency><groupId>org.dep</groupId><artifactId>${project.artifactId}-api</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:svc-api= runtime"}},
		{"the group of a project with a parent, which writes none",
			"'dependencies.dependency.version' for org.example.f8:dep-art:jar is missing: the parent's group",
			head + `<parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><dependencies><dependency><groupId>${project.groupId}</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.example.f8:dep-art= runtime"}},
		{"the group of a project, in a tag that writes an attribute",
			"'dependencies.dependency.version' for org.example.g2:dep-art:jar is missing: the attribute is passed over",
			head + `<groupId note="x">org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><dependencies><dependency><groupId>${project.groupId}</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.example.g2:dep-art= runtime"}},
		{"the group of a project that writes it behind its dependencies",
			"'dependencies.dependency.version' for org.example.g2:second:jar is missing: the project's group, not the first dependency's",
			head + `<dependencies><dependency><groupId>org.dep</groupId><artifactId>first</artifactId><version>1.0</version></dependency><dependency><groupId>${project.groupId}</groupId><artifactId>second</artifactId></dependency></dependencies><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project>` + "\n",
			[]string{"org.dep:first=1.0 runtime", "org.example.g2:second= runtime"}},
		{"the group of a project that names where it moved to",
			"'dependencies.dependency.version' for org.example.g2:dep-art:jar is missing: the first group, not the relocation's",
			pomTextOwn + `<distributionManagement><relocation><groupId>org.moved</groupId></relocation></distributionManagement><dependencies><dependency><groupId>${project.groupId}</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.example.g2:dep-art= runtime"}},
		{"an activation in a plugin's configuration of a profile that writes none",
			"must be a valid version but is '${v}': the profile is not active",
			pomTextOwn + `<profiles><profile><id>p</id><build><plugins><plugin>` + pomTextPluginHead + `<configuration>` + activation + `</configuration></plugin></plugins></build><properties><v>9.9</v></properties></profile></profiles>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a profile with no activation before a default profile",
			"must be a valid version but is '${v}': the first profile is not active",
			pomTextOwn + `<profiles><profile><id>a</id><properties><v>9.9</v></properties></profile><profile><id>b</id>` + activation + `</profile></profiles>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
	} {
		if direct, _ := pomTextReaderRows(t, c.pom); !reflect.DeepEqual(direct, c.want) {
			t.Errorf("%s: %q; want %q. Maven: %s", c.what, direct, c.want, c.maven)
		}
	}
}

// The differences from Maven that the reader of a pom's text keeps. Each
// was there before, and each is a pom Maven reads only when the tree reader
// does not decode it.
func TestTheKnownDifferencesOfTheTextReader(t *testing.T) {
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		// The reader reads a property's value only where it is plain text,
		// so v is not set, and the version stays the reference.
		{"a property written AS a section",
			"builds the pom: v is 9.9",
			pomTextOwn + `<properties><v><![CDATA[9.9]]></v></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		// The project's own coordinate is left as written, so the name is
		// no package name, and the dependency gets no row where every name
		// is checked.
		{"the project's group written AS a section, and referred to",
			"'dependencies.dependency.version' for org.example.g2:dep-art:jar is missing",
			pomTextHead + `<project><modelVersion>4.0.0</modelVersion><groupId><![CDATA[org.example.g2]]></groupId><artifactId>svc</artifactId><version>1.0</version><dependencies><dependency><groupId>${project.groupId}</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"<![CDATA[org.example.g2]]>:dep-art= runtime"}},
		// Of a property written twice the reader takes the first.
		{"a property written twice",
			"builds the pom: v is the second, 9.9 (and refuses the pom where the second is ${nope})",
			pomTextOwn + `<properties><v>${nope}</v><v>9.9</v></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${nope} runtime"}},
		// Outside a profile, a properties element in a plugin's
		// configuration is read as the pom's.
		{"properties in the configuration of a plugin of the pom's own build",
			"must be a valid version but is '${v}': the properties are the plugin's",
			pomTextOwn + `<build><plugins><plugin>` + pomTextPluginHead + `<configuration><properties><v>9.9</v></properties></configuration></plugin></plugins></build>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=9.9 runtime"}},
		// A tag ends before the next "<" for this reader, so the quoted
		// value of an entity declaration is not passed over whole.
		{"a dependency in the quoted value of an entity declaration",
			"builds the pom; names no dependency",
			pomTextHead + `<!DOCTYPE project [ <!ENTITY snippet "` + pomRowsFake + `"> ]>` + "\n" + `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project>` + "\n",
			[]string{"org.cdata:in-cdata= runtime"}},
	} {
		if direct, _ := pomTextReaderRows(t, c.pom); !reflect.DeepEqual(direct, c.want) {
			t.Errorf("%s: %q; the known difference is %q. Maven: %s", c.what, direct, c.want, c.maven)
		}
	}
	if pkgid.ValidName("maven", "<![CDATA[org.example.g2]]>:dep-art") {
		t.Error("a name with a section's markup in its group is taken for a package name")
	}
}

// A plugin, a profile and a profile's build end at their OWN end tags, and
// a tag may have white space behind its name, as in the reader of a pom the
// tree decodes. Ended at the first end tag of the name, a plugin whose
// configuration holds an element named plugin lost its dependencies to the
// project, and a profile whose plugin holds a <profile> or a <build>
// element gave the pom a property of the plugin's configuration.
func TestTheTextReaderEndsAnElementAtItsOwnEndTag(t *testing.T) {
	const inner = `<configuration><plugins><plugin><groupId>org.inner</groupId><artifactId>inner</artifactId></plugin></plugins></configuration>`
	profile := func(configuration string) string {
		return `<profiles><profile><id>p</id><activation><activeByDefault>true</activeByDefault></activation><build><plugins><plugin>` + pomTextPluginHead + `<configuration>` + configuration + `<properties><v>9.9</v></properties></configuration></plugin></plugins></build></profile></profiles>`
	}
	for _, c := range []struct {
		what, maven, pom string
		want             []string
	}{
		{"a plugin's dependency behind a configuration that holds a plugin element",
			"'build.plugins.plugin[org.apache.maven.plugins:maven-jar-plugin].dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<build><plugins><plugin>` + pomTextPluginHead + inner + `<dependencies>` + pomRowsReal + `</dependencies></plugin></plugins></build></project>` + "\n",
			[]string{"org.dep:dep-art= build"}},
		{"the pom's own dependency behind such a plugin",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<build><plugins><plugin>` + pomTextPluginHead + inner + `</plugin></plugins></build><dependencies>` + pomRowsReal + `</dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"a default profile whose plugin's configuration holds a profile element, then properties",
			"must be a valid version but is '${v}': the properties are the plugin's",
			pomTextOwn + profile(`<profiles><profile>dev</profile></profiles>`) + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a default profile whose plugin's configuration holds a build element, then properties",
			"must be a valid version but is '${v}': the properties are the plugin's",
			pomTextOwn + profile(`<images><image><build><from>x</from></build></image></images>`) + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a default profile whose plugin's configuration holds a reporting element, then properties",
			"must be a valid version but is '${v}': the properties are the plugin's",
			pomTextOwn + profile(`<reporting><x>1</x></reporting>`) + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a default profile whose reporting holds a plugin with properties in its configuration",
			"must be a valid version but is '${v}': the properties are the plugin's",
			pomTextOwn + `<profiles><profile><id>p</id><activation><activeByDefault>true</activeByDefault></activation><reporting><plugins><plugin>` + pomTextPluginHead + `<configuration><properties><v>9.9</v></properties></configuration></plugin></plugins></reporting></profile></profiles>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a profile that is not active, written <profile >, with properties",
			"must be a valid version but is '${v}': the profile is not active",
			pomTextOwn + `<profiles><profile ><id>p</id><properties><v>9.9</v></properties></profile ></profiles>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=${v} runtime"}},
		{"a default profile's own properties",
			"builds the pom: v is 9.9",
			pomTextOwn + `<profiles><profile><id>p</id><activation><activeByDefault>true</activeByDefault></activation><properties><v>9.9</v></properties></profile></profiles>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=9.9 runtime"}},
		{"a property named properties, then a property",
			"builds the pom: v is 9.9",
			pomTextOwn + `<properties><properties>x</properties><v>9.9</v></properties>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=9.9 runtime"}},
		{"properties written <properties > and </properties >",
			"builds the pom: v is 9.9",
			pomTextOwn + `<properties ><v>9.9</v></properties >` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=9.9 runtime"}},
		{"a default profile written <profile >, its activation <activation >",
			"builds the pom: v is 9.9",
			pomTextOwn + `<profiles><profile ><id>p</id><activation ><activeByDefault>true</activeByDefault></activation ><properties><v>9.9</v></properties></profile ></profiles>` + pomTextUsesV + `</project>` + "\n",
			[]string{"org.dep:dep-art=9.9 runtime"}},
		{"a dependency opened <dependency >",
			"'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<dependencies><dependency ><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		{"an end tag </dependency > between two dependencies",
			"'dependencies.dependency.version' is missing for org.dep:dep-art:jar and for org.dep:second:jar",
			pomTextOwn + `<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency ><dependency><groupId>org.dep</groupId><artifactId>second</artifactId></dependency></dependencies></project>` + "\n",
			[]string{"org.dep:dep-art= runtime", "org.dep:second= runtime"}},
		{"a plugin written <plugin > with a dependency of its own",
			"'build.plugins.plugin[org.apache.maven.plugins:maven-jar-plugin].dependencies.dependency.version' for org.dep:dep-art:jar is missing",
			pomTextOwn + `<build><plugins><plugin >` + pomTextPluginHead + `<dependencies>` + pomRowsReal + `</dependencies></plugin ></plugins></build></project>` + "\n",
			[]string{"org.dep:dep-art= build"}},
		{"entries written under <dependencyManagement >",
			"builds the pom: an entry may write no version, a dependency may not",
			pomTextOwn + `<dependencyManagement ><dependencies>` + pomRowsReal + `</dependencies></dependencyManagement ></project>` + "\n",
			[]string{"org.dep:dep-art= runtime managed"}},
	} {
		if direct, _ := pomTextReaderRows(t, c.pom); !reflect.DeepEqual(direct, c.want) {
			t.Errorf("%s: %q; want %q. Maven: %s", c.what, direct, c.want, c.maven)
		}
	}
}

// A tag that writes an attribute opens no plugin, no dependencyManagement
// and no dependency, as before. Maven refuses both poms: "Unknown attribute
// 'note' for tag 'plugin'", and the same for 'dependency'.
func TestTheTextReaderOpensNothingAtATagWithAnAttribute(t *testing.T) {
	for what, c := range map[string]struct {
		pom  string
		want []string
	}{
		"a plugin": {pomTextOwn + `<build><plugins><plugin note="x">` + pomTextPluginHead + `<dependencies>` + pomRowsReal + `</dependencies></plugin></plugins></build></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		"a dependencyManagement": {pomTextOwn + `<dependencyManagement note="x"><dependencies>` + pomRowsReal + `</dependencies></dependencyManagement></project>` + "\n",
			[]string{"org.dep:dep-art= runtime"}},
		"a dependency": {pomTextOwn + `<dependencies><dependency note="x"><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency></dependencies></project>` + "\n",
			[]string{}},
	} {
		if direct, _ := pomTextReaderRows(t, c.pom); !reflect.DeepEqual(direct, c.want) {
			t.Errorf("%s: %q; want %q", what, direct, c.want)
		}
	}
}

// The reader of the text is the reader of a file that is not well formed,
// and reads on behind markup that does not end. Maven refuses each of these
// files, so no row of them is Maven's: the rows are what this reader gave
// before, less the ones it made of a section's or an instruction's text.
func TestTheTextReaderReadsOnBehindMarkupThatDoesNotEnd(t *testing.T) {
	const own = `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>app</artifactId><version>1</version>`
	dep := func(artifact, version string) string {
		return `<dependency><groupId>g</groupId><artifactId>` + artifact + `</artifactId>` + version + `</dependency>`
	}
	for _, c := range []struct {
		what, pom string
		want      []string
	}{
		// The two files of the oracle trees of the attribute rule: a quote
		// that never closes, in a version and in a group.
		{"a version whose attribute's quote never closes, then a second dependency",
			own + `<dependencies>` + dep("m", `<version note="a>1.0</version>`) + dep("n", `<version>2.0</version>`) + `</dependencies></project>`,
			[]string{"g:m= runtime", "g:n=2.0 runtime"}},
		{"a group whose attribute's quote never closes, between two dependencies",
			own + `<dependencies>` + dep("m", `<version>1.0</version>`) + `<dependency><groupId note="x>g</groupId><artifactId>n</artifactId><version>2.0</version></dependency>` + dep("o", `<version>3.0</version>`) + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime", "g:o=3.0 runtime"}},
		// Two quotes that never close: neither tag is read across the "<"
		// that follows it, so the second dependency is not taken into the
		// first one's version tag.
		{"two versions whose attributes' quotes never close, then a third dependency",
			own + `<dependencies>` + dep("m", `<version note="a>1.0</version>`) + dep("n", `<version note="b>2.0</version>`) + dep("o", `<version>3.0</version>`) + `</dependencies></project>`,
			[]string{"g:m= runtime", "g:n= runtime", "g:o=3.0 runtime"}},
		{"a tag that never ends, behind a dependency",
			own + `<dependencies>` + dep("m", `<version>1.0</version>`) + `</dependencies><unclosed</project>`,
			[]string{"g:m=1.0 runtime"}},
		{"a tag cut short before a dependency",
			own + `<name <dependencies>` + dep("m", `<version>1.0</version>`) + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime"}},
		{"an element that is never closed",
			own + `<unclosed><dependencies>` + dep("m", `<version>1.0</version>`) + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime"}},
		// A section, an instruction and a comment that never end are no
		// section, instruction or comment: their openers are text, and the
		// reader reads on as it did.
		{"the opener of a section that never ends, then a dependency",
			own + `<description><![CDATA[ x</description><dependencies>` + dep("m", `<version>1.0</version>`) + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime"}},
		{"the opener of an instruction that never ends, then a dependency",
			own + `<unclosed><?note <dependencies>` + dep("m", `<version>1.0</version>`) + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime"}},
		// Less the rows made of a section's text: Maven refuses this file
		// for its tag that never closes ("Unrecognised tag: 'unclosed'").
		{"a dependency in a section of a file with an element that is never closed",
			own + `<description><![CDATA[ <dependencies>` + pomRowsFake + `</dependencies> ]]></description><unclosed></project>`,
			[]string{}},
		{"the same with a real dependency behind the section",
			own + `<description><![CDATA[ ` + pomRowsFake + ` ]]></description><unclosed><dependencies>` + dep("m", `<version>1.0</version>`) + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime"}},
	} {
		direct, pipeline := pomTextReaderRows(t, c.pom)
		if !reflect.DeepEqual(direct, c.want) || !reflect.DeepEqual(pipeline, c.want) {
			t.Errorf("%s: asked directly %q, through the reader of one pom %q; want %q", c.what, direct, pipeline, c.want)
		}
	}
}

// When an element of a name is still open where the text ends, the tags of
// that name do not pair up, and which end tag is whose is not known. Each
// element of the name then ends as it did before: at the first end tag
// behind its opening tag. An end tag with no element open is passed over.
// Maven refuses each of these files; the rows are the reader's own.
func TestTheTextReaderEndsAnElementAsBeforeWhereItsTagsDoNotPair(t *testing.T) {
	const own = `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>app</artifactId><version>1</version>`
	const usesV = `<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>${v}</version></dependency></dependencies>`
	const inner = `<configuration><plugins><plugin><groupId>org.inner</groupId><artifactId>inner</artifactId></plugin></plugins></configuration>`
	dep := func(artifact, version string) string {
		return `<dependency><groupId>g</groupId><artifactId>` + artifact + `</artifactId><version>` + version + `</version></dependency>`
	}
	for _, c := range []struct {
		what, pom string
		want      []string
	}{
		// The first plugin ends at the second's end tag, so its own
		// dependency and the second's are a plugin's, and the project's own
		// is not.
		{"a plugin that is never closed, a plugin with a dependency, then a dependency of the project",
			own + `<build><plugins><plugin><dependencies>` + dep("k", "0.5") + `</dependencies><plugin><dependencies>` + dep("m", "1.0") + `</dependencies></plugin></plugins></build><dependencies>` + dep("n", "2.0") + `</dependencies></project>`,
			[]string{"g:k=0.5 build", "g:m=1.0 build", "g:n=2.0 runtime"}},
		// Each element ends once: the dependency between the two end tags
		// stands in no plugin.
		{"a plugin that is never closed, a plugin, a dependency, then a plugin with a dependency",
			own + `<build><plugins><plugin><groupId>a</groupId><plugin><groupId>b</groupId></plugin><dependencies>` + dep("x", "1.0") + `</dependencies><plugin><dependencies>` + dep("y", "2.0") + `</dependencies></plugin></plugins></build></project>`,
			[]string{"g:x=1.0 runtime", "g:y=2.0 build"}},
		// The first profile ends at the second's end tag: the properties
		// are a profile's, the profile is not on, and v is not set.
		{"a profile that is never closed, then a profile with properties",
			own + `<profiles><profile><id>a</id><profile><id>b</id><properties><v>9.9</v></properties></profile></profiles>` + usesV + `</project>`,
			[]string{"g:m=${v} runtime"}},
		{"a dependencyManagement that is never closed",
			own + `<dependencyManagement><dependencies>` + dep("m", "1.0") + `</dependencies></project>`,
			[]string{"g:m=1.0 runtime"}},
		{"a plugin that is never closed, and no other",
			own + `<build><plugins><plugin><dependencies>` + dep("m", "1.0") + `</dependencies></plugins></build></project>`,
			[]string{"g:m=1.0 runtime"}},
		// The tags of the name pair up here, an end tag with nothing open
		// apart: the plugin ends at its own end tag.
		{"an end tag with no plugin open, then a plugin whose configuration holds a plugin element",
			own + `</plugin><build><plugins><plugin>` + pomTextPluginHead + inner + `<dependencies>` + dep("m", "1.0") + `</dependencies></plugin></plugins></build></project>`,
			[]string{"g:m=1.0 build"}},
		// A property whose end tag names another element is none.
		{"a property closed with another name",
			own + `<properties><v>9.9</w></properties>` + usesV + `</project>`,
			[]string{"g:m=${v} runtime"}},
		// An activation outside every profile is no profile's.
		{"an activation before the profiles, and a profile that writes none",
			own + `<activation><activeByDefault>true</activeByDefault></activation></unclosed><profiles><profile><id>a</id><properties><v>9.9</v></properties></profile></profiles>` + usesV + `</project>`,
			[]string{"g:m=${v} runtime"}},
		// The project's own coordinate is the text between the first
		// opening tag of the name and the first end tag of the name, and
		// nothing when that end tag stands before the opening tag: the
		// group is not known, and a dependency that refers to it is no row.
		{"an end tag of the project's group before its opening tag",
			`<project></groupId><groupId>org.x</groupId><artifactId>app</artifactId><version>1</version><dependencies><dependency><groupId>${project.groupId}</groupId><artifactId>m</artifactId><version>1.0</version></dependency>` + dep("n", "2.0") + `</dependencies></project>`,
			[]string{"g:n=2.0 runtime"}},
	} {
		direct, pipeline := pomTextReaderRows(t, c.pom)
		if !reflect.DeepEqual(direct, c.want) {
			t.Errorf("%s: %q; want %q", c.what, direct, c.want)
		}
		// Through the reader of one pom the rows are the same, a version
		// that is still a reference withheld.
		for i := range direct {
			direct[i] = strings.Replace(direct[i], "=${v} runtime", "= runtime (value_not_read)", 1)
		}
		if !reflect.DeepEqual(pipeline, direct) {
			t.Errorf("%s: through the reader of one pom %q; asked directly %q", c.what, pipeline, direct)
		}
	}
}

// The reader of the text reads a hostile document once, inside the
// deadline, whatever markup in it does not end.
func TestTheTextReaderReadsAHostileDocumentOnce(t *testing.T) {
	const size = pomHostileSize
	const dependency = `<dependency><groupId>g</groupId><artifactId>a</artifactId><version>1</version></dependency>`
	for _, c := range []struct {
		what, doc string
		rows      int
	}{
		{"tags that open a quote and never end", strings.Repeat(`<a "`, size/4), 0},
		{"tags that open a quote, each before a dependency", strings.Repeat(`<a "x>`+dependency, size/(6+len(dependency))), size / (6 + len(dependency))},
		{"opening brackets and nothing else", strings.Repeat("<", size), 0},
		{"openers of sections that never end", strings.Repeat("<![CDATA[", size/9), 0},
		{"openers of instructions that never end", strings.Repeat("<?x ", size/4), 0},
		{"openers of sections that never end, each before a dependency", strings.Repeat("<![CDATA["+dependency, size/(9+len(dependency))), size / (9 + len(dependency))},
		{"sections alternating with dependencies", strings.Repeat("<![CDATA[<dependency>]]>"+dependency, size/(24+len(dependency))), size / (24 + len(dependency))},
		{"properties blocks, each in a section", strings.Repeat("<![CDATA[<properties><v>1</v></properties>]]>", size/45) + dependency, 1},
		{"properties blocks", strings.Repeat("<properties><v>1</v></properties>", size/33) + dependency, 1},
		{"profiles, each with an activation", strings.Repeat("<profile><activation><activeByDefault>true</activeByDefault></activation></profile>", size/82) + dependency, 1},
		{"plugins nested to the end", strings.Repeat("<plugin>", size/8) + dependency, 1},
	} {
		start := time.Now()
		deps, _ := parsePomVersions(c.doc, pomProfileEnv{})
		// The time is judged only without the race detector
		// (pomHostileDeadline says why and where).
		if took := time.Since(start); !raceEnabled && took > pomHostileDeadline {
			t.Errorf("%s: %v for %d bytes, more than %v", c.what, took, len(c.doc), pomHostileDeadline)
		}
		if len(deps) != c.rows {
			t.Errorf("%s: %d rows, want %d", c.what, len(deps), c.rows)
		}
	}
}
