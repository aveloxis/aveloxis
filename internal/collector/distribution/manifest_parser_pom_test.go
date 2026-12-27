// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import "testing"

// The declared name of a pom.xml is the project's own group and artifact,
// as Maven reads them: the group the project writes or, when it writes
// none, its parent's; and the project's own artifactId. Until 0.30.4 it
// was the first <groupId> and the first <artifactId> anywhere in the file
// outside a <parent> block, so a module that inherits its group was named
// with the group of its first dependency or plugin.
//
// Each pom below was given to Maven 3.10.3, offline ("mvn -o -B validate"),
// as a module beside its parent. maven is the project line Maven printed
// ("< group:artifact >") or its reason for refusing the pom; before is the
// name the first-match reader gave. The full set of cases is with the
// reader (internal/manifest, PomOwnCoordinates).
var pomNameCases = []struct {
	name, what, maven string
	before, want      string
	pom               string
}{
	{name: "keycloak", what: `a module that inherits its group; its first dependency has another group`, maven: `< org.keycloak:keycloak-services >`,
		before: `org.jboss.logging:keycloak-services`, want: "org.keycloak:keycloak-services", pom: `<?xml version="1.0"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/maven-v4_0_0.xsd">
    <parent>
        <artifactId>keycloak-parent</artifactId>
        <groupId>org.keycloak</groupId>
        <version>999.0.0-SNAPSHOT</version>
        <relativePath>../pom.xml</relativePath>
    </parent>
    <modelVersion>4.0.0</modelVersion>

    <artifactId>keycloak-services</artifactId>
    <name>Keycloak REST Services</name>
    <description />

    <dependencies>
        <dependency>
            <groupId>org.jboss.logging</groupId>
            <artifactId>jboss-logging</artifactId>
            <version>3.5.0.Final</version>
        </dependency>
        <dependency>
            <groupId>org.keycloak</groupId>
            <artifactId>keycloak-common</artifactId>
            <version>999.0.0-SNAPSHOT</version>
        </dependency>
    </dependencies>
</project>
`},
	{name: "owngroup", what: `a module that writes a group of its own beside its parent's`, maven: `< org.example.f8.sub:svc >`,
		before: `org.example.f8.sub:svc`, want: "org.example.f8.sub:svc", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <groupId>org.example.f8.sub</groupId>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "externalparent", what: `a parent that is not in the repository; the pom writes no group`, maven: `< org.example.ext:app >`,
		before: `org.jboss.logging:app`, want: "org.example.ext:app", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.ext</groupId>
    <artifactId>ext-parent</artifactId>
    <version>1.0</version>
    <relativePath/>
  </parent>
  <artifactId>app</artifactId>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
      <version>3.5.0.Final</version>
    </dependency>
  </dependencies>
</project>
`},
	{name: "artifactafterbuild", what: `the artifactId written after <build>, whose plugin has coordinates of its own`, maven: `< org.example.f8:svc >`,
		before: `org.apache.maven.plugins:maven-jar-plugin`, want: "org.example.f8:svc", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-jar-plugin</artifactId>
        <version>3.4.2</version>
      </plugin>
    </plugins>
  </build>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "relocation", what: `a relocation written before the coordinates`, maven: `< org.example.f8.rel:svc >`,
		before: `org.moved:moved-art`, want: "org.example.f8.rel:svc", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <distributionManagement>
    <relocation>
      <groupId>org.moved</groupId>
      <artifactId>moved-art</artifactId>
    </relocation>
  </distributionManagement>
  <groupId>org.example.f8.rel</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "commentedgroup", what: `a groupId and an artifactId inside comments, before the real artifactId`, maven: `< org.example.f8:svc >`,
		before: `org.fake:fake`, want: "org.example.f8:svc", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <!-- <groupId>org.fake</groupId> -->
  <!-- <artifactId>fake</artifactId> -->
  <artifactId>svc</artifactId>
</project>
`},
	{name: "parenttagspace", what: `white space inside the tags of <parent> and <artifactId>`, maven: `< org.example.f8:svc >`,
		before: `org.example.f8:parent`, want: "org.example.f8:svc", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent >
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent >
  <artifactId >svc</artifactId >
</project>
`},
	{name: "bom", what: `a pom of packaging pom that only manages dependencies`, maven: `< org.example.f8.bom:the-bom >`,
		before: `org.example.f8.bom:the-bom`, want: "org.example.f8.bom:the-bom", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.bom</groupId>
  <artifactId>the-bom</artifactId>
  <version>1.0</version>
  <packaging>pom</packaging>
  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>org.jboss.logging</groupId>
        <artifactId>jboss-logging</artifactId>
        <version>3.5.0.Final</version>
      </dependency>
    </dependencies>
  </dependencyManagement>
</project>
`},
	{name: "propgroup", what: `a group written as a property the pom sets`, maven: `< org.example.prop:svc >, with: 'groupId' contains an expression but should be a constant`,
		before: `${my.group}:svc`, want: "", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>${my.group}</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
  <properties><my.group>org.example.prop</my.group></properties>
</project>
`},
	{name: "nogroup", what: `no group and no parent; the first dependency has a group`, maven: `'groupId' is missing`,
		before: `org.jboss.logging:svc`, want: "", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <artifactId>svc</artifactId>
  <version>1.0</version>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
      <version>3.5.0.Final</version>
    </dependency>
  </dependencies>
</project>
`},
	{name: "noartifact", what: `a parent, no artifactId; the parent and the first dependency have one`, maven: `'artifactId' is missing`,
		before: `org.jboss.logging:jboss-logging`, want: "", pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <artifactId>parent</artifactId>
    <groupId>org.example.f8</groupId>
    <version>1.0</version>
  </parent>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
      <version>3.5.0.Final</version>
    </dependency>
  </dependencies>
</project>
`},
	{name: "notproject", what: `a root element that is not <project>`, maven: `Expected root element 'project' but found 'settings'`,
		before: `org.example.f8.np:svc`, want: "", pom: `<settings>
  <groupId>org.example.f8.np</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</settings>
`},
}

func TestParseManifestNamePomIsTheProjectsOwnCoordinates(t *testing.T) {
	if len(pomNameCases) < 12 {
		t.Fatalf("%d cases: the table lost rows", len(pomNameCases))
	}
	for _, c := range pomNameCases {
		// The scanner hands the repository path; a module pom sits one
		// directory down.
		for _, path := range []string{"pom.xml", "services/pom.xml"} {
			if got := ParseManifestName(path, c.pom); got != c.want {
				t.Errorf("%s as %s (%s): name = %q, want %q. Maven printed: %s. The first-match reader gave %q.",
					c.name, path, c.what, got, c.want, c.maven, c.before)
			}
		}
	}
}

// The case the rule exists for, on its own: the module's group is its
// parent's, never the group of the dependency written first.
func TestParseManifestNamePomModuleInheritsItsParentsGroup(t *testing.T) {
	const module = `<project>
  <parent>
    <groupId>org.keycloak</groupId>
    <artifactId>keycloak-parent</artifactId>
    <version>999.0.0-SNAPSHOT</version>
  </parent>
  <artifactId>keycloak-common</artifactId>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
    </dependency>
  </dependencies>
</project>`
	got := ParseManifestName("common/pom.xml", module)
	if got == "org.jboss.logging:keycloak-common" {
		t.Fatalf("name = %q: the group of the first dependency, with the module's artifactId, names a package that does not exist", got)
	}
	if got != "org.keycloak:keycloak-common" {
		t.Errorf("name = %q, want org.keycloak:keycloak-common (the parent's group, the module's own artifactId)", got)
	}
}

// A name is never made from the text of a property reference, and a pom
// that does not say its group or its artifact has no name. The scanner
// keeps the manifest row with an empty name, as it does for every manifest
// the parsers cannot name.
func TestParseManifestNamePomWithholdsWhatItDoesNotDecide(t *testing.T) {
	for name, pom := range map[string]string{
		"a group written as a property":          `<project><groupId>${project.groupId}</groupId><artifactId>a</artifactId></project>`,
		"an artifactId written with ${revision}": `<project><groupId>org.example</groupId><artifactId>a-${revision}</artifactId></project>`,
		"no group and no parent":                 `<project><artifactId>a</artifactId><dependencies><dependency><groupId>org.other</groupId><artifactId>b</artifactId></dependency></dependencies></project>`,
		"a parent and no artifactId":             `<project><parent><groupId>org.example</groupId><artifactId>parent</artifactId></parent></project>`,
		"not XML":                                `this is not a pom`,
	} {
		if got := ParseManifestName("pom.xml", pom); got != "" {
			t.Errorf("%s: name = %q, want none", name, got)
		}
	}
}
