// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "strings"

// The poms of the PomOwnCoordinates tests. Each was given to Maven 3.10.3,
// offline, as a module beside a parent pom org.example.f8:parent:1.0 (the
// keycloak one beside org.keycloak:keycloak-parent:999.0.0-SNAPSHOT, the
// external-parent one with org.example.ext:ext-parent:1.0 in the local
// repository), with "mvn -o -B validate". maven is what Maven printed: the
// project line of the build ("< group:artifact >"), or the reason it gave
// for refusing the pom. Each pom here is byte for byte the one Maven read.
//
// Why a pom of these tables has no name is in pomOwnWhy, by the row's name.

type pomOwnCase struct {
	name, what, maven string
	pom               string
	group, artifact   string
	ok                bool
}

// pomCaseWide is an ASCII text in an encoding of a fixed width, two bytes a
// character (UTF-16) or four (UTF-32), the low byte last when bigEndian.
// The byte-order mark, where a case has one, is written in the row.
func pomCaseWide(width int, bigEndian bool, text string) string {
	var b strings.Builder
	for i := 0; i < len(text); i++ {
		unit := make([]byte, width)
		if bigEndian {
			unit[width-1] = text[i]
		} else {
			unit[0] = text[i]
		}
		b.Write(unit)
	}
	return b.String()
}

// pomOwnNamed: Maven names the project, and the reader gives the same name.
var pomOwnNamed = []pomOwnCase{
	{name: "keycloak", what: `a module that inherits its group; its first dependency has another group`, maven: `< org.keycloak:keycloak-services >`,
		group: "org.keycloak", artifact: "keycloak-services", ok: true, pom: `<?xml version="1.0"?>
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
	{name: "inherit", what: `the same shape with a namespace and a schema location on <project>`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
      <version>3.5.0.Final</version>
    </dependency>
  </dependencies>
</project>
`},
	{name: "owngroup", what: `a module that writes a group of its own beside its parent's`, maven: `< org.example.f8.sub:svc >`,
		group: "org.example.f8.sub", artifact: "svc", ok: true, pom: `<project>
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
		group: "org.example.ext", artifact: "app", ok: true, pom: `<project>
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
	{name: "whitespace", what: `white space and line ends inside the elements`, maven: `< org.example.f8.ws:svc >`,
		group: "org.example.f8.ws", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>
    org.example.f8.ws
  </groupId>
  <artifactId>
	svc
  </artifactId>
  <version>1.0</version>
</project>
`},
	{name: "commentinside", what: `a comment inside each element`, maven: `< org.example.f8.c:svc >`,
		group: "org.example.f8.c", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId><!-- note -->org.example.f8.c</groupId>
  <artifactId>svc<!-- tail --></artifactId>
  <version>1.0</version>
</project>
`},
	{name: "commentedgroup", what: `a groupId and an artifactId inside comments, before the real artifactId`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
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
	{name: "parentafterdeps", what: `<parent> written after <dependencies>`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
      <version>3.5.0.Final</version>
    </dependency>
  </dependencies>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "profilefirst", what: `a profile with a dependency written before the parent and the artifactId`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <profiles>
    <profile>
      <id>p</id>
      <dependencies>
        <dependency>
          <groupId>org.jboss.logging</groupId>
          <artifactId>jboss-logging</artifactId>
          <version>3.5.0.Final</version>
        </dependency>
      </dependencies>
    </profile>
  </profiles>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "artifactafterbuild", what: `the artifactId written after <build>, whose plugin has coordinates of its own`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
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
		group: "org.example.f8.rel", artifact: "svc", ok: true, pom: `<project>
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
	{name: "classifierpackaging", what: `a packaging, and a dependency with a classifier`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
  <packaging>war</packaging>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
      <version>3.5.0.Final</version>
      <classifier>sources</classifier>
    </dependency>
  </dependencies>
</project>
`},
	{name: "bom", what: `a pom of packaging pom that only manages dependencies`, maven: `< org.example.f8.bom:the-bom >`,
		group: "org.example.f8.bom", artifact: "the-bom", ok: true, pom: `<project>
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
	{name: "attrs", what: `attributes on <project>`, maven: `< org.example.f8.attr:svc >`,
		group: "org.example.f8.attr", artifact: "svc", ok: true, pom: `<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd" child.project.url.inherit.append.path="false">
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.attr</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "attrgt", what: `an attribute on <groupId> whose value holds a >`, maven: `< org.example.f8.attr:svc >`,
		group: "org.example.f8.attr", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId note="a>b">org.example.f8.attr</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "parenttagspace", what: `white space inside the tags of <parent> and <artifactId>`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent >
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent >
  <artifactId >svc</artifactId >
</project>
`},
	{name: "cdata", what: `a group written as a CDATA section`, maven: `< org.example.f8.cd:svc >`,
		group: "org.example.f8.cd", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId><![CDATA[org.example.f8.cd]]></groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "cdatacomment", what: `CDATA sections that hold the two ends of a comment, around the group`, maven: `< org.example.f8.cc:svc >`,
		group: "org.example.f8.cc", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <description><![CDATA[ <!-- ]]></description>
  <groupId>org.example.f8.cc</groupId>
  <name><![CDATA[ --> ]]></name>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "entity", what: `a character reference in the artifactId`, maven: `< org.example.f8.ent:svc-x >`,
		group: "org.example.f8.ent", artifact: "svc-x", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.ent</groupId>
  <artifactId>svc&#45;x</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "doctype", what: `a document type before <project>`, maven: `< org.example.f8.dt:svc >`,
		group: "org.example.f8.dt", artifact: "svc", ok: true, pom: `<?xml version="1.0"?>
<!DOCTYPE project>
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.dt</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "commentbeforedoctype", what: `a comment between the XML declaration and the document type`, maven: `< org.example.f8.cdt:svc >`,
		group: "org.example.f8.cdt", artifact: "svc", ok: true, pom: `<?xml version="1.0"?>
<!-- a comment, then the document type -->
<!DOCTYPE project>
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.cdt</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "textbeforeroot", what: `a comment that holds a groupId, and a processing instruction, before <project>`, maven: `< org.example.f8.hdr:svc >`,
		group: "org.example.f8.hdr", artifact: "svc", ok: true, pom: `<?xml version="1.0"?>
<!-- header comment with <groupId>org.fake</groupId> -->
<?pi something?>
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.hdr</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "nestedproject", what: `a <project> element with coordinates inside a plugin's configuration`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-antrun-plugin</artifactId>
        <version>3.1.0</version>
        <configuration>
          <target>
            <project><groupId>org.inner</groupId><artifactId>inner</artifactId></project>
          </target>
        </configuration>
      </plugin>
    </plugins>
  </build>
</project>
`},
	{name: "byteordermark", what: `a byte-order mark before the XML declaration`, maven: `< org.example.f8.bom8:svc >`,
		group: "org.example.f8.bom8", artifact: "svc", ok: true, pom: "\xef\xbb\xbf<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<project>\n  <modelVersion>4.0.0</modelVersion>\n  <groupId>org.example.f8.bom8</groupId>\n  <artifactId>svc</artifactId>\n  <version>1.0</version>\n</project>\n"},
	{name: "latin1", what: `ISO-8859-1 with an accented letter in a comment`, maven: `< org.example.f8.l1:svc >`,
		group: "org.example.f8.l1", artifact: "svc", ok: true, pom: "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?>\n<project>\n  <!-- caf\xe9 -->\n  <modelVersion>4.0.0</modelVersion>\n  <groupId>org.example.f8.l1</groupId>\n  <artifactId>svc</artifactId>\n  <version>1.0</version>\n</project>\n"},
	{name: "badutf8", what: `declared UTF-8 with a byte that is not UTF-8 in a comment`, maven: `< org.example.f8.bad:svc >`,
		group: "org.example.f8.bad", artifact: "svc", ok: true, pom: "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<project>\n  <!-- caf\xe9 -->\n  <modelVersion>4.0.0</modelVersion>\n  <groupId>org.example.f8.bad</groupId>\n  <artifactId>svc</artifactId>\n  <version>1.0</version>\n</project>\n"},
	{name: "gbk", what: `GBK with two-byte characters in a comment and the description`, maven: `< org.example.f8.gbk:svc >`,
		group: "org.example.f8.gbk", artifact: "svc", ok: true, pom: "<?xml version=\"1.0\" encoding=\"GBK\"?>\n<project>\n  <!-- \xd6\xd0\xce\xc4 -->\n  <modelVersion>4.0.0</modelVersion>\n  <groupId>org.example.f8.gbk</groupId>\n  <artifactId>svc</artifactId>\n  <version>1.0</version>\n  <description>\xd6\xd0\xce\xc4</description>\n</project>\n"},
	{name: "shortcomment3", what: `a comment opened <!--> around a groupId, closed later: the groupId is commented out`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <!--> <groupId>org.fake</groupId> -->
  <artifactId>svc</artifactId>
</project>
`},
	{name: "shortcomment4", what: `a comment opened <!---> around a groupId, closed later: the groupId is commented out`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <!---> <groupId>org.fake</groupId> -->
  <artifactId>svc</artifactId>
</project>
`},
	{name: "shortcommentincdata", what: `a CDATA section that holds the text <!-->, in the description`, maven: `< org.example.f8.sc:svc >`,
		group: "org.example.f8.sc", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.sc</groupId><artifactId>svc</artifactId><version>1.0</version><description><![CDATA[ <!--> ]]></description></project>
`},
	{name: "shortcommentincomment", what: `a comment that holds the texts <?> and <!- ->`, maven: `< org.example.f8.si:svc >`,
		group: "org.example.f8.si", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.si</groupId><artifactId>svc</artifactId><version>1.0</version><!-- see <?> and <!- -> --></project>
`},
	{name: "prologshortcomment", what: `a comment opened <!--> before the root, around a whole project of another name`, maven: `< org.example.f8.real:svc >`,
		group: "org.example.f8.real", artifact: "svc", ok: true, pom: `<!--> <project><modelVersion>4.0.0</modelVersion><groupId>org.fake</groupId><artifactId>fake</artifactId><version>1.0</version></project> -->
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.real</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "prologshortcomment4", what: `a comment opened <!---> before the root, around a whole project of another name`, maven: `< org.example.f8.real4:svc >`,
		group: "org.example.f8.real4", artifact: "svc", ok: true, pom: `<!---> <project><modelVersion>4.0.0</modelVersion><groupId>org.fake</groupId><artifactId>fake</artifactId><version>1.0</version></project> -->
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.real4</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "emptycomment", what: `an empty comment, <!---->, before the group`, maven: `< org.example.f8.ec:svc >`,
		group: "org.example.f8.ec", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><!----><groupId>org.example.f8.ec</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "parentcommentgroup", what: `a groupId inside a comment inside <parent>, before the real one; the first dependency has another group`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><parent><!-- <groupId>org.fake</groupId> --><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>1.0</version></dependency></dependencies></project>
`},
	{name: "commentafterroot", what: `a comment and an instruction after </project>`, maven: `< org.example.f8.ca:svc >`,
		group: "org.example.f8.ca", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.ca</groupId><artifactId>svc</artifactId><version>1.0</version></project>
<!-- end -->
<?pi x?>
`},
	{name: "piafterroot", what: `an instruction after </project>`, maven: `< org.example.g2:svc >`,
		group: "org.example.g2", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project>
<?pi x?>
`},
	{name: "doctypeemptysubset", what: `a document type with an empty internal subset`, maven: `< org.example.f8.de:svc >`,
		group: "org.example.f8.de", artifact: "svc", ok: true, pom: `<!DOCTYPE project [ ]>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.de</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "bomthenspace", what: `a byte-order mark, then a line end, then the root`, maven: `< org.example.f8.bs:svc >`,
		group: "org.example.f8.bs", artifact: "svc", ok: true, pom: "\xef\xbb\xbf\n<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.bs</groupId><artifactId>svc</artifactId><version>1.0</version></project>\n"},
	{name: "utf16le", what: `UTF-16, little-endian, with its byte-order mark`, maven: `< org.example.f8.u16:svc >`,
		group: "org.example.f8.u16", artifact: "svc", ok: true, pom: "\xff\xfe" + pomCaseWide(2, false, `<?xml version="1.0" encoding="UTF-16"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
	{name: "utf16be", what: `UTF-16, big-endian, with its byte-order mark`, maven: `< org.example.f8.u16:svc >`,
		group: "org.example.f8.u16", artifact: "svc", ok: true, pom: "\xfe\xff" + pomCaseWide(2, true, `<?xml version="1.0" encoding="UTF-16"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
	{name: "utf16inherit", what: `UTF-16 with its byte-order mark: a module that inherits its group, with a dependency of another group`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: "\xff\xfe" + pomCaseWide(2, false, `<?xml version="1.0" encoding="UTF-16"?>
<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>1.0</version></dependency></dependencies></project>
`)},
	{name: "utf16twomarks", what: `UTF-16 with its byte-order mark written twice`, maven: `< org.example.g2.u16:svc >`,
		group: "org.example.g2.u16", artifact: "svc", ok: true, pom: "\xff\xfe\xff\xfe" + pomCaseWide(2, false, `<?xml version="1.0" encoding="UTF-16"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
	{name: "parentinconfigtoo", what: `a parent, and two <parent> elements with groups inside a plugin's configuration`, maven: `< org.example.f8:svc >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><build><plugins><plugin><artifactId>maven-jar-plugin</artifactId><version>3.4.2</version><configuration><parent><groupId>org.cfgparent</groupId><artifactId>cfgp</artifactId></parent><parent><groupId>org.cfgparent2</groupId></parent></configuration></plugin></plugins></build></project>
`},
	{name: "pidigitname", what: `an instruction whose name starts with a digit`, maven: `< org.example.g2:svc >`,
		group: "org.example.g2", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><?1x y?></project>
`},
	{name: "pidashname", what: `an instruction whose name starts with a dash`, maven: `< org.example.g2:svc >`,
		group: "org.example.g2", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><?-x y?></project>
`},
}

// pomOwnNotDecided: Maven names the project, and the reader gives no name.
// These are the known differences in that direction:
//
//   - a coordinate written with a property is not worked out here;
//   - a coordinate that starts with a dot or a dash, and a name longer than
//     pkgid.MaxNameBytes, are no name by the grammar the dependency
//     inventory uses (pkgid.ValidName);
//   - a document type is taken to end at its first >, so one that declares
//     something of its own leaves text before the root;
//   - of a UTF-8 file one byte-order mark is passed over, and a second is
//     text before the root;
//   - UTF-16 is decoded when a byte-order mark says so, and not without one.
var pomOwnNotDecided = []pomOwnCase{
	{name: "propgroup", what: `a group written as a property the pom sets`, maven: `< org.example.prop:svc >, with: 'groupId' contains an expression but should be a constant`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>${my.group}</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
  <properties><my.group>org.example.prop</my.group></properties>
</project>
`},
	{name: "propartifact", what: `an artifactId written with a property the pom sets`, maven: `< org.example.f8:svc-core >, with: 'artifactId' contains an expression but should be a constant`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8</groupId>
  <artifactId>svc-${suffix}</artifactId>
  <version>1.0</version>
  <properties><suffix>core</suffix></properties>
</project>
`},
	{name: "parentref", what: `a group written ${project.parent.groupId}`, maven: `< org.example.f8:svc >, with: 'groupId' contains an expression but should be a constant`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <groupId>${project.parent.groupId}</groupId>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "leadingdash", what: `an artifactId that starts with a dash`, maven: `< org.example.f8:-svc >`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8</groupId>
  <artifactId>-svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "leadingdot", what: `a group that starts with a dot`, maven: `< .org.example.f8:svc >`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>.org.example.f8</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "doctypeunusedentity", what: `a document type that declares an entity nothing uses`, maven: `< org.example.f8.du:svc >`,
		group: "", artifact: "", ok: false, pom: `<!DOCTYPE project [ <!ENTITY g "x"> ]>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.du</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "doctypesubsetcomment", what: `a document type whose internal subset holds a comment with a >`, maven: `< org.example.f8.dc:svc >`,
		group: "", artifact: "", ok: false, pom: `<!DOCTYPE project [ <!-- a > b --> ]>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.dc</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "twoboms", what: `two byte-order marks before the root`, maven: `< org.example.f8.bb:svc >`,
		group: "", artifact: "", ok: false, pom: "\xef\xbb\xbf\xef\xbb\xbf<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.bb</groupId><artifactId>svc</artifactId><version>1.0</version></project>\n"},
	{name: "longartifact", what: `an artifactId of 2,800 letters: longer than the grammar's bound`, maven: `< org.example.f8:(the 2,800 letters) >`,
		group: "", artifact: "", ok: false, pom: "<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8</groupId><artifactId>" + strings.Repeat("a", 2800) + "</artifactId><version>1.0</version></project>\n"},
	{name: "utf16lenobom", what: `UTF-16, little-endian, with no byte-order mark`, maven: `< org.example.f8.u16:svc >`,
		group: "", artifact: "", ok: false, pom: pomCaseWide(2, false, `<?xml version="1.0" encoding="UTF-16"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
	{name: "utf16benomark", what: `UTF-16, big-endian, with no byte-order mark`, maven: `< org.example.g2.u16:svc >`,
		group: "", artifact: "", ok: false, pom: pomCaseWide(2, true, `<?xml version="1.0" encoding="UTF-16"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
}

// pomOwnRefused: Maven refuses the pom, and the reader gives no name.
//
// Among them are the poms whose name would be a guess: an element the name
// is read from written twice (a second groupId or artifactId of the
// project, a second parent, a second groupId of the parent), anything but
// white space, comments and instructions after the root (a second root,
// words, a CDATA section), and an instruction with no name, which may end
// in two places.
var pomOwnRefused = []pomOwnCase{
	{name: "selfref", what: `a group written ${project.groupId}`, maven: `Detected the following recursive expression cycle in 'project.groupId'; 'groupId' is missing`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <groupId>${project.groupId}</groupId>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "nogroup", what: `no group and no parent; the first dependency has a group`, maven: `'groupId' is missing`,
		group: "", artifact: "", ok: false, pom: `<project>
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
		group: "", artifact: "", ok: false, pom: `<project>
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
	{name: "emptygroup", what: `<groupId></groupId> beside a parent: an empty group is not inherited`, maven: `'groupId' is missing`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <groupId></groupId>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "emptygroupslash", what: `<groupId/> beside a parent`, maven: `'groupId' is missing`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <groupId/>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "parentpropgroup", what: `the parent's group written as a property`, maven: `Non-resolvable parent POM for ${pg}:svc:1.0`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>${pg}</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
  <properties><pg>org.example.f8</pg></properties>
</project>
`},
	{name: "parentnogroup", what: `a parent with no group, and no group of the pom's own`, maven: `'parent.groupId' is missing`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "nsprefix", what: `a namespace prefix on every element`, maven: `Expected root element 'project' but found 'm:project'`,
		group: "", artifact: "", ok: false, pom: `<m:project xmlns:m="http://maven.apache.org/POM/4.0.0">
  <m:modelVersion>4.0.0</m:modelVersion>
  <m:groupId>org.example.f8.ns</m:groupId>
  <m:artifactId>svc</m:artifactId>
  <m:version>1.0</m:version>
</m:project>
`},
	{name: "notproject", what: `a root element that is not <project>`, maven: `Expected root element 'project' but found 'settings'`,
		group: "", artifact: "", ok: false, pom: `<settings>
  <groupId>org.example.f8.np</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</settings>
`},
	{name: "spaceinvalue", what: `a group with a space in it`, maven: `'groupId' with value 'org example' does not match a valid id pattern`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org example</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "atplaceholder", what: `a group that is a template placeholder`, maven: `'groupId' with value '@project.groupId@' does not match a valid id pattern`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>@project.groupId@</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "slashinvalue", what: `an artifactId with a slash`, maven: `'artifactId' with value 'svc/x' does not match a valid id pattern`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8</groupId>
  <artifactId>svc/x</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "coloninvalue", what: `an artifactId with a colon`, maven: `'artifactId' with value 'svc:x' does not match a valid id pattern`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8</groupId>
  <artifactId>svc:x</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "unicodevalue", what: `a group with a letter that is not ASCII`, maven: `'groupId' with value (the group) does not match a valid id pattern`,
		group: "", artifact: "", ok: false, pom: "<project>\n  <modelVersion>4.0.0</modelVersion>\n  <groupId>org.ex\xc3\xa4mple.f8</groupId>\n  <artifactId>svc</artifactId>\n  <version>1.0</version>\n</project>\n"},
	{name: "doctypesubset", what: `a document type that declares an entity, used as the group`, maven: `could not resolve entity named 'g'`,
		group: "", artifact: "", ok: false, pom: `<?xml version="1.0"?>
<!DOCTYPE project [<!ENTITY g "org.example.f8.dtd">]>
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>&g;</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "doctypesystem", what: `a document type whose system identifier holds a >`, maven: `only whitespace content allowed before start tag and not b`,
		group: "", artifact: "", ok: false, pom: `<?xml version="1.0"?>
<!DOCTYPE project SYSTEM "a>b.dtd">
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.sys</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "emptyroot", what: `<project/> and nothing else`, maven: `'groupId' is missing; 'artifactId' is missing`,
		group: "", artifact: "", ok: false, pom: `<project/>
`},
	{name: "textinprolog", what: `words before <project>`, maven: `only whitespace content allowed before start tag`,
		group: "", artifact: "", ok: false, pom: `Licensed under something.
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.txt</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "markupinvalue", what: `an element inside the group`, maven: `TEXT must be immediately followed by END_TAG and not START_TAG`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.<b>example</b></groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "strayclosers", what: `two end tags that close nothing, before a dependency; no group of the pom's own`, maven: `end tag name </x> must match start tag name <dependencies>`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
  <dependencies></x></y>
    <dependency>
      <groupId>org.jboss.logging</groupId>
      <artifactId>jboss-logging</artifactId>
    </dependency>
  </dependencies>
</project>
`},
	{name: "unclosed", what: `a document that ends inside a dependency`, maven: `no more data available - expected end tags </dependency></dependencies></project>`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.cut</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
  <dependencies>
    <dependency>
      <groupId>org.jboss.logging</groupId>
`},
	{name: "dupgroup", what: `two groupId elements: which of the two is the group is a guess`, maven: `Duplicated tag: 'groupId'`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.one</groupId>
  <groupId>org.example.f8.two</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "tworoots", what: `a second <project> after the first`, maven: `start tag not allowed in epilog`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>svc</artifactId>
</project>
<project>
  <groupId>org.second</groupId>
  <artifactId>second</artifactId>
</project>
`},
	{name: "trailingtext", what: `words after </project>`, maven: `in epilog non whitespace content is not allowed`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.tt</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
trailing words
`},
	{name: "dupartifact", what: `two artifactId elements of two names`, maven: `Duplicated tag: 'artifactId'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><artifactId>other</artifactId></project>
`},
	{name: "dupsame", what: `two artifactId elements of one name`, maven: `Duplicated tag: 'artifactId'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId><artifactId>svc</artifactId></project>
`},
	{name: "dupemptygroup", what: `an empty groupId element, then a second with a group`, maven: `Duplicated tag: 'groupId'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId/><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "twoparents", what: `two parent elements; the pom writes no group`, maven: `Duplicated tag: 'parent'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><parent><groupId>org.second</groupId><artifactId>second</artifactId><version>1.0</version></parent><artifactId>svc</artifactId></project>
`},
	{name: "dupgroupinparent", what: `two groupId elements inside <parent>; the pom writes no group`, maven: `Duplicated tag: 'groupId'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><groupId>org.second</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId></project>
`},
	{name: "owngroupdupparentgroup", what: `two groupId elements inside <parent>, beside a group of the pom itself`, maven: `Duplicated tag: 'groupId'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><groupId>org.second</groupId><artifactId>parent</artifactId><version>1.0</version></parent><groupId>org.example.g2</groupId><artifactId>svc</artifactId></project>
`},
	{name: "balancedbyname", what: `tags that balance in number and not in name, around the coordinates of a dependency`, maven: `Non-parseable POM: Unrecognised tag: 'br'`,
		group: "", artifact: "", ok: false, pom: `<project><br><dependencies><dependency></x></y></z><groupId>org.evil</groupId><artifactId>evil-art</artifactId><q><q></dependency></dependencies></project>
`},
	{name: "swappedclosers", what: `two end tags in the wrong order, after the coordinates`, maven: `Non-parseable POM: Unrecognised tag: 'a'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.sw</groupId><artifactId>svc</artifactId><version>1.0</version><a><b></a></b></project>
`},
	{name: "closerthenroot", what: `an end tag before the root, which is not <project>`, maven: `expected start tag name and not /`,
		group: "", artifact: "", ok: false, pom: `</pom><pom><project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.cr</groupId><artifactId>svc</artifactId><version>1.0</version></project></pom>
`},
	{name: "cdatabeforeroot", what: `a CDATA section before the root`, maven: `unexpected markup <![`,
		group: "", artifact: "", ok: false, pom: `<![CDATA[x]]><project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.cb</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "cdataafterroot", what: `a CDATA section after </project>`, maven: `unexpected markup <![`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project><![CDATA[x]]>
`},
	{name: "elementafterroot", what: `an empty element after </project>`, maven: `start tag not allowed in epilog but got x`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project><x/>
`},
	{name: "wrapped", what: `a <project> inside another root`, maven: `Expected root element 'project' but found 'pom'`,
		group: "", artifact: "", ok: false, pom: `<pom><project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.w</groupId><artifactId>svc</artifactId><version>1.0</version></project></pom>
`},
	{name: "nsrootplain", what: `a namespace prefix on the root alone; its children are written plain`, maven: `Expected root element 'project' but found 'm:project'`,
		group: "", artifact: "", ok: false, pom: `<m:project xmlns:m="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.nr</groupId><artifactId>svc</artifactId><version>1.0</version></m:project>
`},
	{name: "doctypelower", what: `a document type written in lower case`, maven: `unexpected markup <!d`,
		group: "", artifact: "", ok: false, pom: `<!doctype project>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.dl</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "velement", what: `the group written inside an element named v`, maven: `parser must be on START_TAG or TEXT to read text`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId><v>org.example.f8.v</v></groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "utf32", what: `UTF-32, little-endian, with its byte-order mark`, maven: `only whitespace content allowed before start tag and not \u0`,
		group: "", artifact: "", ok: false, pom: "\xff\xfe\x00\x00" + pomCaseWide(4, false, `<?xml version="1.0" encoding="UTF-32"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.f8.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
	{name: "utf32be", what: `UTF-32, big-endian, with its byte-order mark`, maven: `only whitespace content allowed before start tag and not \u0`,
		group: "", artifact: "", ok: false, pom: "\x00\x00\xfe\xff" + pomCaseWide(4, true, `<?xml version="1.0" encoding="UTF-32"?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2.u16</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`)},
	{name: "twoparentssecondnogroup", what: `two parent elements, the second with no group; the pom writes no group`, maven: `Duplicated tag: 'parent'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><parent><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId></project>
`},
	{name: "twoparentsfirstnogroup", what: `two parent elements, the first with no group; the pom writes no group`, maven: `Duplicated tag: 'parent'`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><artifactId>parent</artifactId><version>1.0</version></parent><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><artifactId>svc</artifactId></project>
`},
	{name: "shortpi", what: `an instruction opened <?> around a groupId: where it ends is a guess`, maven: `processing instruction PITarget name not found`,
		group: "", artifact: "", ok: false, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <?> <groupId>org.fake</groupId> <?x ?>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "pishortgroup", what: `an instruction opened <?> before a groupId, and a second instruction behind it; the pom writes no other group`, maven: `processing instruction PITarget name not found`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><version>1.0</version></parent><?><groupId>org.fake</groupId><?x ?><artifactId>svc</artifactId></project>
`},
	{name: "pishortprolog", what: `an instruction opened <?> before the root, around a whole project of another name`, maven: `processing instruction PITarget name not found`,
		group: "", artifact: "", ok: false, pom: `<?> <project><modelVersion>4.0.0</modelVersion><groupId>org.fake</groupId><artifactId>fake</artifactId><version>1.0</version></project> ?>
<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "pishortafterroot", what: `an instruction opened <?> after the root`, maven: `processing instruction PITarget name not found`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version></project>
<?> ?>
`},
	{name: "piquestion", what: `an instruction written <??>`, maven: `processing instruction PITarget name not found`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><??></project>
`},
	{name: "piquestionname", what: `an instruction with a second question mark before its name`, maven: `processing instruction PITarget name not found`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><??x y?></project>
`},
	{name: "pispacename", what: `an instruction with a space before its name`, maven: `processing instruction PITarget must be exactly after <? and not white space character`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><? x?></project>
`},
	{name: "pitabname", what: `an instruction with a tab before its name`, maven: `processing instruction PITarget must be exactly after <? and not white space character`,
		group: "", artifact: "", ok: false, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><?	x?></project>
`},
}

// pomOwnKnownDifferences: Maven refuses the pom for a reason this reader does
// not look for, and the reason leaves no doubt about the name: an element
// Maven does not know, an XML 1.1 declaration, empty lines before the XML
// declaration, an entity Maven does not define in another element, a
// comment that holds two dashes (it is passed over to its own end, as
// Maven's parser passes over it before it refuses the pom), and a second
// copy of an element the name is not read from. What the reader gives is
// only what the project's own elements say.
var pomOwnKnownDifferences = []pomOwnCase{
	{name: "mixedcase", what: `a <GroupId> element Maven does not know, beside a parent`, maven: `Unrecognised tag: 'GroupId'`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <GroupId>org.example.f8.mixed</GroupId>
  <artifactId>svc</artifactId>
</project>
`},
	{name: "xml11", what: `an XML 1.1 declaration`, maven: `only 1.0 is supported as <?xml version not '1.1'`,
		group: "org.example.f8.x11", artifact: "svc", ok: true, pom: `<?xml version="1.1" encoding="UTF-8"?>
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.x11</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "leadingnewline", what: `empty lines before the XML declaration`, maven: `processing instruction can not have PITarget with reserved xml name`,
		group: "org.example.f8.nl", artifact: "svc", ok: true, pom: `

<?xml version="1.0" encoding="UTF-8"?>
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.nl</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
</project>
`},
	{name: "htmlentity", what: `an entity Maven does not define, in the description`, maven: `could not resolve entity named 'bogus'`,
		group: "org.example.f8.he", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.f8.he</groupId>
  <artifactId>svc</artifactId>
  <version>1.0</version>
  <description>a&nbsp;b &copy; &bogus;</description>
</project>
`},
	{name: "shortcomment", what: `a comment opened <!--> around a groupId, with a second comment opener inside it: one comment to its end`, maven: `in comment after two dashes (--) next character must be >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <!--> <groupId>org.fake</groupId> <!-- -->
  <artifactId>svc</artifactId>
</project>
`},
	{name: "shortcomment2", what: `a comment opened <!---> around a groupId, with a second comment opener inside it: one comment to its end`, maven: `in comment after two dashes (--) next character must be >`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.f8</groupId>
    <artifactId>parent</artifactId>
    <version>1.0</version>
  </parent>
  <!---> <groupId>org.fake</groupId> <!-- -->
  <artifactId>svc</artifactId>
</project>
`},
	{name: "dashcomment", what: `a comment decorated with a third dash at each end`, maven: `in comment after two dashes (--) next character must be > not -`,
		group: "org.example.f8.dc2", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><!--- decorated ---><groupId>org.example.f8.dc2</groupId><artifactId>svc</artifactId><version>1.0</version></project>
`},
	{name: "dupversion", what: `two version elements: the name is not read from them`, maven: `Duplicated tag: 'version'`,
		group: "org.example.g2", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><version>2.0</version></project>
`},
	{name: "dupparentartifact", what: `two artifactId elements inside <parent>: the name is not read from them`, maven: `Duplicated tag: 'artifactId'`,
		group: "org.example.f8", artifact: "svc", ok: true, pom: `<project><modelVersion>4.0.0</modelVersion><parent><groupId>org.example.f8</groupId><artifactId>parent</artifactId><artifactId>other</artifactId><version>1.0</version></parent><artifactId>svc</artifactId></project>
`},
}

// pomOwnWhy is why each pom of pomOwnNotDecided and pomOwnRefused has no
// name, by the row's name.
var pomOwnWhy = map[string]PomNoName{
	// pomOwnNotDecided
	"propgroup":            PomProperty,
	"propartifact":         PomProperty,
	"parentref":            PomProperty,
	"leadingdash":          PomNotAPackageName,
	"leadingdot":           PomNotAPackageName,
	"longartifact":         PomNotAPackageName,
	"doctypeunusedentity":  PomNotWellFormed,
	"doctypesubsetcomment": PomNotWellFormed,
	"twoboms":              PomNotWellFormed,
	"utf16lenobom":         PomNotDecodable,
	"utf16benomark":        PomNotDecodable,
	// pomOwnRefused
	"selfref":                 PomProperty,
	"parentpropgroup":         PomProperty,
	"nogroup":                 PomNoCoordinates,
	"noartifact":              PomNoCoordinates,
	"emptygroup":              PomNoCoordinates,
	"emptygroupslash":         PomNoCoordinates,
	"parentnogroup":           PomNoCoordinates,
	"emptyroot":               PomNoCoordinates,
	"nsprefix":                PomNotAProject,
	"notproject":              PomNotAProject,
	"wrapped":                 PomNotAProject,
	"nsrootplain":             PomNotAProject,
	"doctypelower":            PomNotAProject,
	"spaceinvalue":            PomNotAPackageName,
	"atplaceholder":           PomNotAPackageName,
	"slashinvalue":            PomNotAPackageName,
	"coloninvalue":            PomNotAPackageName,
	"unicodevalue":            PomNotAPackageName,
	"markupinvalue":           PomNotAPackageName,
	"velement":                PomNotAPackageName,
	"doctypesubset":           PomNotWellFormed,
	"doctypesystem":           PomNotWellFormed,
	"textinprolog":            PomNotWellFormed,
	"strayclosers":            PomNotWellFormed,
	"unclosed":                PomNotWellFormed,
	"tworoots":                PomNotWellFormed,
	"trailingtext":            PomNotWellFormed,
	"balancedbyname":          PomNotWellFormed,
	"swappedclosers":          PomNotWellFormed,
	"closerthenroot":          PomNotWellFormed,
	"cdatabeforeroot":         PomNotWellFormed,
	"cdataafterroot":          PomNotWellFormed,
	"elementafterroot":        PomNotWellFormed,
	"shortpi":                 PomNotWellFormed,
	"pishortgroup":            PomNotWellFormed,
	"pishortprolog":           PomNotWellFormed,
	"pishortafterroot":        PomNotWellFormed,
	"piquestion":              PomNotWellFormed,
	"piquestionname":          PomNotWellFormed,
	"pispacename":             PomNotWellFormed,
	"pitabname":               PomNotWellFormed,
	"dupgroup":                PomWrittenTwice,
	"dupartifact":             PomWrittenTwice,
	"dupsame":                 PomWrittenTwice,
	"dupemptygroup":           PomWrittenTwice,
	"twoparents":              PomWrittenTwice,
	"twoparentssecondnogroup": PomWrittenTwice,
	"twoparentsfirstnogroup":  PomWrittenTwice,
	"dupgroupinparent":        PomWrittenTwice,
	"owngroupdupparentgroup":  PomWrittenTwice,
	"utf32":                   PomNotDecodable,
	"utf32be":                 PomNotDecodable,
}
