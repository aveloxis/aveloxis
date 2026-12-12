// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 33, F1: two merged contexts that agree on every merged field but
// have other parts are two contexts. z is built by t1 (-Dx=1) and t2
// (-Dx=2), a by t3 and t4 (-Dx=3, -Dx=4): both merge to "x not known",
// and c's profile on x=1 is on for t1 alone. With 30 more contexts the
// merged reading answers; z is withheld and a is 1.0 whichever is read
// first.
func TestMergedContextsWithOtherPartsAreTwo(t *testing.T) {
	files := map[string]string{
		"c/pom.xml": hRoot("c", hProps("v", "1.0"), hProfiles(hProfile("k", "<property><name>x</name><value>1</value></property>", hProps("v", "2.0")))),
		"z/pom.xml": hChild("c", "../c/pom.xml", "zq", hDeps(r4dep("g", "d1", "${v}"))),
		"a/pom.xml": hChild("c", "../c/pom.xml", "aq", hDeps(r4dep("g", "d2", "${v}"))),
	}
	for i := 1; i <= 4; i++ {
		module := "../a"
		if i < 3 {
			module = "../z"
		}
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("r%d", i), hModules(module))
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = fmt.Sprintf("-Dx=%d\n", i)
	}
	for i := 0; i < pomChainLimit-2; i++ {
		files[fmt.Sprintf("u%02d/pom.xml", i)] = hRoot(fmt.Sprintf("u%d", i))
		files[fmt.Sprintf("u%02d/.mvn/maven.config", i)] = fmt.Sprintf("-Dz%d\n", i)
	}
	r29Check(t, []r29Case{
		{"z", files, "z/pom.xml", "g:d1=|" + model.VersionReasonProfileNotDetermined},
		{"a", files, "a/pom.xml", "g:d2=1.0|"},
	})
}

// Review 33, F4: an unknown part is matched against each root's reach.
// y07: mb (t:b) and mc (t:c) each have a version a jdk profile decides,
// and the poms they could be (t:b:1, t:c:1) are not in t's reach: t is
// built (q/m 7.0). Two poms both of an unknown version and the same group
// and artifact may be one: open, withheld.
//
// Review 35, H1 (the coordinator's decision): a property part of a pom
// whose chain has a gap is unknown, whatever sets it. A KNOWN DIFFERENCE,
// over-withholding: where t's -D or the pom itself sets the property, Maven
// builds t (1.9, or refuses for the pom's own 1), and the reader withholds.
// Review 33's F5 narrowed it and stored wrong versions: review 35's g01
// and g25 (the missing parent sets the PROPERTY parent.version or
// parent.groupId: Maven 1.9 and 25.9) and g03, g04 and g08 (an off profile
// of the pom, a -D holding a reference the parent resolves, a bare
// parent.groupId: Maven refuses t). Each is withheld here.
func TestUnknownCoordinatesAreMatchedInTheReach(t *testing.T) {
	jdkVersion := func(artifact, name string) string {
		return hPom("<groupId>t</groupId><artifactId>"+artifact+"</artifactId><version>${"+name+"}</version>", hProps("v", "7.0", name, "1"),
			hProfiles(hProfile("j", "<jdk>[11,)</jdk>", hProps(name, "2"))), hDeps(r4dep("g", artifact, "${v}")))
	}
	y07 := func(second string) map[string]string {
		return map[string]string{
			"t/pom.xml": hRoot("rt", hModules("../q", "../mb", "../mc")), "q/.mvn/maven.config": "-Dv=7.2\n", "q/pom.xml": hRoot("q", hModules("../m")),
			"m/pom.xml": r29Module("m", "7.0"), "mb/pom.xml": jdkVersion("b", "rv"), "mc/pom.xml": jdkVersion(second, "rc"),
			"o/pom.xml": hPom(hID("b"), hProps("v", "7.5"), hDeps(r4dep("g", "b", "${v}"))), "oc/pom.xml": hPom(hID("c"), hProps("v", "7.6"), hDeps(r4dep("g", "c", "${v}"))),
		}
	}
	gone := func(parts ...string) string {
		return hPom("<parent><groupId>gone</groupId><artifactId>gone</artifactId><version>1</version><relativePath/></parent><groupId>t</groupId><artifactId>m</artifactId><version>${rv}</version>",
			hProps(append([]string{"v", "1.0"}, parts...)...), hDeps(r4dep("g", "m", "${v}")))
	}
	withheld := "g:m=|" + model.VersionReasonValueNotRead
	r29Check(t, []r29Case{
		{"y07", y07("c"), "m/pom.xml", "g:m=7.0|"},
		{"both unknown", y07("b"), "m/pom.xml", withheld},
		{"gap, -D", r30Pair("-Drv=2\n-Dv=1.9\n", gone()), "m1/pom.xml", withheld},
		{"gap, own 2", r30Pair("-Dv=1.9\n", gone("rv", "2")), "m1/pom.xml", withheld},
		{"gap, own 1", r30Pair("-Dv=1.9\n", gone("rv", "1")), "m1/pom.xml", withheld},
		{"gap, a parent's", r30Pair("-Dv=1.9\n", gone()), "m1/pom.xml", withheld},
		{"g01", r35Gap("-Dv=1.9\n", "rg01", "<groupId>t</groupId>", "${parent.version}"), "m1/pom.xml", withheld},
		{"g25", r35Gap("-Dv=1.9\n", "t", "<groupId>${parent.groupId}</groupId>", "1"), "m1/pom.xml", withheld},
		{"g03", r35Gap("-Dv=1.9\n", "rg03", "<groupId>t</groupId>", "${rv}", hProfiles(hProfile("o", hProperty("never_set_zz", ""), hProps("rv", "2")))), "m1/pom.xml", withheld},
		{"g04", r35Gap("-Drv=${zz}\n-Dv=1.9\n", "rg04", "<groupId>t</groupId>", "${rv}"), "m1/pom.xml", withheld},
		{"g08", r35Gap("-Dv=1.9\n", "rg08", "<groupId>${parent.groupId}</groupId>", "1"), "m1/pom.xml", withheld},
	})
}

// r35Gap is t listing m1 (t:m:1) and m2, a pom whose parent (of the group
// given, artifact gone) is in no tree, with the group element and version
// given and more parts.
func r35Gap(config, parentGroup, group, version string, more ...string) map[string]string {
	m2 := hPom("<parent><groupId>"+parentGroup+"</groupId><artifactId>gone</artifactId><version>1</version><relativePath/></parent>"+group+"<artifactId>m</artifactId><version>"+version+"</version>",
		hProps("v", "1.0"), strings.Join(more, ""), hDeps(r4dep("g", "m", "${v}")))
	return r30Pair(config, m2)
}
