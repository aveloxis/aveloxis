// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// r37Pair is review 37's shape: t1 and t2, each with its own .mvn files,
// list m1 and m2 (and z, when withZ: both list it), poms whose parent c
// has the profiles given and v=1.0.
func r37Pair(withZ bool, profiles string, t1, t2 map[string]string) map[string]string {
	files := map[string]string{
		"c/pom.xml":  hRoot("c", hProps("v", "1.0"), profiles),
		"m1/pom.xml": hChild("c", "../c/pom.xml", "m1", hDeps(r4dep("g", "d1", "${v}"))),
		"m2/pom.xml": hChild("c", "../c/pom.xml", "m2", hDeps(r4dep("g", "d2", "${v}"))),
	}
	mods := []string{"../m1", "../m2"}
	if withZ {
		files["z/pom.xml"] = hChild("c", "../c/pom.xml", "z", hDeps(r4dep("g", "dz", "${v}")))
	}
	for i, extra := range []map[string]string{t1, t2} {
		modules := []string{mods[i]}
		if withZ {
			modules = append(modules, "../z")
		}
		files[fmt.Sprintf("t%d/pom.xml", i+1)] = hRoot(fmt.Sprintf("r%d", i+1), hModules(modules...))
		for rel, body := range extra {
			files[fmt.Sprintf("t%d/%s", i+1, rel)] = body
		}
	}
	return files
}

// Review 37, N2: a name, a profile id or a jvm.config -D name can hold the
// bytes a signature once used between its fields; length-prefixed, no two
// contexts are taken for one. x01 to x09: t1's command line, joined, reads
// as t2's; each pom is its own build's (Maven 3.10.0), and z, which both
// build to different values, is withheld.
func TestContextsWhoseTextsJoinAlikeAreTwo(t *testing.T) {
	onX := hProfiles(hProfile("x", "", hProps("v", "2.0")))
	onAX := hProfiles(hProfile("p", "<property><name>a</name><value>X</value></property>", hProps("v", "2.0")))
	defaultX := hProfiles(hProfile("x", "<activeByDefault>true</activeByDefault>", hProps("v", "2.0")))
	config := func(text string) map[string]string { return map[string]string{".mvn/maven.config": text} }
	jvm := func(text string) map[string]string { return map[string]string{".mvn/jvm.config": text} }
	y := "yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy"
	notRead := "|" + model.VersionReasonProfileNotDetermined
	var cases []r29Case
	for _, c := range []struct {
		name, m1, m2 string
		profiles     string
		t1, t2       map[string]string
		z            string
	}{
		{"x01", "1.0", "2.0", onX, config("-Px\x02y\n"), config("-Px,y\n"), notRead},
		{"x03", "1.0", "2.0", onAX, config("-Da\x01X\x02k=v\n"), config("-Da=X\n-Dk=v\n"), notRead},
		{"x05", "1.0", "2.0", hProfiles(hProfile(y, "", hProps("v", "2.0"))), config("-P\x07" + fmt.Sprintf("%x", sha256Of(y)) + "\n"), config("-P" + y + "\n"), notRead},
		{"x06", "1.0", "2.0", onX, config("-Pq\x02x\n"), config("-Pq\n-Px\n"), notRead},
		{"x07", "1.0", "2.0", onAX, jvm("-Da\x01X\x02k=v\n"), jvm("-Da=X -Dk=v\n"), notRead},
		{"x08", "2.0", "1.0", defaultX, config("-P!x\x02y\n"), config("-P!x,!y\n"), notRead},
		// And texts that run together with no byte between them: one id
		// xy and the two ids x and y (a signature without the lengths).
		{"x09", "1.0", "2.0", onX, config("-Pxy\n"), config("-Px,y\n"), notRead},
	} {
		files := r37Pair(false, c.profiles, c.t1, c.t2)
		cases = append(cases, r29Case{c.name + " m1", files, "m1/pom.xml", "g:d1=" + c.m1 + "|"}, r29Case{c.name + " m2", files, "m2/pom.xml", "g:d2=" + c.m2 + "|"})
		withZ := r37Pair(true, c.profiles, c.t1, c.t2)
		cases = append(cases, r29Case{c.name + " z", withZ, "z/pom.xml", "g:dz=" + c.z})
	}
	r29Check(t, cases)
}

// sha256Of is the digest of s (x05: a -P id spelt as mvn15 spelt a long
// text in a signature).
func sha256Of(s string) [sha256.Size]byte { return sha256.Sum256([]byte(s)) }
