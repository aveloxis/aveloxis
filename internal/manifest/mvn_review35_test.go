// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
)

// r35Pairs is pairs of roots (tNNa with -Dx=Na, tNNb with -Dx=Nb), each
// pair listing zNN, whose parent c turns a profile on when x is set.
func r35Pairs(pairs int) map[string]string {
	files := map[string]string{
		"c/pom.xml": hRoot("c", hProps("v", "1.0"), hProfiles(hProfile("x", hProperty("x", ""), hProps("v", "2.0")))),
	}
	for i := 0; i < pairs; i++ {
		files[fmt.Sprintf("z%02d/pom.xml", i)] = hChild("c", "../c/pom.xml", fmt.Sprintf("z%d", i), hDeps(r4dep("g", "d1", "${v}")))
		for _, side := range []string{"a", "b"} {
			files[fmt.Sprintf("t%02d%s/pom.xml", i, side)] = hRoot(fmt.Sprintf("r%d%s", i, side), hModules(fmt.Sprintf("../z%02d", i)))
			files[fmt.Sprintf("t%02d%s/.mvn/maven.config", i, side)] = fmt.Sprintf("-Dx=%d%s\n", i, side)
		}
	}
	return files
}

// Review 35, M1: readsByRoot counts a merged context by its fields, as it
// did before its parts were part of its identity: 11 pairs of roots (b01)
// and 10 (b02) are read by root, and z00, which both roots of its pair
// build with c's profile on, is 2.0.
func TestAMergeCountsAsOneReadingOfItsFields(t *testing.T) {
	for _, pairs := range []int{10, 11} {
		w := NewWalk(writeTree(t, r35Pairs(pairs)), nil)
		if !w.pom.readsByRoot() {
			t.Errorf("%d pairs of roots: read merged; want by root", pairs)
		}
	}
	files := r35Pairs(11)
	r29Check(t, []r29Case{{"b01", files, "z00/pom.xml", "g:d1=2.0|"}})
}

// r35Defines is review 35's shape: k roots r_j (-Dz=j, and the -D options
// given) each listing c_j, the c_j chained (c_j lists c_j+1) or flat.
// (Review 35 gave the values through a shared settings file; review 41 made
// a build that names one unread, so they are -D options here.)
func r35Defines(k int, defines string, flat bool) map[string]string {
	files := map[string]string{}
	for j := 0; j < k; j++ {
		files[fmt.Sprintf("r%d/pom.xml", j)] = hRoot(fmt.Sprintf("r%d", j), hModules(fmt.Sprintf("../c%d", j)))
		files[fmt.Sprintf("r%d/.mvn/maven.config", j)] = fmt.Sprintf("-Dz=%d\n", j) + defines
		switch {
		case !flat && j+1 < k:
			files[fmt.Sprintf("c%d/pom.xml", j)] = hRoot(fmt.Sprintf("c%d", j), hModules(fmt.Sprintf("../c%d", j+1)))
		default:
			files[fmt.Sprintf("c%d/pom.xml", j)] = hPom(hID(fmt.Sprintf("c%d", j)), hProps("v", "1.0"), hDeps(r4dep("g", "m", "${v}")))
		}
	}
	return files
}

// Review 35, H2, and review 37, N1: what the walk keeps of its contexts
// does not grow with the values they hold, nor with the parts of a merge
// again: the signatures and merge keys of review 35's shapes, chained (each
// merge of the one before and one more root) and flat, are the same size
// whether the roots give one short -D, one long one, or thousands of short
// ones (a signature is a digest of one size); and the reading of the
// chain's last pom is the same.
func TestWhatAWalkKeepsOfItsContextsDoesNotGrowWithTheirValues(t *testing.T) {
	const k = pomChainLimit * 2
	kept := func(w *Walk) int {
		n := 0
		for sig := range w.pom.builds.ids {
			n += len(sig)
		}
		for key := range w.pom.builds.merges {
			n += len(key)
		}
		return n
	}
	for _, flat := range []bool{false, true} {
		var sizes []int
		var rows []string
		many := func(n int) string {
			var b strings.Builder
			for i := 0; i < n; i++ {
				fmt.Fprintf(&b, "-Dp%d=abcdefgh\n", i)
			}
			return b.String()
		}
		for _, defines := range []string{"-Dbig=p\n", "-Dbig=" + strings.Repeat("p", 64*1024) + "\n", many(pomChainLimit * pomChainLimit), many(4 * pomChainLimit * pomChainLimit)} {
			files := r35Defines(k, defines, flat)
			got := r19Read(t, files, fmt.Sprintf("c%d/pom.xml", k-1))
			root := writeTree(t, files)
			w := NewWalk(root, nil)
			for rel := range files {
				if strings.HasSuffix(rel, "pom.xml") {
					w.Read(root+"/"+rel, Options{})
				}
			}
			sizes = append(sizes, kept(w))
			// A signature is a digest; a merge names its parts by their
			// ids in its key: a few bytes a part, never their signatures;
			// and what it compares of a part is worked out once a part.
			for sig := range w.pom.builds.ids {
				if len(sig) != sha256.Size {
					t.Errorf("flat %v: a signature of %d bytes; want %d", flat, len(sig), sha256.Size)
					break
				}
			}
			perPart := len(fmt.Sprint(len(w.pom.builds.ids))) + 1
			for key, b := range w.pom.builds.merges {
				if len(key) > len(b.parts)*perPart {
					t.Errorf("flat %v: a merge of %d parts has a key of %d bytes; want at most %d", flat, len(b.parts), len(key), len(b.parts)*perPart)
					break
				}
			}
			parts := map[*mvnBuild]bool{}
			for _, b := range w.pom.builds.merges {
				for _, part := range b.parts {
					parts[part] = true
				}
			}
			if w.pom.builds.restsWorked > len(parts) {
				t.Errorf("flat %v: what a merge compares of a part worked out %d times for %d parts; want once a part", flat, w.pom.builds.restsWorked, len(parts))
			}
			rows = append(rows, got[fmt.Sprintf("c%d/pom.xml", k-1)])
		}
		for i := range sizes {
			if sizes[i] != sizes[0] {
				t.Errorf("flat %v: %v bytes of signatures and merge keys for the settings files; want the same for each", flat, sizes)
				break
			}
			if rows[i] != rows[0] || rows[0] == "" {
				t.Errorf("flat %v: c%d read %q; want one reading", flat, k-1, rows)
				break
			}
		}
	}
}
