// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

// package.json and composer.json state their dependencies as JSON objects,
// which are decoded into Go maps. A Go map is ranged in a different order
// each time, so two readings of one manifest listed its dependencies in two
// orders: the samples on log lines, the order of the stored rows and the
// order of the registry lookups differed between two analyses of the same
// commit. The readers list each object's entries in name order.

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// readings is how many times each manifest is read. A map of 24 entries
// ranged twice gives the same order by chance about once in 24 factorial
// times, so one repeat would do; more make a failure show the spread.
const readings = 32

// objectOf is a JSON object of n entries named prefix-00 .. prefix-(n-1),
// written in an order that is neither sorted nor reversed.
func objectOf(prefix string, n int, value string) (object string, sorted []string) {
	var entries []string
	for i := 0; i < n; i++ {
		// 7 is coprime with the sizes used, so this visits every index once.
		name := fmt.Sprintf("%s-%02d", prefix, (i*7+3)%n)
		entries = append(entries, fmt.Sprintf("%q:%q", name, value))
		sorted = append(sorted, name)
	}
	sort.Strings(sorted)
	return "{" + strings.Join(entries, ",") + "}", sorted
}

func namesInOrder(deps []model.LibyearDep) []string {
	out := make([]string, len(deps))
	for i, d := range deps {
		out[i] = d.Name
	}
	return out
}

func TestPackageJSONReadersListDependenciesInOneOrder(t *testing.T) {
	runtime, wantRuntime := objectOf("rt", 24, "1.0.0")
	dev, wantDev := objectOf("dev", 24, "2.0.0")
	peer, wantPeer := objectOf("peer", 24, "3.0.0")
	optional, wantOptional := objectOf("opt", 24, "4.0.0")
	body := `{"name":"x","dependencies":` + runtime + `,"devDependencies":` + dev +
		`,"peerDependencies":` + peer + `,"optionalDependencies":` + optional + `}`
	path := filepath.Join(t.TempDir(), "package.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	// The reader with versions: each section in name order, the sections in
	// the order the reader takes them.
	wantVersions := append(append(append(append([]string{}, wantRuntime...), wantDev...), wantPeer...), wantOptional...)
	// The name reader takes the first two sections.
	wantNames := append(append([]string{}, wantRuntime...), wantDev...)
	for i := 0; i < readings; i++ {
		deps, err := parsePackageJSONVersions(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := namesInOrder(deps); !reflect.DeepEqual(got, wantVersions) {
			t.Fatalf("reading %d of package.json listed its dependencies as\n%v\nwant each section in name order:\n%v", i+1, got, wantVersions)
		}
		names, err := parsePackageJSON([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(names, wantNames) {
			t.Fatalf("reading %d of package.json listed its dependency names as\n%v\nwant each section in name order:\n%v", i+1, names, wantNames)
		}
	}
}

func TestComposerJSONReadersListDependenciesInOneOrder(t *testing.T) {
	require, wantRequire := objectOf("vendor/req", 24, "^1.0")
	requireDev, wantRequireDev := objectOf("vendor/dev", 24, "^2.0")
	// The platform names (php, an extension) are not packages and are left
	// out wherever they sit in the object.
	require = `{"php":">=8.1","ext-json":"*",` + require[1:]
	body := `{"name":"x/y","require":` + require + `,"require-dev":` + requireDev + `}`
	root := t.TempDir()
	path := filepath.Join(root, "composer.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	want := append(append([]string{}, wantRequire...), wantRequireDev...)
	for i := 0; i < readings; i++ {
		deps, err := parseComposerJSONVersionsIn(root, path)
		if err != nil {
			t.Fatal(err)
		}
		if got := namesInOrder(deps); !reflect.DeepEqual(got, want) {
			t.Fatalf("reading %d of composer.json listed its dependencies as\n%v\nwant each section in name order:\n%v", i+1, got, want)
		}
		names, err := parseComposerJSON([]byte(body))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(names, want) {
			t.Fatalf("reading %d of composer.json listed its dependency names as\n%v\nwant each section in name order:\n%v", i+1, names, want)
		}
	}
}
