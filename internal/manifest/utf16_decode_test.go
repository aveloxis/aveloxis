// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"unicode/utf16"
	"unicode/utf8"
)

// A manifest in UTF-16 is decoded to UTF-8 where it is read (ReadManifest,
// decodeManifestBytes). A character outside the basic plane is written in
// UTF-16 as two units, a surrogate pair; the decoding wrote each unit as a
// character of its own, three bytes that are no UTF-8, so the text of such
// a manifest was not valid, and a name that held the character was not the
// name written.

// utf16Manifest is a text in UTF-16 behind its byte-order mark.
func utf16Manifest(text string, bigEndian bool) []byte {
	out := []byte{0xff, 0xfe}
	if bigEndian {
		out = []byte{0xfe, 0xff}
	}
	for _, u := range utf16.Encode([]rune(text)) {
		if bigEndian {
			out = append(out, byte(u>>8), byte(u))
		} else {
			out = append(out, byte(u), byte(u>>8))
		}
	}
	return out
}

// The two characters are outside the basic plane: U+1F600, and U+1D4B3
// beside letters in a name.
func TestAUTF16ManifestKeepsACharacterOutsideTheBasicPlane(t *testing.T) {
	const packageJSON = "{\n  \"name\": \"demo\",\n  \"description\": \"a tool that smiles \U0001F600\",\n  \"dependencies\": {\n    \"left-\U0001D4B3-pad\": \"1.0.0\",\n    \"plain\": \"2.0.0\"\n  }\n}\n"
	const pom = "<?xml version=\"1.0\" encoding=\"UTF-16\"?>\n<project>\n  <modelVersion>4.0.0</modelVersion>\n  <groupId>org.example.wide</groupId>\n  <artifactId>svc</artifactId>\n  <version>1.0</version>\n  <description>smiles \U0001F600</description>\n  <dependencies>\n    <dependency>\n      <groupId>org.dep</groupId>\n      <artifactId>lib-\U0001D4B3</artifactId>\n      <version>1.0</version>\n    </dependency>\n  </dependencies>\n</project>\n"
	for _, bigEndian := range []bool{false, true} {
		order := map[bool]string{false: "little-endian", true: "big-endian"}[bigEndian]
		dir := t.TempDir()
		for name, text := range map[string]string{"package.json": packageJSON, "pom.xml": pom} {
			path := filepath.Join(dir, name)
			if err := os.WriteFile(path, utf16Manifest(text, bigEndian), 0o644); err != nil {
				t.Fatal(err)
			}
			data, err := ReadManifest(path)
			if err != nil {
				t.Fatal(err)
			}
			if !utf8.Valid(data) {
				t.Errorf("%s, %s: the decoded text is not valid UTF-8", name, order)
			}
			if string(data) != text {
				t.Errorf("%s, %s: the decoded text is %q, want the text written, %q", name, order, data, text)
			}
		}
		// The name that holds the character, through the readers of names.
		_, names, matched, err := Names(filepath.Join(dir, "package.json"))
		if err != nil || !matched || !reflect.DeepEqual(sortedCopy(names), []string{"left-\U0001D4B3-pad", "plain"}) {
			t.Errorf("package.json, %s: names %q (matched %v, %v), want left-\U0001D4B3-pad and plain", order, names, matched, err)
		}
		_, names, matched, err = Names(filepath.Join(dir, "pom.xml"))
		if err != nil || !matched || !reflect.DeepEqual(names, []string{"lib-\U0001D4B3"}) {
			t.Errorf("pom.xml, %s: names %q (matched %v, %v), want lib-\U0001D4B3", order, names, matched, err)
		}
		// The pom's own name is read from the same decoding, of the bytes
		// the forge serves.
		if group, artifact, ok := PomOwnCoordinates(string(utf16Manifest(pom, bigEndian))); group != "org.example.wide" || artifact != "svc" || !ok {
			t.Errorf("pom.xml, %s: the pom's own name is %q:%q (%v), want org.example.wide:svc", order, group, artifact, ok)
		}
	}
}

func sortedCopy(in []string) []string {
	out := append([]string{}, in...)
	sort.Strings(out)
	return out
}

// The decoding is the standard library's (unicode/utf16): a surrogate pair
// is the one character it encodes, and a surrogate with no partner is the
// replacement character U+FFFD, wherever it stands. A last odd byte is no
// unit and is dropped, as it was.
func TestUTF16DecodingIsTheStandardLibrarys(t *testing.T) {
	bytesOf := func(units []uint16, bigEndian bool) []byte {
		out := make([]byte, 0, 2*len(units))
		for _, u := range units {
			if bigEndian {
				out = append(out, byte(u>>8), byte(u))
			} else {
				out = append(out, byte(u), byte(u>>8))
			}
		}
		return out
	}
	check := func(what string, units []uint16) {
		t.Helper()
		want := string(utf16.Decode(units))
		for _, bigEndian := range []bool{false, true} {
			decode := utf16LEToUTF8
			if bigEndian {
				decode = utf16BEToUTF8
			}
			data := bytesOf(units, bigEndian)
			if got := string(decode(data)); got != want {
				t.Errorf("%s (big-endian %v): %q, want %q", what, bigEndian, got, want)
			}
			if got := string(decode(append(data, 0x41))); got != want {
				t.Errorf("%s with one byte more (big-endian %v): %q, want %q", what, bigEndian, got, want)
			}
		}
	}
	const high, low = 0xD83D, 0xDE00 // U+1F600
	for what, units := range map[string][]uint16{
		"nothing":                         {},
		"ASCII":                           {'a', 'b', '\n'},
		"two and three bytes a character": {0x00E9, 0x20AC, 0xFFFD, 0xFEFF, 0xD7FF, 0xE000},
		"a pair":                          {'a', high, low, 'b'},
		"two pairs":                       {high, low, 0xD835, 0xDCB3},
		"a pair at the end":               {'a', high, low},
		"a high surrogate alone":          {'a', high, 'b'},
		"a high surrogate at the end":     {'a', high},
		"a low surrogate alone":           {'a', low, 'b'},
		"a low surrogate first":           {low, 'a'},
		"the pair in the wrong order":     {low, high},
		"two high surrogates, then a low": {high, high, low},
		"a high, a pair's low and a low":  {high, low, low},
		"NUL":                             {0, 'a', 0},
	} {
		check(what, units)
	}
	// Every unit beside every kind of neighbour, by chance.
	rng := rand.New(rand.NewSource(20261222))
	kinds := []func() uint16{
		func() uint16 { return uint16(rng.Intn(0x80)) },
		func() uint16 { return uint16(0x80 + rng.Intn(0xD800-0x80)) },
		func() uint16 { return uint16(0xD800 + rng.Intn(0x400)) },
		func() uint16 { return uint16(0xDC00 + rng.Intn(0x400)) },
		func() uint16 { return uint16(0xE000 + rng.Intn(0x2000)) },
	}
	for n := 0; n < 2000; n++ {
		units := make([]uint16, rng.Intn(12))
		for i := range units {
			units[i] = kinds[rng.Intn(len(kinds))]()
		}
		check("random units", units)
	}
}
