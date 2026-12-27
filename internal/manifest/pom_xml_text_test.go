// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The readers of a pom's text below the row readers: where a comment, an
// instruction and a CDATA section end (pomNextMarkup, which pomChildTexts
// walks), what the text of an element is (pomCharData), and which comments
// are taken out before the rows are looked for (stripXMLComments). Where
// Maven was asked, the pom is a module beside org.example.f8:parent:1.0,
// given to Maven 3.10.3 offline with "mvn -o -B validate".

// pomTextRows are the dependencies the readers of a pom's rows give for one
// pom, as name=version: read in a tree, and read alone.
func pomTextRows(t *testing.T, pom string) (tree, alone []string) {
	t.Helper()
	rows := func(deps []model.LibyearDep) []string {
		out := []string{}
		for _, d := range deps {
			out = append(out, d.Name+"="+d.Version)
		}
		sort.Strings(out)
		return out
	}
	root := writeTree(t, map[string]string{"pom.xml": pom})
	return rows(NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps), rows(ParsePomXMLVersions(pom))
}

// A comment ends at the first "-->" behind its opener and an instruction at
// the first "?>" behind its own. The openers hold the first bytes of those
// ends: "<!-->", "<!--->" and "<?>" were each taken for a whole comment or
// instruction, and the element behind one, which is commented out, was read.
func TestPomChildTextsEndsACommentAndAnInstructionBehindTheOpener(t *testing.T) {
	for _, c := range []struct {
		what, block string
		want        map[string]string
	}{
		{"an instruction opened <?>",
			"<dependency><?> <groupId>org.fake</groupId> <?x ?><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency>",
			map[string]string{"groupId": "org.dep", "artifactId": "dep-art"}},
		{"a comment opened <!-->",
			"<dependency><!--> <groupId>org.fake</groupId> --><groupId>org.dep</groupId></dependency>",
			map[string]string{"groupId": "org.dep"}},
		{"a comment opened <!--->",
			"<dependency><!---> <groupId>org.fake</groupId> --><groupId>org.dep</groupId></dependency>",
			map[string]string{"groupId": "org.dep"}},
		{"an empty comment ends where it stands",
			"<dependency><!----><groupId>org.dep</groupId></dependency>",
			map[string]string{"groupId": "org.dep"}},
		{"an instruction of one question mark more ends where it stands",
			"<dependency><??><groupId>org.dep</groupId></dependency>",
			map[string]string{"groupId": "org.dep"}},
		{"a comment opened <!--> that never ends",
			"<dependency><groupId>org.dep</groupId><!--> <artifactId>a</artifactId></dependency>",
			map[string]string{"groupId": "org.dep"}},
		{"an instruction opened <?> that never ends",
			"<dependency><groupId>org.dep</groupId><?> <artifactId>a</artifactId></dependency>",
			map[string]string{"groupId": "org.dep"}},
		// Maven reads this dependency with the type "<?>":
		// 'dependencies.dependency.version' for org.dep:dep-art:<?> is missing.
		{"the text <?> inside a CDATA section is text",
			"<dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId><type><![CDATA[<?>]]></type></dependency>",
			map[string]string{"groupId": "org.dep", "artifactId": "dep-art", "type": "<![CDATA[<?>]]>"}},
		{"the text <!--> inside a CDATA section is text",
			"<dependency><type><![CDATA[<!-->]]></type><groupId>org.dep</groupId></dependency>",
			map[string]string{"type": "<![CDATA[<!-->]]>", "groupId": "org.dep"}},
	} {
		if got := pomChildTexts(c.block); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %q; want %q", c.what, got, c.want)
		}
	}
}

// The same through the readers of a pom's rows. Maven refuses this pom
// ("processing instruction PITarget name not found"), so no row of it is
// right; what must not happen is a row for the package that stands inside
// the instruction, which the pom does not declare.
func TestAnInstructionOpenedShortHidesWhatItHolds(t *testing.T) {
	const pom = `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version><dependencies><dependency><?> <groupId>org.fake</groupId> <?x ?><groupId>org.dep</groupId><artifactId>dep-art</artifactId><version>1.0</version></dependency></dependencies></project>
`
	tree, alone := pomTextRows(t, pom)
	for reader, rows := range map[string][]string{"in a tree": tree, "alone": alone} {
		for _, row := range rows {
			if strings.HasPrefix(row, "org.fake:") {
				t.Errorf("%s: a row %q for the package inside the instruction (rows %q)", reader, row, rows)
			}
		}
	}
	want := []string{"org.dep:dep-art=1.0"}
	if !reflect.DeepEqual(tree, want) || !reflect.DeepEqual(alone, want) {
		t.Errorf("rows: in a tree %q, alone %q; want %q", tree, alone, want)
	}
}

// pomCharData is the text of an element. An element inside a value is not
// text: Maven refuses the pom, and the value is left as written, which is
// no version and no name. The value is read inside a wrapper element of the
// reader's own, and an element of the wrapper's name was let through.
func TestPomCharDataRefusesEveryElementInsideAValue(t *testing.T) {
	for _, c := range []struct{ what, value, want string }{
		{"plain text", " org.x\n", "org.x"},
		{"a CDATA section", "<![CDATA[org.x]]>", "org.x"},
		{"a comment inside", "a<!-- c -->b", "ab"},
		{"a character reference", "svc&#45;x", "svc-x"},
		{"an instruction inside", "org<?pi x?>.x", "org.x"},
		{"an element of another name", "org.<b>example</b>", "org.<b>example</b>"},
		// Maven, for <groupId><v>org.example.f8.v</v></groupId> and for
		// <version><v>1.0</v></version> in a dependency: "parser must be on
		// START_TAG or TEXT to read text".
		{"an element named as the wrapper", "<v>org.x</v>", "<v>org.x</v>"},
		{"an empty element named as the wrapper", "a<v/>", "a<v/>"},
		// Maven, for <version>1</v><v>.0</version>: "end tag name </v> must
		// match start tag name <version>".
		{"the wrapper closed and opened again", "1</v><v>.0", "1</v><v>.0"},
		{"the wrapper closed early", "1</v>.0", "1</v>.0"},
	} {
		if got := pomCharData(c.value); got != c.want {
			t.Errorf("%s: pomCharData(%q) = %q, want %q", c.what, c.value, got, c.want)
		}
	}
}

// stripXMLComments takes the comments of a document out. A CDATA section is
// text: "<!--" inside one opens no comment, and "-->" inside one ends none.
// Taken for markers, the two removed everything written between two
// sections. A comment written whole inside one section is text too, and
// stays: every reader of the stripped text knows a section, and reads no
// element out of one. (Until those readers did, such a comment was taken
// out, and a value written as a section was read without it.)
func TestStripXMLCommentsKnowsACDATASection(t *testing.T) {
	for _, c := range []struct{ what, in, want string }{
		{"a comment", "a<!-- c -->b", "ab"},
		{"two comments", "a<!-- c -->b<!-- d -->e", "abe"},
		{"a comment that does not end takes the rest", "a<!-- c", "a"},
		{"no comment", "a<b>c</b>", "a<b>c</b>"},
		{"the two ends of a comment in two sections", "a<![CDATA[ <!-- ]]>b<![CDATA[ --> ]]>c", "a<![CDATA[ <!-- ]]>b<![CDATA[ --> ]]>c"},
		{"an opener alone in a section", "a<![CDATA[ <!-- ]]>b", "a<![CDATA[ <!-- ]]>b"},
		{"an end alone in a section", "a<![CDATA[ --> ]]>b", "a<![CDATA[ --> ]]>b"},
		{"an opener in a section, then a real comment", "a<![CDATA[ <!-- ]]>b<!-- c -->d", "a<![CDATA[ <!-- ]]>bd"},
		{"a real comment, then an end in a section", "a<!-- c -->b<![CDATA[ --> ]]>d", "ab<![CDATA[ --> ]]>d"},
		{"a whole comment inside a section", "a<![CDATA[ x <!-- c --> y ]]>b", "a<![CDATA[ x <!-- c --> y ]]>b"},
		{"a whole comment, then an opener, inside a section", "a<![CDATA[<!-- c --> <!-- ]]>b", "a<![CDATA[<!-- c --> <!-- ]]>b"},
		{"a whole comment inside a section, then a real comment", "a<![CDATA[<!-- c -->]]>b<!-- d -->e", "a<![CDATA[<!-- c -->]]>be"},
		{"a comment that holds a section's opener", "a<!-- <![CDATA[ -->b<!-- ]]> -->c", "abc"},
		{"a comment that holds a whole section", "a<!-- <![CDATA[ x ]]> -->b", "ab"},
		{"a section that does not end is no section", "a<![CDATA[ <!-- c --> b", "a<![CDATA[  b"},
		{"a section's opener inside a section", "a<![CDATA[ <![CDATA[ <!-- ]]>b<!-- c -->d", "a<![CDATA[ <![CDATA[ <!-- ]]>bd"},
		{"other markup that starts <!", "<!DOCTYPE x><a><!-- c --></a>", "<!DOCTYPE x><a></a>"},
	} {
		if got := stripXMLComments(c.in); got != c.want {
			t.Errorf("%s: stripXMLComments(%q) = %q, want %q", c.what, c.in, got, c.want)
		}
	}
}

// A processing instruction is text as a section is: "<!--" inside one opens
// no comment, and "-->" inside one ends none. The reader knew a section and
// no instruction: a comment opener inside an instruction took the elements
// behind the instruction with it, up to the end of the next comment.
func TestStripXMLCommentsKnowsAnInstruction(t *testing.T) {
	for _, c := range []struct{ what, in, want string }{
		{"an opener in an instruction, then a real comment", "a<?n <!-- ?>b<!-- c -->d", "a<?n <!-- ?>bd"},
		{"an opener alone in an instruction", "a<?n <!-- ?>b", "a<?n <!-- ?>b"},
		{"a real comment, then an end in an instruction", "a<!-- c -->b<?n --> ?>d", "ab<?n --> ?>d"},
		{"a whole comment inside an instruction", "a<?n <!-- c --> ?>b", "a<?n <!-- c --> ?>b"},
		{"a comment that holds an instruction's opener", "a<!-- <?n -->b<!-- ?> -->c", "abc"},
		{"an instruction that does not end is none", "a<?n <!-- c --> b", "a<?n  b"},
		{"an instruction's opener inside a section", "a<![CDATA[ <?n ]]>b<!-- c -->d<!-- ?> -->e", "a<![CDATA[ <?n ]]>bde"},
		{"a section's opener inside an instruction", "a<?n <![CDATA[ ?>b<!-- c -->d]]>e", "a<?n <![CDATA[ ?>bd]]>e"},
		{"the declaration of a document", `<?xml version="1.0"?><a><!-- c --></a>`, `<?xml version="1.0"?><a></a>`},
	} {
		if got := stripXMLComments(c.in); got != c.want {
			t.Errorf("%s: stripXMLComments(%q) = %q, want %q", c.what, c.in, got, c.want)
		}
	}
}

// Through the readers of a pom's rows, with what Maven said of each pom:
// "'dependencies.dependency.version' for org.dep:dep-art:jar is missing",
// for both. It reads the dependency.
func TestCommentMarkersInAnInstructionHideNoDependency(t *testing.T) {
	const own = `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version>`
	const dependency = `<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency></dependencies>`
	for what, pom := range map[string]string{
		"an opener in an instruction, the dependency, then a comment": own + `<?note <!-- ?>` + dependency + `<!-- x --></project>` + "\n",
		"a whole comment in an instruction, then the dependency":      own + `<?note <!-- x --> ?>` + dependency + `</project>` + "\n",
	} {
		tree, alone := pomTextRows(t, pom)
		if want := []string{"org.dep:dep-art="}; !reflect.DeepEqual(tree, want) || !reflect.DeepEqual(alone, want) {
			t.Errorf("%s: in a tree %q, alone %q; want %q", what, tree, alone, want)
		}
	}
}

// Through the readers of a pom's rows, each pom with what Maven said of it.
// The dependency writes no version, so that Maven names it when it reads
// it: "'dependencies.dependency.version' for org.dep:dep-art:jar is
// missing".
func TestCommentMarkersInCDATASectionsHideNoDependency(t *testing.T) {
	const own = `<project><modelVersion>4.0.0</modelVersion><groupId>org.example.g2</groupId><artifactId>svc</artifactId><version>1.0</version>`
	const dependency = `<dependencies><dependency><groupId>org.dep</groupId><artifactId>dep-art</artifactId></dependency></dependencies>`
	for _, c := range []struct {
		what, pom string
		// read: Maven named the dependency as one it read.
		read bool
	}{
		{"the two ends of a comment in two sections, around the dependency",
			own + `<description><![CDATA[ <!-- ]]></description>` + dependency + `<name><![CDATA[ --> ]]></name></project>` + "\n", true},
		{"an opener in a section before the dependency, and no end",
			own + `<description><![CDATA[ <!-- ]]></description>` + dependency + `</project>` + "\n", true},
		{"an end in a section after the dependency",
			own + dependency + `<description><![CDATA[ --> ]]></description></project>` + "\n", true},
		{"a comment, then an end in a section, then the dependency",
			own + `<!-- a --><description><![CDATA[ --> ]]></description>` + dependency + `</project>` + "\n", true},
		{"two comments that hold the ends of a section, around the dependency",
			own + `<!-- <![CDATA[ -->` + dependency + `<!-- ]]> --></project>` + "\n", true},
		// Maven builds this pom and names no dependency: the section is text.
		{"a section that holds a whole comment with a dependency in it",
			own + `<description><![CDATA[ <!-- <dependencies><dependency><groupId>org.cdata</groupId><artifactId>in-comment</artifactId></dependency></dependencies> --> ]]></description></project>` + "\n", false},
	} {
		tree, alone := pomTextRows(t, c.pom)
		want := []string{}
		if c.read {
			want = []string{"org.dep:dep-art="}
		}
		if !reflect.DeepEqual(tree, want) || !reflect.DeepEqual(alone, want) {
			t.Errorf("%s: in a tree %q, alone %q; want %q", c.what, tree, alone, want)
		}
	}
}

// A long run of comment, section and instruction markers is passed over
// once: the next marker is looked for from where the last one ended, never
// from the start, and the end of a section or an instruction is not looked
// for again once none was found.
func TestStripXMLCommentsReadsAHostileDocumentOnce(t *testing.T) {
	const size = pomHostileSize
	for _, c := range []struct{ what, doc string }{
		{"comments and no section", strings.Repeat("<!-- c -->", size/10)},
		{"sections and no comment", strings.Repeat("<![CDATA[x]]>", size/13)},
		{"sections that hold a comment", strings.Repeat("<![CDATA[<!-- c -->]]>", size/22)},
		{"sections that hold an opener", strings.Repeat("<![CDATA[<!--]]>", size/16)},
		{"one section of comment openers", "<![CDATA[" + strings.Repeat("<!--", size/4) + "]]>"},
		{"section openers that never end", strings.Repeat("<![CDATA[", size/9)},
		{"comment openers that never end", strings.Repeat("<!--", size/4)},
		{"markup that is neither", strings.Repeat("<!x", size/3)},
		{"instructions that hold a comment", strings.Repeat("<?n <!-- c --> ?>", size/17)},
		{"instruction openers that never end", strings.Repeat("<?n ", size/4)},
		{"instruction and section openers that never end", strings.Repeat("<?n <![CDATA[", size/13)},
		{"opening brackets and nothing else", strings.Repeat("<", size)},
	} {
		start := time.Now()
		stripXMLComments(c.doc)
		// The time is judged only without the race detector
		// (pomHostileDeadline says why and where).
		if took := time.Since(start); !raceEnabled && took > pomHostileDeadline {
			t.Errorf("%s: %v for %d bytes, more than %v: the document is read more than a fixed number of times", c.what, took, len(c.doc), pomHostileDeadline)
		}
	}
}

// pomHostileDeadline is how long a reader of a pom's or a .NET file's text
// may take for one hostile shape of pomHostileSize bytes (race_off_test.go:
// 16 MiB). Without the race detector the slowest shape, opening brackets
// and nothing else through the reader of the text, takes about 0.7 s on a
// developer's machine, and the others less. A reader whose work grows with
// the square of the length takes minutes for one: the section ends of
// stripXMLComments, looked for again at every opener, took 0.6 s for one
// megabyte and 10.8 s for four. The deadline is far above the first and far
// below the second, so a loaded machine does not reach it and a quadratic
// reader does not pass it.
//
// The time is judged only without the race detector. Under it, with the
// coverage counters CI's test job also asks for, the slowest shape took
// 48 s on a developer's machine (the detector alone slows it about 8 times
// there, the two together about 66 times), and one shape took 128 s on a
// shared runner (PR #273), so no deadline there tells a linear reader from
// a quadratic one. The tests that use it are in fullFormTests and
// perPushTests: test.yml's step without the detector judges the time on
// every push and pull request, and the weekly manifest-speed job again.
const pomHostileDeadline = 20 * time.Second
