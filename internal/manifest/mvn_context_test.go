// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The reader's tables of Maven's options are the installed Maven's own list
// (mvn --help), name for name and argument for argument: a line of
// maven.config that is an option the tables do not have is "not read", so a
// table that lags the tool withholds, and one that names an option the tool
// does not have reads a config Maven refuses.
func TestBuildToolMavenOptionsAreTheOnesTheReaderKnows(t *testing.T) {
	requireBuildTool(t, "mvn")
	out, err := runBuildTool(t, t.TempDir(), nil, "mvn", "--help")
	if err != nil {
		t.Fatalf("mvn --help: %v\n%s", err, out)
	}
	// " -D,--define <arg>   text", "    --color <arg>   text", " -B,--batch-mode   text",
	// each with its description up to the next option (review 16, L2: the
	// argument shape and the UNSUPPORTED mark are compared, not the names
	// alone).
	line := regexp.MustCompile(`(?m)^ (?:-([A-Za-z]+),|   )--([a-z-]+)( <arg>)? +(.*)$`)
	listed := map[string]bool{}
	found := line.FindAllStringSubmatchIndex(out, -1)
	if len(found) == 0 {
		t.Fatalf("no option was read from mvn --help:\n%s", out)
	}
	for k, at := range found {
		part := func(i int) string {
			if at[2*i] < 0 {
				return ""
			}
			return out[at[2*i]:at[2*i+1]]
		}
		end := len(out)
		if k+1 < len(found) {
			end = found[k+1][0]
		}
		short, long, arg := part(1), part(2), part(3) != ""
		described := strings.Join(strings.Fields(out[at[8]:end]), " ")
		unsupported := strings.HasPrefix(described, "UNSUPPORTED")
		for _, name := range []string{short, long} {
			if name == "" {
				continue
			}
			listed[name] = true
			_, modelled := mvnModelOptions[name]
			kinds := 0
			for _, in := range []bool{mvnFlagOptions[name], mvnValueOptions[name], modelled, mvnNoBuildOptions[name], mvnRefusedOptions[name]} {
				if in {
					kinds++
				}
			}
			switch {
			case kinds != 1:
				t.Errorf("-%s (--%s): mvn --help lists it, and it is in %d of the reader's five tables; want exactly one", name, long, kinds)
			case unsupported != mvnRefusedOptions[name]:
				t.Errorf("-%s: mvn --help says %q; the reader refuses it: %v", name, described, mvnRefusedOptions[name])
			case mvnFlagOptions[name] && arg:
				t.Errorf("-%s takes a value by mvn --help, and the reader reads it as taking none", name)
			case (mvnValueOptions[name] || modelled) && !arg:
				t.Errorf("-%s takes no value by mvn --help, and the reader reads the next line as its value", name)
			}
		}
		if long == "color" {
			// The values it lists as supported are the ones the reader takes.
			supported := regexp.MustCompile(`'([a-z]+)'`).FindAllStringSubmatch(described, -1)
			got := map[string]bool{}
			for _, v := range supported {
				got[v[1]] = true
			}
			if len(got) != len(mvnColors) {
				t.Errorf("--color: mvn --help supports %v; the reader %v", got, mvnColors)
			}
			for v := range got {
				if !mvnColors[v] {
					t.Errorf("--color %s: mvn --help supports it; the reader refuses it", v)
				}
			}
		}
	}
	for _, table := range []map[string]bool{mvnFlagOptions, mvnValueOptions, mvnNoBuildOptions, mvnRefusedOptions} {
		for name := range table {
			if !listed[name] {
				t.Errorf("the reader knows the option %q, which mvn --help does not list", name)
			}
		}
	}
	for name := range mvnModelOptions {
		if !listed[name] {
			t.Errorf("the reader reads the option %q, which mvn --help does not list", name)
		}
	}
}

// What a maven.config says, form by form, as the installed Maven was seen to
// read each (the probes named; their trees and Maven's answers are cases of
// the corpus, testdata/maven_corpus/p-builder).
func TestMavenConfigIsReadAsMavenReadsIt(t *testing.T) {
	type want struct {
		verdict int
		user    string // "name=value" pairs, sorted, space separated
		on, off string
		file    string
		// settings: the first option by which it names a settings file
		// or moves the default ones (review 42: presence; review 43, L1:
		// which).
		settings string
		// empty: the first -D whose name trims to nothing (review 44, L1).
		empty string
	}
	for _, c := range []struct {
		name, text string
		want       want
	}{
		{"one option a line (M2)", "-Dlib.version=2\n-Dother=3\n", want{user: "lib.version=2 other=3"}},
		{"two options on one line are one value (M2)", "-Dlib.version=2 -Dother=3\n", want{user: "lib.version=2 -Dother=3"}},
		{"-D and its value on two lines", "-D\nlib.version=2\n", want{user: "lib.version=2"}},
		{"-D, a space, the value", "-D lib.version=2\n", want{user: "lib.version=2"}},
		{"--define=", "--define=lib.version=2\n", want{user: "lib.version=2"}},
		{"--define and its value on two lines (V3)", "--define\nlib.version=2\n", want{user: "lib.version=2"}},
		{"--define and its value on one line is refused", "--define lib.version=2\n", want{verdict: mvnConfigNotModelled}},
		{"-define with one dash (M02)", "-define\nx=1\n", want{user: "x=1"}},
		{"-activate-profiles= with one dash (M05)", "-activate-profiles=p\n", want{on: "p"}},
		{"a quoted line (M08)", "\"-Dx=1\"\n", want{user: "x=1"}},
		{"a quoted value against the option (Q)", "-D\"lib.version=2\"\n-P\"p\"\n", want{user: "lib.version=2", on: "p"}},
		{"quotes inside a value are kept (M2)", "-Dlib.version=\"2\"\n", want{user: "lib.version=\"2\""}},
		{"single quotes are kept (M2)", "-Dlib.version='2'\n-P'p'\n", want{user: "lib.version='2'", on: "'p'"}},
		{"a comment line; a trailing # is none (M2)", "# -Dlib.version=2\n-Dother=3 # x\n", want{user: "other=3 # x"}},
		{"blank lines, trailing space, CRLF", "\n\n-Dlib.version=2   \r\n\n-Dother=3\r\n", want{user: "lib.version=2 other=3"}},
		{"a line with space in front is refused (M2)", "   -Dlib.version=2\n", want{verdict: mvnConfigRefused}},
		{"a line that is no option is refused (V2)", "-Dlib.version=2\nvalidate\n", want{verdict: mvnConfigRefused, user: "lib.version=2"}},
		{"-v builds nothing (V1)", "-v\n", want{verdict: mvnConfigRefused}},
		{"the last of a name stands", "-Dlib.version=2\n-Dlib.version=3\n", want{user: "lib.version=3"}},
		{"no value is true (P10, V4)", "-Dx\n", want{user: "x=true"}},
		{"an empty value is empty", "-Dx=\n", want{user: "x="}},
		{"-P forms (M2, A9)", "-Pp\n-P q\n-P\nr,+s\n--activate-profiles\nt,\n", want{on: "p q r s t"}},
		{"an id asked off stays off (M2)", "-Pp,!q\n-Pq\n-P-r\n", want{on: "p", off: "q r"}},
		{"?p is the id ?p (A9)", "-P?p\n", want{on: "?p"}},
		{"-s on two lines, -gs, --settings= (S11)", "-s\n.mvn/s.xml\n", want{settings: "-s"}},
		{"-s against its value (S24)", "-s.mvn/s.xml\n", want{settings: "-s"}},
		{"-s, a space, the value: the space is the value's (S11c)", "-s .mvn/s.xml\n", want{settings: "-s"}},
		{"-f", "-f\nother/pom.xml\n", want{file: "other/pom.xml"}},
		{"options that change no model (-T 1, -T1C, -T 1C, flags)", "-T\n1\n-T1C\n-T 1C\n-ntp\n--no-transfer-progress\n-B\n-pl\napp\n-am\n-Dlib.version=2\n", want{user: "lib.version=2"}},
		{"-pl with its value on the same line is no option (Q)", "-pl .\n", want{verdict: mvnConfigNotModelled}},
		{"two flags on one line are no option (Q)", "-ntp -B\n", want{verdict: mvnConfigNotModelled}},
		{"an abbreviated long name is not modelled (M01)", "--def\nx=1\n", want{verdict: mvnConfigNotModelled}},
		{"clustered letters are not modelled (ME34)", "-eX\n", want{verdict: mvnConfigNotModelled}},
		{"an option with its value missing", "-Dx=1\n-P\n", want{verdict: mvnConfigRefused, user: "x=1"}},
		{"an empty file", "", want{}},
		// MavenCli.populateProperties (javap offsets 62-113): the name is
		// the text before the first "=", Java-trimmed; the value is not
		// trimmed (review 43, H1).
		{"a space before = is not the name's (H1: g02)", "-Dv =3.0\n", want{user: "v=3.0"}},
		{"a tab before = (H1: g04)", "-Dv\t=3.0\n", want{user: "v=3.0"}},
		{"a space after -D and before = (H1: g05)", "-D v =3.0\n", want{user: "v=3.0"}},
		{"a form feed after -D (H1: g08)", "-D\fv=3.0\n", want{user: "v=3.0"}},
		{"a vertical tab before = (H1: h15)", "-Dv\v=3.0\n", want{user: "v=3.0"}},
		{"--define and a name with a space (H1: g07)", "--define\nv =3.0\n", want{user: "v=3.0"}},
		{"the value keeps its spaces (H1)", "-Dv= 3.0\n", want{user: "v= 3.0"}},
		{"no = : the name trimmed is true (H1)", "-D v \t\f\n", want{user: "v=true"}},
		{"Java trim keeps a no-break space (H1)", "-Dv\u00a0=3.0\n", want{user: "v\u00a0=3.0"}},
		{"Java trim keeps U+0085 (H1)", "-Dv\u0085=3.0\n", want{user: "v\u0085=3.0"}},
		{"-Duser.home with a space before = (H1: h01)", "-Duser.home =h\n", want{user: "user.home=h", settings: "-Duser.home"}},
		{"-Dmaven.conf with a space before = (H1: h10)", "-Dmaven.conf =conf\n", want{user: "maven.conf=conf", settings: "-Dmaven.conf"}},
		{"-Duser.home with a no-break space is another name (H1)", "-Duser.home\u00a0=h\n", want{user: "user.home\u00a0=h"}},
		// commons-cli takes -X=value as the value of a one-letter option
		// (review 43, H2).
		{"-D= drops one = (H2: g03)", "-D=v=3.0\n", want{user: "v=3.0"}},
		{"-D= then a later one stands (H2: g09)", "-Dv=3.0\n-D=v=5.0\n", want{user: "v=5.0"}},
		// An "=" in front is no split (populateProperties offset 73, ifgt:
		// review 44, H): the name is the whole text, the value true.
		{"-D== : the name is =v=3.0 (H2; review 44, H)", "-D==v=3.0\n", want{user: "=v=3.0=true"}},
		{"-D== with no other = (review 44, H)", "-D==x\n", want{user: "=x=true"}},
		{"--define then =x (review 44, H)", "--define\n=x\n", want{user: "=x=true"}},
		{"-D==x=y (review 44, H)", "-D==x=y\n", want{user: "=x=y=true"}},
		{"a space, then = in front (review 44, H)", "-D =x\n", want{empty: "-D =x"}},
		// A name that trims to nothing: Maven does not start (review 44, L1).
		{"-D= (L1)", "-D=\n", want{empty: "-D"}},
		{"-D =3.0 (L1)", "-D =3.0\n", want{empty: "-D =3.0"}},
		{"--define= (L1)", "--define=\n", want{empty: "-D"}},
		{"-D then a line of space (L1)", "-D\n\f\n", want{empty: "-D\f"}},
		{"the first empty name is named (L1)", "-Dv=1\n-D=\n-D =2\n", want{user: "v=1", empty: "-D"}},
		// A value line GnuParser takes for an option: the option has no
		// argument (review 44, L2).
		{"--define then -Dv=3.0 (L2: k18)", "--define\n-Dv=3.0\n", want{verdict: mvnConfigRefused}},
		{"-D then -Dv (L2)", "-D\n-Dv\n", want{verdict: mvnConfigRefused}},
		{"-P then --file=x (L2)", "-P\n--file=x\n", want{verdict: mvnConfigRefused}},
		{"-pl then -am (L2)", "-pl\n-am\n", want{verdict: mvnConfigRefused}},
		{"-f then --settings (L2)", "-f\n--settings\n", want{verdict: mvnConfigRefused}},
		{"a value that is no option is the value (L2)", "-D\n-zz=1\n", want{user: "-zz=1"}},
		{"a lone dash is a value (L2)", "-D\n-\n", want{user: "-=true"}},
		{"-P= drops one = (H2: g06)", "-P=p\n", want{on: "p"}},
		{"-f= drops one = (H2)", "-f=other/pom.xml\n", want{file: "other/pom.xml"}},
		{"-D=user.home (H2: h20)", "-D=user.home=h\n", want{user: "user.home=h", settings: "-Duser.home"}},
		{"-s= names one (H2)", "-s=s.xml\n", want{settings: "-s"}},
		{"-gs= names one", "-gs=s.xml\n", want{settings: "-gs"}},
		{"the first that names one is named (L1)", "-Dmaven.conf=c\n-s\ns.xml\n-gs\ng.xml\n", want{user: "maven.conf=c", settings: "-Dmaven.conf"}},
		{"-gs then -s: -gs is named (L1)", "-gs\ng.xml\n-s\ns.xml\n", want{settings: "-gs"}},
		{"-s then -Duser.home: -s is named (L1)", "-s\ns.xml\n-Duser.home=.\n", want{user: "user.home=.", settings: "-s"}},
		{"two movers: the first is named (L1)", "-Duser.home=.\n-Dmaven.conf=c\n", want{user: "maven.conf=c user.home=.", settings: "-Duser.home"}},
	} {
		args, verdict := mvnConfigArguments(c.text)
		pairs := func(m map[string]string) string {
			var out []string
			for k, v := range m {
				out = append(out, k+"="+v)
			}
			sort.Strings(out)
			return strings.Join(out, " ")
		}
		names := func(m map[string]bool) string {
			var out []string
			for k := range m {
				out = append(out, k)
			}
			sort.Strings(out)
			return strings.Join(out, " ")
		}
		got := want{verdict: verdict, user: pairs(args.user), on: names(args.on), off: names(args.off), settings: args.namesSettings, empty: args.emptyName, file: strings.Join(args.files, " ")}
		if verdict != mvnConfigRead {
			// What was read before the line that ends the reading is not
			// used; only the verdict is compared.
			got, c.want = want{verdict: verdict}, want{verdict: c.want.verdict}
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n  read %+v\n  want %+v", c.name, got, c.want)
		}
	}
}

// A jvm.config is the options of the JVM, split at white space; a comment
// or a quote makes it no such list (probes M5, M5b, V5).
func TestJVMConfigIsAListOfOptions(t *testing.T) {
	for text, want := range map[string]string{
		"-Da=2 -Db=3\n":                   "a=2 b=3",
		"-Xmx1g\n-Dfile.encoding=UTF-8\n": "file.encoding=UTF-8",
		"-Da\n":                           "a=",
		"# c\n-Da=2\n":                    "(refused)",
		"-Da=\"2 3\"\n":                   "(refused)",
		"nothing\n":                       "(refused)",
		// As the mvn script hands the file to the JVM (review 15a, F3;
		// probes F3 of batch 13): no quote processing, a $NAME other than
		// MAVEN_PROJECTBASEDIR kept as written, an option of the java
		// launcher that takes the next word.
		"-Da=$HOME\n":         "a=$HOME",
		"-Da='1' -Db=\"2\"\n": "a='1' b=\"2\"",
		"--add-opens java.base/java.lang=ALL-UNNAMED\n-Da=1\n":                                  "a=1",
		"--add-exports java.base/sun.nio.ch=ALL-UNNAMED --add-modules java.se -cp /tmp -Da=1\n": "a=1",
		"-Xmx2g -XX:+UseG1GC\t-Da=1\r\n":                                                        "a=1",
		"-Da=${MAVEN_PROJECTBASEDIR}/x -Db=1\n":                                                 "b=1",
		"-Da=$MAVEN_PROJECTBASEDIR -Db=1\n":                                                     "b=1",
		"-Da=1 -Dz=a*b\n":                                                                       "a=1",
		"--add-opens\n":                                                                         "(refused)",
		"-jar x.jar -Da=1\n":                                                                    "(refused)",
		"@args -Da=1\n":                                                                         "(refused)",
		"-javaagent:a.jar -Da=1\n":                                                              "(refused)",
		"-Da=1 -Da=\n":                                                                          "a=",
		"":                                                                                      "",
	} {
		system, _, _, _, _, verdict := mvnJVMConfig(text, nil)
		ok := verdict == mvnConfigRead
		got := "(refused)"
		if ok {
			var out []string
			for k, v := range system {
				out = append(out, k+"="+v)
			}
			sort.Strings(out)
			got = strings.Join(out, " ")
		}
		if got != want {
			t.Errorf("%q: read %q, want %q", text, got, want)
		}
	}
}

// The .mvn that applies is the nearest directory upwards that HAS a .mvn
// directory, and no higher than the clone (probes M1a to M1i); a .mvn that
// is a link is not followed, and what it says is not known.
func TestTheMvnDirectoryThatApplies(t *testing.T) {
	root := writeTree(t, map[string]string{
		".mvn/maven.config":      "-Dwhere=root\n",
		"a/pom.xml":              "<project/>",
		"a/b/.mvn/keep":          "",
		"a/b/c/pom.xml":          "<project/>",
		"file/.mvn":              "a file named .mvn is no directory",
		"file/pom.xml":           "<project/>",
		"linked/pom.xml":         "<project/>",
		"elsewhere/maven.config": "-Dwhere=elsewhere\n",
	})
	if err := os.Symlink(filepath.Join(root, "elsewhere"), filepath.Join(root, "linked", ".mvn")); err != nil {
		t.Fatalf("a symbolic link could not be made: %v", err)
	}
	for dir, want := range map[string]string{
		".":      ". on",
		"a":      ". on",
		"a/b":    "a/b on", // an empty .mvn hides the one above (M1h)
		"a/b/c":  "a/b on",
		"file":   ". on",
		"linked": "linked unknown",
	} {
		got, state := mvnConfigDir(root, filepath.Join(root, filepath.FromSlash(dir)))
		rel, _ := filepath.Rel(root, got)
		said := filepath.ToSlash(rel) + " " + map[mvnTri]string{mvnOn: "on", mvnOff: "off", mvnUnknown: "unknown"}[state]
		if said != want {
			t.Errorf("%s: the .mvn that applies is %q, want %q", dir, said, want)
		}
	}
	// Above the clone nothing is looked at: a .mvn beside the clone is not
	// this build's.
	outer := writeTree(t, map[string]string{".mvn/maven.config": "-Dlib.version=9\n", "clone/pom.xml": "<project/>"})
	if dir, state := mvnConfigDir(filepath.Join(outer, "clone"), filepath.Join(outer, "clone")); state != mvnOff {
		t.Errorf("a .mvn above the clone was taken (%s)", dir)
	}
	// What a context that could not be read answers: not known, for every
	// name and every id.
	b := (&mvnBuilds{root: root}).at(filepath.Join(root, "linked"))
	if b.unread != model.VersionReasonValueNotRead || b.userProperty("x").set != mvnUnknown || b.systemProperty("x").set != mvnUnknown {
		t.Errorf("a context that could not be read answers %+v", b)
	}
	if state, asked := b.requested("p"); state != mvnUnknown || !asked {
		t.Errorf("a context that could not be read says of a profile id: %v, asked %v", state, asked)
	}
	if got := fmt.Sprint((&mvnBuilds{root: root}).at(root).user); got != "map[where:root]" {
		t.Errorf("the root's command line is %s", got)
	}
}
