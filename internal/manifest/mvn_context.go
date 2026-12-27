// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The build context of a Maven build (0.29.29x): what Maven fixes BEFORE it
// reads any pom, from the directory the build is started in.
//
// THE BUILD THAT IS READ (the assumptions, stated once): it is
// `mvn <goal>` started in the directory of the build's root pom, with
// nothing else on the command line, no MAVEN_ARGS and no MAVEN_OPTS in the
// environment, no settings file of the user or of the machine, and no .mvn
// directory above the clone. What the clone itself says about the command
// line is read: the .mvn directory that applies, its maven.config (-D, -P)
// and its jvm.config (-D). A build whose maven.config names a settings file
// (-s, -gs) is not read (review 41), and the machine's own settings
// (~/.m2/settings.xml, the installation's conf/settings.xml) are never read by this reader.
//
// The rules below are the ones the installed Maven (3.10.0) was SEEN to
// follow by the build-tool harness; each names its probe.
//
//   - the .mvn that applies is the nearest directory, from the start
//     directory upwards, that HAS a .mvn directory, whether or not that
//     holds a config file (probes M1a to M1i);
//   - maven.config is one argument per line; a line that starts with # is a
//     comment; a line with white space in front, and a line that is no
//     option, make Maven refuse to start (M2, V2);
//   - a -D of maven.config stands over every property of every pom of the
//     build (P1, P8f, F1j) and decides property activations (A3b); a -D of
//     jvm.config is a JVM system property: it decides activations (A3) and
//     is a value only where no pom sets the name (P2, P2b);
//   - -P names profiles on and off, by id, in every pom of the build and in
//     its fetched parents (A4b, A9, F1d), and not in an imported pom (F2e).
//
// An element that cannot be had from the clone is UNKNOWN, and is answered
// as that (mvnUnknown) to the stage that asks: the JDK, the operating
// system, the environment, the JVM properties the machine sets, and the
// .mvn files themselves when they cannot be read.

// mvnTri is a truth that may not be known: the state of a profile, whether a
// property is set, whether a profile was asked for.
type mvnTri uint8

// The three states.
const (
	mvnOff mvnTri = iota
	mvnOn
	mvnUnknown
)

// mvnBuild is the context of one build.
type mvnBuild struct {
	// root is the clone; start the directory the build is started in.
	root, start string
	// unread is not "" when the files of the build context were there and
	// could not be read whole, or say something this reader does not model:
	// it is the reason every answer that rests on the command line is
	// withheld with.
	unread string
	// ci is ciFriendly's answer.
	ci *mvnCIValues
	// user are the properties of maven.config (-D); userUnsure the names it
	// gives a value that is no text (mvnArguments.unsure).
	user       map[string]string
	userUnsure map[string]bool
	// userSetUnknown are the names maven.config sets to a value of the
	// building machine: a session directory (resolveUserValues).
	userSetUnknown map[string]bool
	// systemUnsure are the names jvm.config gives a value of the building
	// machine (mvnJVMConfig).
	systemUnsure map[string]bool
	// systemUnread: jvm.config reads options from a file (mvnJVMConfig),
	// and no JVM property is known.
	systemUnread bool
	// systemSetUnknown are the names jvm.config sets on every machine, to a
	// value of the machine that is not empty (mvnJVMConfig).
	systemSetUnknown map[string]bool
	// system are the JVM properties of jvm.config (-D).
	system map[string]string
	// on and off are the profile ids asked for and asked off; idUnsure
	// those two builds that build one pom ask differently (merged), and
	// parts those builds, which decide each profile for it
	// (pomTree.profileStates).
	on, off, idUnsure map[string]bool
	parts             []*mvnBuild
	// extensions are the coordinates .mvn/extensions.xml names (recorded;
	// nothing is decided by them: mvnExtensionsChangeNothing).
	extensions []string
	// narrowsReactor is maven.config's first option that builds fewer
	// projects than the <modules> entries list (mvnArguments.narrows); ""
	// for none. It is in no signature: it changes no value of a model.
	// nonRecursive: one of maven.config's options is -N, under which Maven
	// reads no module's pom (mvnArguments.nonRecursive); in no signature
	// either.
	narrowsReactor string
	nonRecursive   bool
	// configDir is the directory whose .mvn applies; "" when none does.
	configDir string
	// rootUnknown: a merge of builds whose fallback root directories
	// (fallbackRoot) differ, so ${project.rootDirectory} of a pom with no
	// .mvn above it depends on which build is started (merged).
	rootUnknown bool
	// altFile are the poms a -f of this config names (absolute): each is
	// also built from here.
	altFile []string
	// sig is what tells this context from another for a memo, and id its
	// number among the contexts of the walk. startBound: the config names a
	// file, which is looked for from the start directory.
	sig string
	// readSig is readingSignature's answer ("" until worked out).
	readSig string
	// restSig is what merged compares of this context when it is a part:
	// its signature without what a merge splits by name ("" until worked
	// out).
	restSig    string
	id         int
	startBound bool
}

// mvnExtensionsChangeNothing is the decision (PROVISIONAL, the owner may
// change it) that a .mvn/extensions.xml changes no row: an extension is code
// that runs inside Maven and could rewrite a model, and most do not. The
// file's coordinates are recorded on the build (mvnBuild.extensions).
const mvnExtensionsChangeNothing = true

// mvnRefusedConfigIsNoConfig is the decision for a build context the reader
// does not read as Maven does: one Maven itself refuses to start with (a
// maven.config line with white space in front or that is no option of
// Maven's, a byte-order mark, a
// jvm.config the JVM does not start with), and one this reader does not
// model (a settings file it names, readArgs). Every such context is ONE case (review 15a, F9: they were handled
// unevenly): with this false, it is logged, and what rests on the build's
// command line is withheld with value_not_read; with it true, the poms are
// read as if the context's files were absent, as before the stages. Every
// option of Maven's own list is modelled (the harness pins the list to mvn
// --help), so a line the reader does not model is one Maven refuses too.
const mvnRefusedConfigIsNoConfig = false

// mvnExtensionsListed bounds the extension coordinates kept for one build: a
// build names a handful, and the list is only recorded. The figure is
// pomChainLimit, the bound of the other short lists a build writes.
const mvnExtensionsListed = pomChainLimit

// mvnAlwaysSetProperties are the JVM system properties EVERY Java virtual
// machine sets (the list System.getProperties documents as always present),
// and the four Maven itself always sets (maven.home by its mvn script;
// maven.conf by its launcher, from m2.conf, whole-chunk review 6, RV6-I1:
// M17, C01, C02; maven.version and maven.build.version by MavenCli,
// mvnCLISetsAgain). That
// one of them is SET is known on every machine; its value is the machine's.
// (Probe J2: each was seen set; java.compiler and java.ext.dirs, which only
// some JVMs set, were not, and are not listed. Whole-chunk review 5, fixM5's
// A12 and A13: Maven 3.10.0 activates a profile by maven.build.version, and
// not one by !maven.build.version.)
var mvnAlwaysSetProperties = map[string]bool{
	"java.version": true, "java.vendor": true, "java.vendor.url": true, "java.home": true,
	"java.vm.specification.version": true, "java.vm.specification.vendor": true, "java.vm.specification.name": true,
	"java.vm.version": true, "java.vm.vendor": true, "java.vm.name": true,
	"java.specification.version": true, "java.specification.vendor": true, "java.specification.name": true,
	"java.class.version": true, "java.class.path": true, "java.library.path": true, "java.io.tmpdir": true,
	"os.name": true, "os.arch": true, "os.version": true,
	"file.separator": true, "path.separator": true, "line.separator": true,
	"user.name": true, "user.home": true, "user.dir": true,
	"maven.version": true, "maven.build.version": true, "maven.home": true, "maven.conf": true,
}

// mvnProperty is what a build context says of one property name.
type mvnProperty struct {
	// set: mvnOn the name has a value; mvnOff it has none; mvnUnknown
	// whether it has one is not known.
	set mvnTri
	// value is the value when set is mvnOn and known is true; with known
	// false the name is set and its value is the building machine's.
	value string
	known bool
	// notRead: the name is given a value that is not one (control bytes,
	// bytes that are not UTF-8, a place of the building machine).
	notRead bool
}

// mvnCIValues are the values maven.config gives the CI-friendly names
// (mvnCIFriendlyNames), and why they are not known when they are not.
type mvnCIValues struct {
	values map[string]string
	// unsure are the names whose value is not known (a control byte; two
	// builds that build one pom give it differently: review 20, H-B).
	unsure map[string]bool
	why    string
}

// ciFriendly is the build's mvnCIValues, worked out once.
func (b *mvnBuild) ciFriendly() *mvnCIValues {
	if b.ci != nil {
		return b.ci
	}
	b.ci = &mvnCIValues{}
	if b.unread != "" {
		b.ci.why = b.unread
		return b.ci
	}
	for name := range mvnCIFriendlyNames {
		if b.userUnsure[name] || b.userSetUnknown[name] {
			if b.ci.unsure == nil {
				b.ci.unsure = map[string]bool{}
			}
			b.ci.unsure[name] = true
			continue
		}
		if v, ok := b.user[name]; ok {
			if b.ci.values == nil {
				b.ci.values = map[string]string{}
			}
			b.ci.values[name] = v
		}
	}
	return b.ci
}

// userProperty is the user property name: a -D of maven.config.
func (b *mvnBuild) userProperty(name string) mvnProperty {
	if b == nil {
		return mvnProperty{}
	}
	if b.unread != "" {
		return mvnProperty{set: mvnUnknown}
	}
	if b.userUnsure[name] {
		return mvnProperty{set: mvnUnknown, notRead: true}
	}
	if b.userSetUnknown[name] {
		return mvnProperty{set: mvnOn}
	}
	if v, ok := b.user[name]; ok {
		return mvnProperty{set: mvnOn, value: v, known: true}
	}
	return mvnProperty{}
}

// systemProperty is the JVM system property name: a -D of jvm.config; a
// name every JVM sets, whose value is the machine's; a name with one of the
// machine's prefixes, of which nothing is known; and otherwise not set.
func (b *mvnBuild) systemProperty(name string) mvnProperty {
	if b != nil {
		if b.unread != "" {
			return mvnProperty{set: mvnUnknown}
		}
		if b.systemUnsure[name] || b.systemUnread {
			return mvnProperty{set: mvnUnknown, notRead: true}
		}
		if b.systemSetUnknown[name] {
			return mvnProperty{set: mvnOn}
		}
		if v, ok := b.system[name]; ok {
			return mvnProperty{set: mvnOn, value: v, known: true}
		}
	}
	if mvnAlwaysSetProperties[name] {
		return mvnProperty{set: mvnOn}
	}
	if mvnSetAfterJVMConfig[name] {
		// Set by the mvn script or the launcher to a value of the machine;
		// whether a build is started so is not known (M4-3: the jline pipe
		// mode was not set, where Maven gives native,reflection).
		return mvnProperty{set: mvnUnknown}
	}
	if strings.HasPrefix(name, "maven.") {
		// Maven sets a handful of its own; every other maven.* name is one
		// only a command line sets, and the build read has none.
		if mvnOwnProperties[name] {
			return mvnProperty{set: mvnUnknown}
		}
		return mvnProperty{}
	}
	if pomMachineProperty(name) {
		return mvnProperty{set: mvnUnknown}
	}
	return mvnProperty{}
}

// mvnOwnProperties are the maven.* system properties Maven or its launcher
// sets on some machines and not on others, or to a value of the machine
// (the four it always sets are in mvnAlwaysSetProperties).
var mvnOwnProperties = map[string]bool{
	"maven.multiModuleProjectDirectory": true, "maven.repo.local": true, "maven.build.timestamp": true}

// resolveUserValues resolves the references in the values of the -D options
// of maven.config as Maven 3.10.0 does when it starts, before any pom is
// read (probes F2 of batch 19; review 26, F-2: -Dv=${w} with a jvm.config
// -Dw=1.1 is 1.1 though the pom sets w): ${session.topDirectory} and
// ${session.rootDirectory} first (MavenCli's first value source: the
// directory the build is started in, and the nearest above it with a
// .mvn), then the other -D options, then the JVM's properties, the values
// found resolved in turn. A reference to none of them is left as written,
// for the model (a pom's property, ${project.version}). A reference to a
// value that is not known (a -D or JVM property not known, a property of
// the building machine, the environment) makes the -D not known. One to a
// session directory, or to a -D that holds one, makes the -D set to a
// value of the building machine (userSetUnknown: a directory of the
// machine, which the reader does not write into a value; probes Z1 to Z5
// of the whole-program review). A JVM property's own value is not resolved
// so (probe g).
//
// A -D whose value refers back to itself, at once or through others (other
// -D options, or the JVM properties of jvm.config it reaches:
// mvnUserCycle), or that reaches a cycle among those, is a cycle Maven does
// not start with ("Detected the following recursive expression cycle";
// probes U1, U2 and a self-reference of the whole-program review; j1, j4
// and j7 of its round 2): cycle is then its names, in the order they refer,
// and nothing is resolved. The names are taken in byte order, so that the
// same maven.config is read the same way every time.
//
// written are the jvm.config values the reader does not know, as the file
// writes them (mvnJVMConfig): a pattern the shell expands, the build's
// directory. Their references are steps of a cycle (whole-chunk review 3,
// M3-2: Maven 3.10.0 refuses -Db=${a}*, -Db=x*${a}, -Db=*${a} and
// -Db=${a}${MAVEN_PROJECTBASEDIR} of jvm.config with -Da=${b} of
// maven.config, cases Jb, Je, Jf, Jd): the text around the build's
// directory is in every machine's value, and the shell leaves a pattern no
// file matches as written. A file of the start directory whose name matches
// the whole word (-Db=... included) would change the value: the shell puts
// the file's name in the word's place. The reader does not look for one,
// and reads the word as written then too, a known residual (whole-chunk
// review 4, M4-4: K02 and K02b, -Db=${a*} and -Db=${[a]} beside a file
// named -Db=${a}, are a cycle Maven refuses, where the reader finds no
// reference and gives the version). A name set again after jvm.config
// (mvnSetAfterJVMConfig) is in none of written, system and setUnknown, and
// is no step.
func (b *mvnBuild) resolveUserValues(written map[string]string) (cycle []string) {
	names := sortedKeys(b.user)
	system := func(name string) (string, bool) {
		// The same lookup the resolution below makes of a JVM property.
		if p := b.systemProperty(name); p.set == mvnOn && p.known {
			return p.value, true
		}
		// A value set but not known: its references as written.
		if v, ok := written[name]; ok {
			return v, true
		}
		return "", false
	}
	if cycle = mvnUserCycle(names, b.user, system); cycle != nil {
		return cycle
	}
	for _, name := range names {
		value := b.user[name]
		if !strings.Contains(value, "${") {
			continue
		}
		unknown, machine := false, false
		resolved := pomSubstitute(value, func(ref string) (string, bool) {
			if mvnSessionDirectories[ref] {
				machine = true
				return "", true
			}
			if ref == name {
				return "", false
			}
			if b.userUnsure[ref] {
				unknown = true
				return "", true
			}
			if b.userSetUnknown[ref] {
				machine = true
				return "", true
			}
			if v, ok := b.user[ref]; ok {
				return v, true
			}
			switch p := b.systemProperty(ref); {
			case p.set == mvnUnknown, p.set == mvnOn && !p.known:
				unknown = true
				return "", true
			case p.set == mvnOn:
				return p.value, true
			}
			if strings.HasPrefix(ref, "env.") {
				unknown = true
				return "", true
			}
			return "", false
		})
		switch {
		case unknown:
			delete(b.user, name)
			if b.userUnsure == nil {
				b.userUnsure = map[string]bool{}
			}
			b.userUnsure[name] = true
		case machine && !b.userUnsure[name]:
			delete(b.user, name)
			if b.userSetUnknown == nil {
				b.userSetUnknown = map[string]bool{}
			}
			b.userSetUnknown[name] = true
		default:
			b.user[name] = resolved
		}
	}
	return nil
}

// mvnSessionDirectories are the names MavenCli resolves in a -D of the
// command line before any property (its value source for the session).
var mvnSessionDirectories = map[string]bool{"session.topDirectory": true, "session.rootDirectory": true}

// mvnUserCycle is the first cycle of references among the -D options of
// user, names in byte order: a name whose value refers, at once or through
// the values of others, to itself. A reference to a session directory is
// resolved before the -D options (resolveUserValues) and is no step of one.
// A reference to a name user does not set is a step through system, the
// JVM's properties as resolveUserValues reads them (whole-chunk review 2,
// M2-2: Maven 3.10.0 resolves the value of a jvm.config -D a maven.config
// -D refers to, a -D of maven.config first again, and refuses a cycle
// through them, probes j1, j4, j7, j10v; a cycle among JVM properties no
// -D of maven.config reaches is none, j5): system gives a name's value
// when it is set and known, and the value as written when jvm.config sets
// it to one the reader does not know (resolveUserValues; whole-chunk review
// 3, M3-2). nil: there is none.
func mvnUserCycle(names []string, user map[string]string, system func(name string) (string, bool)) []string {
	const (
		unseen = iota
		open
		done
	)
	state := make(map[string]int, len(names))
	var path []string
	// value is the value a step of the walk refers on from: the -D of
	// maven.config, else the JVM's property; ok is false when neither gives
	// one.
	value := func(name string) (string, bool) {
		if v, ok := user[name]; ok {
			return v, true
		}
		if system == nil {
			return "", false
		}
		return system(name)
	}
	var walk func(name string) []string
	walk = func(name string) []string {
		switch state[name] {
		case open:
			for i, n := range path {
				if n == name {
					return append(append([]string(nil), path[i:]...), name)
				}
			}
		case done:
			return nil
		}
		state[name] = open
		path = append(path, name)
		v, _ := value(name)
		for _, ref := range pomReferenceNames(v) {
			if _, ok := value(ref); !ok || mvnSessionDirectories[ref] {
				continue
			}
			if c := walk(ref); c != nil {
				return c
			}
		}
		path = path[:len(path)-1]
		state[name] = done
		return nil
	}
	for _, name := range names {
		if c := walk(name); c != nil {
			return c
		}
	}
	return nil
}

// pomReferenceNames are the names of the references a text holds, as
// pomSubstitute finds them: "${name}", with no "$" or "{" in the name.
func pomReferenceNames(s string) []string {
	var out []string
	for i := 0; i < len(s); {
		at := strings.Index(s[i:], "${")
		if at < 0 {
			break
		}
		start := i + at
		end := strings.IndexByte(s[start:], '}')
		if end < 0 {
			break
		}
		name := s[start+2 : start+end]
		if name == "" || strings.ContainsAny(name, "${") {
			i = start + 2
			continue
		}
		out = append(out, name)
		i = start + end + 1
	}
	return out
}

// requested is whether the command line asks for the profile id: mvnOn it
// names it; mvnOff it names it off; and asked is false when it says nothing
// of it. mvnUnknown when the command line could not be read.
func (b *mvnBuild) requested(id string) (state mvnTri, asked bool) {
	if b == nil || id == "" {
		return mvnOff, false
	}
	if b.unread != "" {
		return mvnUnknown, true
	}
	if b.idUnsure[id] {
		return mvnUnknown, true
	}
	if b.off[id] {
		return mvnOff, true
	}
	if b.on[id] {
		return mvnOn, true
	}
	return mvnOff, false
}

// mvnBuilds finds and keeps the context of each start directory of a walk.
type mvnBuilds struct {
	root  string
	warn  func(msg, path string, err error)
	debug func(msg, path string, err error)
	by    map[string]*mvnBuild
	// byConfig are the contexts by the directory whose .mvn applies, for
	// the ones that are the same wherever below it the build is started
	// (no file is named against the start directory): a .mvn is read once,
	// however many directories below it are asked for.
	byConfig map[string]*mvnBuild
	// ids numbers the contexts that answer alike (mvnBuild.sig), for the
	// keys of what is kept by context.
	ids map[string]int
	// merges are the contexts made for a pom that builds started in
	// different directories list (merged), by their signatures.
	merges map[string]*mvnBuild
	// past is pastRoots's answer.
	past *mvnBuild
	// restsWorked counts the parts whose restSig merged worked out.
	restsWorked int
}

// merged is the context of a pom that the builds of list all build, each
// started in its own directory with its own .mvn (two aggregators that
// list one module, a nested aggregator with a .mvn of its own: cases x03,
// x04 of review 16). Where they agree it is theirs; a property they give
// different values, or set in one and not in another, is not known (it
// depends on which build is started); anything else they disagree on (the
// profiles asked for, a settings file, whether a file of theirs is read)
// leaves the whole context not read. path is the pom, for the log.
func (s *mvnBuilds) merged(list []*mvnBuild, path string) *mvnBuild {
	// The builds by their ids, one for each signature (review 35, H2: the
	// key held each build's whole signature).
	var key strings.Builder
	for _, b := range list {
		fmt.Fprintf(&key, "%d\x06", b.id)
	}
	if b, ok := s.merges[key.String()]; ok {
		return b
	}
	first := list[0]
	// The CI-friendly values are worked out again from what the builds
	// agree on (ciFriendly; review 20, H-B: the first build's were taken).
	b := &mvnBuild{root: first.root, start: first.start, unread: first.unread,
		systemUnread: first.systemUnread,
		extensions:   first.extensions, configDir: first.configDir}
	// The root directory a pom with no .mvn above it is built with is each
	// build's own (fallbackRoot): where the builds' differ, it is not known
	// for the merge (whole-chunk review 2, M2-1: R5, R6, R8, two builds
	// listing one pom were read as the first). Each part keeps its own,
	// which decides the pom's profiles for it (profileStates).
	for _, c := range list[1:] {
		if c.fallbackRoot() != first.fallbackRoot() {
			b.rootUnknown = true
		}
	}
	rest := func(c *mvnBuild) string {
		// What the merge does not split by name, worked out once a build
		// (review 35, H2: once a merge and part, a long value was
		// digested again for every pair). The fallback root is split above.
		if c.restSig == "" {
			d := *c
			d.user, d.userUnsure, d.userSetUnknown, d.system, d.systemUnsure, d.systemSetUnknown = nil, nil, nil, nil, nil, nil
			d.on, d.off, d.idUnsure = nil, nil, nil
			d.start, d.configDir, d.rootUnknown = "", "", false
			c.restSig = "\x01" + d.signature()
			s.restsWorked++
		}
		return c.restSig
	}
	whole := rest(first)
	for _, c := range list[1:] {
		if rest(c) != whole {
			b.unread = model.VersionReasonValueNotRead
		}
	}
	type state struct {
		value              string
		set, unsure, other bool
	}
	split := func(of func(c *mvnBuild) (map[string]string, map[string]bool, map[string]bool)) (agreed map[string]string, unsure, setUnknown map[string]bool) {
		names := map[string]bool{}
		for _, c := range list {
			v, u, o := of(c)
			for n := range v {
				names[n] = true
			}
			for n := range u {
				names[n] = true
			}
			for n := range o {
				names[n] = true
			}
		}
		agreed = map[string]string{}
		for n := range names {
			var want state
			same := true
			for i, c := range list {
				v, u, o := of(c)
				value, set := v[n]
				got := state{value: value, set: set, unsure: u[n], other: o[n]}
				if i == 0 {
					want = got
				} else if got != want {
					same = false
				}
			}
			switch {
			case !same || want.unsure:
				if unsure == nil {
					unsure = map[string]bool{}
				}
				unsure[n] = true
			case want.other:
				if setUnknown == nil {
					setUnknown = map[string]bool{}
				}
				setUnknown[n] = true
			case want.set:
				agreed[n] = want.value
			}
		}
		return agreed, unsure, setUnknown
	}
	// A profile id the builds ask differently is not known: a profile of
	// that id is neither on nor off, and one no pom defines changes
	// nothing (review 19, M-3: case r06).
	ids := map[string]bool{}
	for _, c := range list {
		for id := range c.on {
			ids[id] = true
		}
		for id := range c.off {
			ids[id] = true
		}
		for id := range c.idUnsure {
			ids[id] = true
		}
	}
	b.on, b.off = map[string]bool{}, map[string]bool{}
	for id := range ids {
		same := true
		for _, c := range list[1:] {
			same = same && c.on[id] == first.on[id] && c.off[id] == first.off[id] && c.idUnsure[id] == first.idUnsure[id]
		}
		switch {
		case !same || first.idUnsure[id]:
			if b.idUnsure == nil {
				b.idUnsure = map[string]bool{}
			}
			b.idUnsure[id] = true
		case first.on[id]:
			b.on[id] = true
		case first.off[id]:
			b.off[id] = true
		}
	}
	b.parts = list
	b.user, b.userUnsure, b.userSetUnknown = split(func(c *mvnBuild) (map[string]string, map[string]bool, map[string]bool) {
		return c.user, c.userUnsure, c.userSetUnknown
	})
	b.system, b.systemUnsure, b.systemSetUnknown = split(func(c *mvnBuild) (map[string]string, map[string]bool, map[string]bool) {
		return c.system, c.systemUnsure, c.systemSetUnknown
	})
	if len(b.userUnsure)+len(b.systemUnsure)+len(b.idUnsure) > len(first.userUnsure)+len(first.systemUnsure)+len(first.idUnsure) || b.unread != first.unread {
		s.note("the pom is built by builds started in different directories whose command lines differ: what depends on which build is started is not known", path)
	}
	b.sig = b.signature()
	id, known := s.ids[b.sig]
	if !known {
		id = len(s.ids) + 1
		s.ids[b.sig] = id
	}
	b.id = id
	if s.merges == nil {
		s.merges = map[string]*mvnBuild{}
	}
	s.merges[key.String()] = b
	return b
}

// pastRoots is the context of a pom more builds started at different roots
// build than a pom is read in (pomTree.indexRoots): not read. One for the
// walk.
func (s *mvnBuilds) pastRoots() *mvnBuild {
	if s.past == nil {
		b := &mvnBuild{root: s.root, start: s.root, unread: model.VersionReasonValueNotRead}
		b.sig = b.signature()
		id, known := s.ids[b.sig]
		if !known {
			if s.ids == nil {
				s.ids = map[string]int{}
			}
			id = len(s.ids) + 1
			s.ids[b.sig] = id
		}
		b.id = id
		s.past = b
		s.note("a pom is built by builds started at more roots, with different command lines, than this reader reads a pom with: what its command line says is not known", s.root)
	}
	return s.past
}

// errMvnContext is the error a build context that could not be read is
// logged with.
var errMvnContext = errors.New("the build's .mvn files could not be read whole")

// at is the context of the build started in dir, read once.
func (s *mvnBuilds) at(dir string) *mvnBuild {
	dir = filepath.Clean(dir)
	if b, ok := s.by[dir]; ok {
		return b
	}
	configDir, state := mvnConfigDir(s.root, dir)
	shared := state == mvnOn
	if b, ok := s.byConfig[configDir]; ok && shared {
		s.by[dir] = b
		return b
	}
	b := s.read(dir, configDir, state)
	b.sig = b.signature()
	if s.ids == nil {
		s.ids, s.by, s.byConfig = map[string]int{}, map[string]*mvnBuild{}, map[string]*mvnBuild{}
	}
	id, known := s.ids[b.sig]
	if !known {
		id = len(s.ids) + 1
		s.ids[b.sig] = id
	}
	b.id = id
	s.by[dir] = b
	if shared && !b.startBound {
		s.byConfig[configDir] = b
	}
	return b
}

// read reads the context of the build started in dir; configDir and state
// are mvnConfigDir's for it.
func (s *mvnBuilds) read(dir, configDir string, state mvnTri) *mvnBuild {
	b := &mvnBuild{root: s.root, start: dir}
	switch state {
	case mvnOff:
		return b
	case mvnUnknown:
		b.unread = model.VersionReasonValueNotRead
		s.note("a .mvn of the build is a link or cannot be looked at: what its command line says is not known", filepath.Join(configDir, ".mvn"))
		return b
	}
	b.configDir = configDir
	mvn := filepath.Join(configDir, ".mvn")
	// Each file: absent, read, or there and not read.
	text := func(name string) (content string, state mvnTri) {
		path := filepath.Join(mvn, name)
		if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
			return "", mvnOff
		}
		if !regularBuildFile(s.root, path) {
			return "", mvnUnknown
		}
		data, err := ReadManifest(path)
		if err != nil {
			return "", mvnUnknown
		}
		if mvnStartsWithAMark(path) {
			// The manifest reader takes a byte-order mark away; Maven does
			// not, and refuses a maven.config that starts with one (probe
			// M13 of r2-12d, case b93 of r4-15a). Kept, it is no option.
			return "\ufeff" + string(data), mvnOn
		}
		return string(data), mvnOn
	}
	// refused is the one rule for a context that is not read as Maven reads
	// it (mvnRefusedConfigIsNoConfig).
	refused := func(why, file string) *mvnBuild {
		if mvnRefusedConfigIsNoConfig {
			// The .mvn directory is there, and is the root directory's
			// (fallbackRoot), whatever its files say.
			return &mvnBuild{root: s.root, start: dir, configDir: configDir}
		}
		b.unread = model.VersionReasonValueNotRead
		s.note(why, filepath.Join(mvn, file))
		return b
	}
	config, configState := text("maven.config")
	jvm, jvmState := text("jvm.config")
	if configState == mvnUnknown || jvmState == mvnUnknown {
		b.unread = model.VersionReasonValueNotRead
		s.note("a file of the build's .mvn is a link, is not a regular file, is larger than a build file is, or could not be read: what its command line says is not known", mvn)
		return b
	}
	if ext, extState := text("extensions.xml"); extState != mvnOff {
		var err error
		if extState == mvnOn {
			b.extensions, err = mvnExtensionCoordinates(ext)
		}
		if extState == mvnUnknown || err != nil {
			// Maven does not start with an extensions.xml its reader
			// refuses (probes L2 of batch 16; cases e34, e35 of review 16).
			if s.debug != nil && err != nil {
				s.debug("the build's .mvn/extensions.xml is refused", filepath.Join(mvn, "extensions.xml"), err)
			}
			return refused("the build's .mvn/extensions.xml is not one Maven reads, or could not be read: Maven does not start, and what its command line says is not known", "extensions.xml")
		}
	}
	// jvmWritten are the jvm.config values the reader does not know, as
	// written, for the cycle resolveUserValues looks for.
	var jvmWritten map[string]string
	// jvmOpaque is what is known of the JVM's properties when they are not
	// all known (mvnOpaqueStep).
	var jvmOpaque *mvnJVMOpaque
	if jvmState == mvnOn {
		system, unsure, setUnknown, written, opaque, verdict := mvnJVMConfig(jvm, func(name string) (string, mvnTri) {
			// The JVM opens it from its working directory, the start
			// directory; MAVEN_PROJECTBASEDIR is the directory of the .mvn.
			// Looked at only inside the clone, through no link, and no
			// larger than a build file (review 19, M-1: 256 MB was read).
			path := filepath.FromSlash(strings.ReplaceAll(name, mvnBaseDirMark, filepath.ToSlash(configDir)))
			if !filepath.IsAbs(path) {
				// Named against the start directory: this context is not
				// the one of every directory below the .mvn (review 19,
				// H-1: c10, c11).
				b.startBound = true
				path = filepath.Join(dir, path)
			}
			path = filepath.Clean(path)
			info, state := cloneEntry(s.root, path)
			switch {
			case state == mvnOff:
				return "", mvnOff
			case state == mvnUnknown || !info.Mode().IsRegular() || !regularBuildFile(s.root, path):
				return "", mvnUnknown
			}
			data, err := ReadManifest(path)
			if err != nil {
				return "", mvnUnknown
			}
			return string(data), mvnOn
		})
		if verdict == mvnConfigNotModelled {
			// Only what the JVM's properties decide is not known (case v18
			// of review 16: a pom's own property stands over them).
			b.systemUnread = true
			jvmOpaque = opaque
			s.note("the build's .mvn/jvm.config reads options from a file outside the repository or through a link, or names properties by a pattern: this reader does not read them, and the JVM's properties are not known", filepath.Join(mvn, "jvm.config"))
		} else if verdict == mvnConfigFlagsFile {
			return refused(errJVMFlagsFile.Error(), "jvm.config")
		} else if verdict == mvnConfigMovesUserHome || verdict == mvnConfigMovesMavenConf {
			by := ""
			for name, moves := range mvnDefaultSettingsMovers {
				if moves == verdict {
					by = "-D" + name
				}
			}
			return refused(errSettingsNotRead.Error()+" (by jvm.config "+by+")", "jvm.config")
		} else if verdict == mvnConfigJDKDependent {
			return refused(errJVMDependsOnTheJDK.Error(), "jvm.config")
		} else if verdict == mvnConfigShell {
			return refused("the build's .mvn/jvm.config holds a backslash, which the mvn script's echo reads as an escape on some machines and not on others: what reaches the JVM from that word on depends on the machine's shell, and what its command line says is not known", "jvm.config")
		} else if verdict != mvnConfigRead {
			return refused("the build's .mvn/jvm.config is not a list of options the JVM starts with, or holds one this reader does not model: what its command line says is not known", "jvm.config")
		}
		b.system, b.systemUnsure, b.systemSetUnknown = system, unsure, setUnknown
		jvmWritten = written
	}
	if configState != mvnOn {
		return b
	}
	args, verdict := mvnConfigArguments(config)
	if verdict != mvnConfigRead {
		return refused("the build's maven.config is one Maven does not start with, or holds an option this reader does not model: what its command line says is not known", "maven.config")
	}
	if args.emptyName != "" {
		return refused(errEmptyPropertyName.Error()+" (by "+strconv.Quote(args.emptyName)+")", "maven.config")
	}
	b.user, b.userUnsure, b.on, b.off = args.user, args.unsure, args.on, args.off
	b.narrowsReactor, b.nonRecursive = args.narrows, args.nonRecursive
	// Before the values are resolved (resolveUserValues drops a -D whose
	// reference is not known from user).
	var opaqueName, opaqueRef string
	if b.systemUnread {
		// What jvm.config sets after every source that may set the name
		// is known as written, and a step of a cycle as such
		// (resolveUserValues; P01, P08).
		reach := jvmOpaque.reach(b.user)
		jvmWritten = reach.known
		opaqueName, opaqueRef = mvnOpaqueStep(b.user, b.userUnsure, reach)
	}
	cycle := b.resolveUserValues(jvmWritten)
	// A file the config names is named against the start directory: -f,
	// -s, -gs, and the toolchains files (review 19, H-1: c14). -l names a
	// file Maven writes, which decides nothing read here. Marked before
	// any refusal below, which is the start directory's too (review 20,
	// M-A: a module's refused context was handed to the root).
	b.startBound = b.startBound || len(args.files) > 0 || args.namesSettings != "" || len(args.toolchains) > 0
	if cycle != nil {
		return refused(errUserValueCycle.Error()+" ("+mvnCycleText(cycle)+")", "maven.config")
	}
	if opaqueName != "" {
		return refused(errUserValueMayCycle.Error()+" (-D"+opaqueName+" refers to ${"+opaqueRef+"})", "maven.config")
	}
	for _, f := range args.toolchains {
		// Named against the start directory, and looked at only inside the
		// clone (cloneEntry): one that is not a file there is not one Maven
		// starts with, or not one this reader looks at.
		if info, state := cloneEntry(s.root, filepath.Clean(filepath.Join(dir, filepath.FromSlash(f)))); state != mvnOn || !info.Mode().IsRegular() {
			return refused("a toolchains file the build's maven.config names is not a file of the repository: Maven does not start without it, and what its command line says is not known", "maven.config")
		}
	}
	for _, f := range args.files {
		target := filepath.Clean(filepath.Join(dir, filepath.FromSlash(f)))
		// Looked at only inside the clone, through no link (cloneEntry): a
		// place outside it names no pom of the clone, and nothing there is
		// looked at.
		if info, state := cloneEntry(s.root, target); state == mvnOn && info.IsDir() {
			target = filepath.Join(target, "pom.xml")
		}
		b.altFile = append(b.altFile, target)
	}
	// A settings file it names (-s, -gs, in any form the option parser
	// takes, with any value or none; or by moving Maven's default ones with
	// -Duser.home or -Dmaven.conf) is not read (review 41: the
	// coordinator's decision; rounds 37 to 41 each stored versions Maven
	// does not give while modelling one):
	// the build's command line is not known, and every row it would decide
	// is withheld. The machine's own settings (~/.m2/settings.xml, the
	// installation's) are never read.
	if args.namesSettings != "" {
		b.unread = model.VersionReasonValueNotRead
		s.note(errSettingsNotRead.Error()+" (by "+args.namesSettings+")", filepath.Join(mvn, "maven.config"))
	}
	return b
}

// errEmptyPropertyName: a -D whose name trims to nothing makes
// System.setProperty throw (key can't be empty), and Maven does not start
// (review 44, L1); the note adds the option as written.
var errEmptyPropertyName = errors.New("the build's maven.config sets a property whose name is empty, with which Maven does not start: what its command line says is not known")

// errUserValueCycle: a -D of maven.config whose value refers back to itself
// makes Maven stop before it reads a pom (resolveUserValues); the note adds
// the cycle.
var errUserValueCycle = errors.New("the build's maven.config gives a property a value that refers back to itself, with which Maven does not start: what its command line says is not known")

// mvnCycleNamesListed bounds the names the cycle note lists: the figure is
// pomChainLimit, the bound of the other short lists a build writes
// (mvnExtensionsListed). A maven.config of 50,000 -D options in one cycle
// was a note of 550 KB (whole-chunk review 2, M2-I6).
const mvnCycleNamesListed = pomChainLimit

// mvnCycleText is the cycle for the note: its names in the order they
// refer, the first mvnCycleNamesListed of them, and how many more there are.
func mvnCycleText(cycle []string) string {
	if len(cycle) <= mvnCycleNamesListed {
		return strings.Join(cycle, " -> ")
	}
	return strings.Join(cycle[:mvnCycleNamesListed], " -> ") + " -> and " + strconv.Itoa(len(cycle)-mvnCycleNamesListed) + " more"
}

// errSettingsNotRead: a build that names a settings file, or moves where
// Maven looks for its own, is not read; the note adds the option that did
// (review 43, L1).
var errSettingsNotRead = errors.New("the build's command line names a settings file (-s, -gs) or moves where Maven looks for one (-Duser.home, -Dmaven.conf), which this reader does not read: what its command line says is not known")

// errJVMDependsOnTheJDK: a jvm.config -D with which whether the JVM starts
// depends on the JDK (mvnJVMPropertyDependsOnTheJDK; whole-chunk review 5,
// R5-M3).
var errJVMDependsOnTheJDK = errors.New("the build's .mvn/jvm.config sets java.security.manager, or java.ext.dirs or java.endorsed.dirs to a value, with which whether the JVM starts depends on the JDK the build runs on: what its command line says is not known")

// errJVMFlagsFile: the flags file jvm.config names (-XX:Flags) is not
// there, or holds a word the JVM does not take, and Maven does not start;
// or the reader cannot tell (mvnFlagsFileVerdict).
var errJVMFlagsFile = errors.New("the build's .mvn/jvm.config names a flags file (-XX:Flags) that is not a file of the repository, or that holds a word this reader does not know the JVM takes: Maven does not start with it, or whether it starts is not known, and what its command line says is not known")

// errUserValueMayCycle: the JVM's properties are not all known (an options
// file this reader does not read, a pattern in a -D name), and a -D of
// maven.config refers, at once or through what jvm.config sets after them,
// to a name they may set, to a value that may refer back (mvnOpaqueStep);
// the note adds the -D and the name.
var errUserValueMayCycle = errors.New("the build's maven.config gives a property a value that refers to a JVM property an options file or a pattern of jvm.config may set, which this reader does not read, and which may refer back to it, a cycle with which Maven does not start: what its command line says is not known")

// mvnOpaqueSource is a place of jvm.config whose JVM properties the reader
// does not read: an options file it does not read (any name: prefix ""), or
// a -D word with a pattern in its name (the names that begin with the
// word's literal start: -Dz* makes zb, never b). at is its place among the
// options.
type mvnOpaqueSource struct {
	prefix string
	at     int
}

// mvnJVMOpaque is what is known of the JVM's properties of a jvm.config
// whose properties are not all known (mvnJVMConfig): the value of the last
// -D of each name (value), the place of that -D, and the sources.
type mvnJVMOpaque struct {
	// system and asWritten are mvnJVMConfig's: the value of a name its last
	// -D gives, else that -D's value as written.
	system, asWritten map[string]string
	last              map[string]int
	sources           []mvnOpaqueSource
}

// value is the value of the last -D of name, as written.
func (o *mvnJVMOpaque) value(name string) string {
	if v, ok := o.system[name]; ok {
		return v
	}
	return o.asWritten[name]
}

// mvnOpaqueReach is what reach worked out: the value as written of each
// name jvm.config sets that no source may set after it (known), and the
// names a source may set after jvm.config's last -D of them (may).
type mvnOpaqueReach struct {
	known map[string]string
	may   map[string]bool
	// all: nothing is known of the sources (a nil mvnJVMOpaque), and any
	// name may be set.
	all bool
}

// reach works out mvnOpaqueReach for the names jvm.config sets and the
// names that its values and user's values refer to. A name is one a source
// may set when a source whose prefix begins it stands after jvm.config's
// last -D of it (or there is none): the JVM takes the last -D of a name,
// and an options file's options and a pattern's expansion stand at their
// word's place (O1 builds with -Db=1 after the file, O1c is refused with it
// before). Computed once per context: the sources' prefixes and the names
// are sorted together, once, and swept with a stack of the prefixes that
// begin the name in hand (every string a prefix begins sorts after it,
// before any other string, so a prefix leaves the stack only when no later
// name begins with it), which gives each name the latest source that may
// set it: O(n log n) comparisons of the n names and sources, each of at
// most the length of the shorter, n bounded by the two files' words and
// references (TestTheOpaqueReachIsBoundedInWork).
func (o *mvnJVMOpaque) reach(user map[string]string) mvnOpaqueReach {
	if o == nil {
		return mvnOpaqueReach{all: true}
	}
	type item struct {
		s     string
		at    int32 // the places are counted in an int, of words of one file
		query bool
	}
	// The names, each as often as it is written (the answer is the same
	// for each time).
	items := make([]item, 0, len(o.sources)+len(o.last))
	for _, src := range o.sources {
		items = append(items, item{s: src.prefix, at: int32(min(src.at, math.MaxInt32))})
	}
	for name := range o.last {
		items = append(items, item{s: name, query: true})
		for _, ref := range pomReferenceNames(o.value(name)) {
			items = append(items, item{s: ref, query: true})
		}
	}
	for _, value := range user {
		for _, ref := range pomReferenceNames(value) {
			items = append(items, item{s: ref, query: true})
		}
	}
	// A source before a name of the same text: its prefix begins it.
	slices.SortFunc(items, func(a, b item) int {
		if c := strings.Compare(a.s, b.s); c != 0 {
			return c
		}
		if a.query == b.query {
			return 0
		}
		if a.query {
			return 1
		}
		return -1
	})
	type open struct {
		prefix string
		latest int32
	}
	var stack []open
	r := mvnOpaqueReach{known: map[string]string{}, may: map[string]bool{}}
	for _, it := range items {
		for len(stack) > 0 && !strings.HasPrefix(it.s, stack[len(stack)-1].prefix) {
			stack = stack[:len(stack)-1]
		}
		latest := int32(0) // the places start at 1
		if len(stack) > 0 {
			latest = stack[len(stack)-1].latest
		}
		if !it.query {
			stack = append(stack, open{prefix: it.s, latest: max(latest, it.at)})
			continue
		}
		// A name jvm.config does not set has no place (0), before every
		// source. A name written twice is answered alike both times.
		if at, set := o.last[it.s]; int(latest) > at {
			r.may[it.s] = true
		} else if set {
			r.known[it.s] = o.value(it.s)
		}
	}
	return r
}

// mvnOpaqueStep is, for a build whose JVM properties are not all known
// (systemUnread), the first -D of user, by name in byte order, whose value
// refers, at once or through the values jvm.config sets after every source
// that may set them (reach's known), to a name a source may set (reach's
// may), and that name; "" when there is none (whole-chunk review 5, R5-M5:
// Maven 3.10.0 refuses Jc, C7, C8, C9 and C13, where the reader gave 2.0).
// A name is no such step when a -D of maven.config sets it (its own value is
// followed by mvnUserCycle), when it is a session directory (resolved
// first), when the machine sets it after jvm.config (mvnSetAfterJVMConfig:
// C4, C10, built by Maven), when jvm.config sets it after every source that
// may (its value is followed instead: O1, O1b, P04, P09, P10), and when no
// source may set it (a pattern whose literal start does not begin it: O2,
// O2b, O3, O10, P03); every other name is, an environment variable's (env.X:
// a -D of the JVM stands over it, C7), a field of the model's
// (project.version, C8), MavenCli's (C9) and a name the JDK may set again
// (C11, as P08k) among them. A cycle among the values jvm.config sets is
// mvnUserCycle's (P01, P08). Each value of jvm.config is walked once: O(n)
// in the references.
func mvnOpaqueStep(user map[string]string, userUnsure map[string]bool, reach mvnOpaqueReach) (name, ref string) {
	// walked are the names of jvm.config whose values were walked (or are
	// being walked: a cycle among them is mvnUserCycle's). The walk keeps
	// its own stack of the references still to look at, in the order they
	// are written (a chain of 300,000 values is no 300,000 calls deep).
	walked := map[string]bool{}
	var pending []string
	push := func(value string) {
		refs := pomReferenceNames(value)
		for i := len(refs) - 1; i >= 0; i-- {
			pending = append(pending, refs[i])
		}
	}
	for _, name := range sortedKeys(user) {
		pending = pending[:0]
		push(user[name])
		for len(pending) > 0 {
			ref := pending[len(pending)-1]
			pending = pending[:len(pending)-1]
			if _, set := user[ref]; set || userUnsure[ref] || mvnSessionDirectories[ref] || mvnSetAfterJVMConfig[ref] {
				continue
			}
			if reach.all || reach.may[ref] {
				return name, ref
			}
			if v, ok := reach.known[ref]; ok && !walked[ref] {
				walked[ref] = true
				push(v)
			}
		}
	}
	return "", ""
}

func (s *mvnBuilds) note(msg, path string) {
	if s.warn != nil {
		s.warn(msg, path, errMvnContext)
	}
}

// signature is a text that is the same for two contexts that answer every
// question alike: a SHA-256 digest of all they say, of one size whatever
// they hold (review 37, N1: a text of each value, held by each context and
// each key made of it, was gigabytes for a settings file of many short
// properties). Every field goes into the digest with its length before it
// (mvnSigWriter), so no value or name can stand for a field boundary
// (review 37, N2: -Px\x02y and -Px,y were one context). A merged context
// answers by its parts too (profileStates decides each profile by each
// part), so its signature holds their ids, one for each signature
// (mvnBuilds.ids; review 33, F1; review 35, H2). One that merges none is
// its fieldSignature.
func (b *mvnBuild) signature() string {
	if len(b.parts) == 0 {
		return b.fieldSignature()
	}
	w := newMvnSigWriter()
	w.str(b.fieldSignature())
	w.num(len(b.parts))
	for _, part := range b.parts {
		w.num(part.id)
	}
	return w.sum()
}

// fieldSignature is signature without the parts: what a context says by
// its own fields, its fallback root directory among them (whole-chunk
// review 2, M2-1: two builds started in different directories with no
// other difference were one context, and a pom both list was read as the
// first's).
func (b *mvnBuild) fieldSignature() string { return b.fields(true) }

// readingSignature is fieldSignature without the fallback root directory,
// worked out once: readsByRoot counts the contexts a walk reads by it
// (review 35, M1: a merge is read as one reading of its fields). What it
// bounds is the readings of imported poms, each in a context of its own
// (importSignature), and the fallback root decides no imported pom's
// reading (an imported pom has no <file> activation: fileState): builds
// that differ only in it are one reading there (whole-chunk review 2,
// M2-1: counted apart, 31 roots of two contexts, each with a .mvn of its
// own, were 31 and past the bound). indexRoots does not count a pom's
// contexts by it (mvnRootContexts counts contexts: whole-chunk review 4,
// M4-1 reverted review 3's M3-1).
func (b *mvnBuild) readingSignature() string {
	if b.readSig == "" {
		b.readSig = b.fields(false)
	}
	return b.readSig
}

// fields is the digest of what the context says by its own fields, the
// fallback root directory with them when withRoot.
func (b *mvnBuild) fields(withRoot bool) string {
	w := newMvnSigWriter()
	w.str(b.unread)
	w.flag(b.systemUnread)
	if withRoot {
		w.flag(b.rootUnknown)
		w.str(b.fallbackRoot())
	}
	for _, m := range []map[string]string{b.user, b.system} {
		w.num(len(m))
		for _, k := range sortedKeys(m) {
			w.str(k)
			w.str(m[k])
		}
	}
	for _, m := range []map[string]bool{b.on, b.off, b.idUnsure, b.userUnsure, b.userSetUnknown, b.systemUnsure, b.systemSetUnknown} {
		w.strs(sortedBoolKeys(m))
	}
	return w.sum()
}

// mvnSigWriter writes the fields of a signature into a running SHA-256,
// each with its length before it.
type mvnSigWriter struct {
	h   hash.Hash
	buf [binary.MaxVarintLen64]byte
}

func newMvnSigWriter() *mvnSigWriter { return &mvnSigWriter{h: sha256.New()} }

// num writes a number.
func (w *mvnSigWriter) num(n int) {
	k := binary.PutVarint(w.buf[:], int64(n))
	w.h.Write(w.buf[:k])
}

// str writes a text, its length first.
func (w *mvnSigWriter) str(s string) {
	w.num(len(s))
	// A hash.Hash never returns an error from Write.
	_, _ = io.WriteString(w.h, s)
}

// strs writes a list of texts, its length first.
func (w *mvnSigWriter) strs(list []string) {
	w.num(len(list))
	for _, s := range list {
		w.str(s)
	}
}

// flag writes a truth.
func (w *mvnSigWriter) flag(f bool) {
	if f {
		w.num(1)
	} else {
		w.num(0)
	}
}

// sum is the digest of what was written.
func (w *mvnSigWriter) sum() string { return string(w.h.Sum(nil)) }

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedBoolKeys(m map[string]bool) []string {
	s := make(map[string]string, len(m))
	for k := range m {
		s[k] = ""
	}
	return sortedKeys(s)
}

// mvnConfigDir is the directory, from start upwards and no higher than the
// clone, that has a .mvn directory. mvnOff: none has. mvnUnknown: the
// nearest .mvn is a symbolic link or cannot be looked at, and no link is
// followed; dir is then the directory that holds it.
func mvnConfigDir(root, start string) (dir string, state mvnTri) {
	root, dir = filepath.Clean(root), filepath.Clean(start)
	if !pathWithin(root, dir) {
		return "", mvnOff
	}
	for {
		info, err := os.Lstat(filepath.Join(dir, ".mvn"))
		switch {
		case err == nil && info.IsDir():
			return dir, mvnOn
		case err == nil && info.Mode()&os.ModeSymlink != 0:
			return dir, mvnUnknown
		case err != nil && !errors.Is(err, fs.ErrNotExist):
			return dir, mvnUnknown
		}
		// A regular file named .mvn is no directory: Maven goes on upwards.
		if dir == root {
			return "", mvnOff
		}
		up := filepath.Dir(dir)
		if up == dir {
			return "", mvnOff
		}
		dir = up
	}
}

// What came of reading a maven.config.
const (
	// mvnConfigRead: every line is an option this reader knows.
	mvnConfigRead = iota
	// mvnConfigRefused: Maven does not start with the file.
	mvnConfigRefused
	// mvnConfigNotModelled: a line is an option this reader does not know;
	// what Maven makes of it is not known.
	mvnConfigNotModelled
	// mvnConfigShell: what reaches the JVM depends on the machine's shell
	// (a backslash in jvm.config).
	mvnConfigShell
	// mvnConfigMovesUserHome and mvnConfigMovesMavenConf: jvm.config sets
	// -Duser.home or -Dmaven.conf, which move where Maven looks for its
	// settings files (mvnDefaultSettingsMovers; review 43, L1: the note
	// names which).
	mvnConfigMovesUserHome
	mvnConfigMovesMavenConf
	// mvnConfigJDKDependent: whether the JVM starts with jvm.config depends
	// on the JDK the build runs on (mvnJVMPropertyDependsOnTheJDK).
	mvnConfigJDKDependent
	// mvnConfigFlagsFile: the flags file jvm.config names is one the JVM
	// does not start with, or one this reader does not know it starts with
	// (mvnFlagsFileVerdict).
	mvnConfigFlagsFile
)

// mvnArguments are the arguments of a maven.config that can change a model.
type mvnArguments struct {
	user map[string]string
	// unsure are the names a -D gives a value that is no version a build
	// could write: a control byte, or bytes that are not UTF-8 (review 15b,
	// F8: such a value became a version).
	unsure  map[string]bool
	on, off map[string]bool
	// namesSettings is the first option by which it names a settings file
	// (-s, -gs, in any form), or moves where Maven looks for its default
	// ones (-Duser.home, -Dmaven.conf); "" for none. Maven asks hasOption,
	// then takes the first value (review 42, F1): a later or empty value
	// names one as well.
	namesSettings string
	// emptyName is the first -D whose name trims to nothing, as written
	// (review 44, L1); "" for none.
	emptyName string
	files     []string
	// toolchains are the toolchains files it names (-t, -gt): Maven does
	// not start when one is not there (probe L2 of batch 16).
	toolchains []string
	// narrows is the first option that builds fewer projects than the
	// <modules> entries list (mvnReactorNarrowingOptions), as written; ""
	// for none. It changes no model, and is recorded for the reactor
	// (0.30.4, pomTree.inEveryReactorOf).
	narrows string
	// nonRecursive: one of its options, the first or a later one, is -N
	// (mvnNonRecursiveOptions).
	nonRecursive bool
}

// mvnReactorNarrowingOptions are the options of Maven's command line, by
// either name, that build fewer projects than the reactor's <modules>
// entries list: a project list, a resume point, no recursion into modules
// (mvn --help). -am and -amd add projects and narrow nothing.
var mvnReactorNarrowingOptions = map[string]bool{
	"pl": true, "projects": true, "rf": true, "resume-from": true, "N": true, "non-recursive": true,
}

// mvnNonRecursiveOptions are, of those, the ones under which Maven does not
// read the poms of the modules at all: a project list and a resume point
// leave projects out of a build whose poms were all read, so a BOM import
// of a module they leave out is still found in the build, and under -N it
// is not (Maven 3.10.3: "Non-resolvable import POM";
// pomTree.inEveryReactorOf).
var mvnNonRecursiveOptions = map[string]bool{"N": true, "non-recursive": true}

// mvnBuilders are the build strategies Maven 3.10.0 has without an
// extension; another id, or another case, is refused (probe L2 of batch
// 16, case m23 of review 16: --builder smart).
var mvnBuilders = map[string]bool{"singlethreaded": true, "multithreaded": true}

// mvnColors are the values of --color mvn --help lists as supported; Maven
// refuses another, or another case (probe L2 of batch 16).
var mvnColors = map[string]bool{"auto": true, "always": true, "never": true}

// mvnThreads matches a -T value this reader knows Maven takes: a whole
// number, or a number of cores (C) by a decimal; Maven refuses 0, a
// negative number and a word (probe L2 of batch 16), and another spelling
// of a number is not modelled.
var mvnThreads = regexp.MustCompile(`^(?:[0-9]+|[0-9]*\.?[0-9]+C)$`)

// mvnOptionValue is what Maven makes of the value of a value option that
// it checks before it builds: mvnOn taken, mvnOff refused, mvnUnknown not
// modelled.
func mvnOptionValue(name, value string) mvnTri {
	switch name {
	case "b", "builder":
		if mvnBuilders[value] {
			return mvnOn
		}
		// An extension may bring another builder; none is modelled.
		return mvnOff
	case "color":
		if mvnColors[value] {
			return mvnOn
		}
		return mvnOff
	case "T", "threads":
		// Maven trims the value (case m16 of review 16: -T 1C on one line).
		value = mvnTrim(value)
		if !mvnThreads.MatchString(value) {
			return mvnUnknown
		}
		if strings.Trim(strings.TrimSuffix(value, "C"), "0.") == "" {
			return mvnOff // not positive
		}
		return mvnOn
	}
	return mvnOn
}

// The options of Maven's command line, by what this reader does with them:
// mvnFlagOptions take no value and change no model; mvnValueOptions take one
// and change no model; mvnNoBuildOptions make Maven do something else than
// build. Each is listed by its short name and its long name, as the help of
// Maven 3.10.0 lists them (mvn --help); an option that is not listed is
// not modelled, and a config that holds one is not read. The options that CAN change a model are read by
// mvnConfigArguments: -D/--define, -P/--activate-profiles, -s/--settings,
// -gs/--global-settings and -f/--file.
var (
	mvnFlagOptions = map[string]bool{
		"am": true, "also-make": true, "amd": true, "also-make-dependents": true, "B": true, "batch-mode": true,
		"C": true, "strict-checksums": true, "c": true, "lax-checksums": true, "cpu": true, "check-plugin-updates": true,
		"e": true, "errors": true, "fae": true, "fail-at-end": true, "ff": true, "fail-fast": true, "fn": true, "fail-never": true,
		"N": true, "non-recursive": true, "npr": true, "no-plugin-registry": true,
		"npu": true, "no-plugin-updates": true, "nsu": true, "no-snapshot-updates": true, "ntp": true, "no-transfer-progress": true,
		"o": true, "offline": true, "q": true, "quiet": true, "U": true, "update-snapshots": true, "up": true, "update-plugins": true,
		"V": true, "show-version": true, "X": true, "debug": true, "itr": true, "ignore-transitive-repositories": true,
		"raw-streams": true, "UA": true, "update-artifacts": true, "UM": true, "update-metadata": true,
	}
	mvnValueOptions = map[string]bool{
		"b": true, "builder": true, "gt": true, "global-toolchains": true, "l": true, "log-file": true,
		"pl": true, "projects": true, "rf": true, "resume-from": true, "t": true, "toolchains": true,
		"T": true, "threads": true, "color": true, "artifacts-update-policy": true, "metadata-update-policy": true,
	}
	mvnNoBuildOptions = map[string]bool{"h": true, "help": true, "v": true, "version": true,
		"emp": true, "encrypt-master-password": true, "ep": true, "encrypt-password": true}
	// mvnRefusedOptions are the options mvn --help marks UNSUPPORTED: "Use
	// of this option will make Maven invocation fail" (probe L2 of batch
	// 16, case m26 of review 16).
	mvnRefusedOptions = map[string]bool{"llr": true, "legacy-local-repository": true}
	// mvnModelOptions are the options read, by either name, to the letter
	// they are kept under.
	mvnModelOptions = map[string]byte{"D": 'D', "define": 'D', "P": 'P', "activate-profiles": 'P',
		"s": 's', "settings": 's', "gs": 'g', "global-settings": 'g', "f": 'f', "file": 'f'}
)

// mvnUnquoted is a token of maven.config, or the value of one of its
// options, as Maven's command-line parser takes it: a double quote at its
// start and at its end, with none between, is taken off (probes Q: a whole
// line in quotes, -P"p", -D"n=v"; and not -Dn="v", nor single quotes).
func mvnUnquoted(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' && !strings.Contains(s[1:len(s)-1], `"`) {
		return s[1 : len(s)-1]
	}
	return s
}

// mvnConfigArguments reads a maven.config as Maven 3.10.0 was seen to
// (probes M2, V1 to V4, S11, S24, Q): one argument a line; a line that
// starts with # is a comment; an option is written by its short name with
// one dash or its long name with one dash or two; its value is on the next
// line, or after an equals sign for a long name, or against a short name of
// one letter (-Dn=v, -Pp, -T 1C, where what follows the letter is the value,
// a space included).
func mvnConfigArguments(content string) (args mvnArguments, verdict int) {
	args = mvnArguments{user: map[string]string{}, on: map[string]bool{}, off: map[string]bool{}}
	if strings.ContainsRune(content, 0) {
		return args, mvnConfigNotModelled // no text: nothing of it is taken for a value
	}
	var lines []string
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimRight(line, " \t\r")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if line[0] == ' ' || line[0] == '\t' {
			return args, mvnConfigRefused // Maven does not start (probe M2)
		}
		lines = append(lines, mvnUnquoted(line))
	}
	set := func(option byte, value string) {
		value = mvnUnquoted(value)
		switch option {
		case 'D':
			// MavenCli.populateProperties (javap offsets 62-113): with an
			// "=" after the first character (offset 73, ifgt), the name is
			// the text before it, trimmed as Java trims (String.trim: every
			// character at or below U+0020, at both ends; mvnTrim), and the
			// value is the rest, not trimmed; otherwise (no "=", or one in
			// front: review 44, H) the whole text trimmed is the name and
			// the value is "true" (review 43, H1). A name that trims to
			// nothing makes System.setProperty throw, and Maven does not
			// start (review 44, L1).
			name, v := mvnTrim(value), "true"
			if i := strings.IndexByte(value, '='); i > 0 {
				name, v = mvnTrim(value[:i]), value[i+1:]
			}
			if name == "" {
				if args.emptyName == "" {
					args.emptyName = "-D" + value
				}
				return
			}
			args.user[name] = v
			if _, moves := mvnDefaultSettingsMovers[name]; moves && args.namesSettings == "" {
				args.namesSettings = "-D" + name
			}
			delete(args.unsure, name)
			if !utf8.ValidString(v) || strings.IndexFunc(v, unicode.IsControl) >= 0 {
				if args.unsure == nil {
					args.unsure = map[string]bool{}
				}
				args.unsure[name] = true
			}
		case 'P':
			for _, id := range strings.Split(value, ",") {
				id = mvnTrim(id)
				switch {
				case id == "":
				case strings.HasPrefix(id, "!") || strings.HasPrefix(id, "-"):
					args.off[id[1:]] = true
				case strings.HasPrefix(id, "+"):
					args.on[id[1:]] = true
				default:
					args.on[id] = true
				}
			}
		case 's':
			if args.namesSettings == "" {
				args.namesSettings = "-s"
			}
		case 'g':
			if args.namesSettings == "" {
				args.namesSettings = "-gs"
			}
		case 'f':
			args.files = append(args.files, value)
		}
	}
	// valued checks the value of a value option Maven checks, and keeps a
	// toolchains file's name.
	valued := func(name, value string) (int, bool) {
		value = mvnUnquoted(value)
		switch name {
		case "t", "toolchains", "gt", "global-toolchains":
			args.toolchains = append(args.toolchains, value)
		}
		switch mvnOptionValue(name, value) {
		case mvnOff:
			return mvnConfigRefused, false
		case mvnUnknown:
			return mvnConfigNotModelled, false
		}
		return mvnConfigRead, true
	}
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if !strings.HasPrefix(line, "-") {
			return args, mvnConfigRefused // a goal, a byte-order mark: no option
		}
		name := strings.TrimPrefix(strings.TrimPrefix(line, "-"), "-")
		long := strings.HasPrefix(line, "--")
		// next is the value written on the line after the option.
		next := func() (string, bool) {
			if i+1 >= len(lines) {
				return "", false
			}
			i++
			return lines[i], true
		}
		if option, model := mvnModelOptions[name]; model || mvnFlagOptions[name] || mvnValueOptions[name] || mvnNoBuildOptions[name] || mvnRefusedOptions[name] {
			if mvnReactorNarrowingOptions[name] && args.narrows == "" {
				args.narrows = line
			}
			if mvnNonRecursiveOptions[name] {
				args.nonRecursive = true
			}
			switch {
			case mvnNoBuildOptions[name]:
				return args, mvnConfigRefused
			case mvnFlagOptions[name]:
			case mvnRefusedOptions[name]:
				return args, mvnConfigRefused
			default:
				v, ok := next()
				if !ok || mvnStartsWithAnOption(v) {
					// No value, or a line GnuParser takes for an option:
					// Parser.processArgs stops at it, and the option has no
					// argument (review 44, L2: --define, then -Dv=3.0).
					return args, mvnConfigRefused
				}
				if model {
					set(option, v)
				}
				if verdict, ok := valued(name, v); !ok {
					return args, verdict
				}
			}
			continue
		}
		if head, value, has := strings.Cut(name, "="); has {
			if option, model := mvnModelOptions[head]; model && len(head) > 1 {
				set(option, value)
				continue
			}
			if mvnValueOptions[head] && len(head) > 1 {
				if verdict, ok := valued(head, value); !ok {
					return args, verdict
				}
				if mvnReactorNarrowingOptions[head] && args.narrows == "" {
					args.narrows = line
				}
				continue
			}
		}
		if long || name == "" {
			return args, mvnConfigNotModelled
		}
		// A short name of one letter with its value against it; Maven parses
		// with GnuParser, whose flatten (commons-cli 1.11.0, javap offsets
		// 121-192) splits a word at its first "=" when what is before it is
		// an option, so exactly one "=" against the letter is dropped
		// (review 43, H2: -D=v=3.0, -P=p; review 44, L3).
		letter, attached := name[:1], name[1:]
		attached = strings.TrimPrefix(attached, "=")
		switch option, model := mvnModelOptions[letter]; {
		case model:
			set(option, attached)
		case mvnValueOptions[letter]:
			if verdict, ok := valued(letter, attached); !ok {
				return args, verdict
			}
		default:
			return args, mvnConfigNotModelled
		}
	}
	// An id both asked for and asked off is off (M2: -Pp,!q then -Pq).
	for id := range args.off {
		delete(args.on, id)
	}
	return args, mvnConfigRead
}

// mvnStartsWithAnOption reports whether GnuParser.flatten makes an option
// of the first word it makes of word (javap offsets 121-192): the word
// without its leading dashes is one, or what is before its first "=" is, or
// its first two characters are; Parser.processArgs takes no such word for a
// value (review 44, L2).
func mvnStartsWithAnOption(word string) bool {
	if !strings.HasPrefix(word, "-") || len(word) < 2 {
		return false
	}
	known := func(name string) bool {
		_, model := mvnModelOptions[name]
		return model || mvnFlagOptions[name] || mvnValueOptions[name] || mvnNoBuildOptions[name] || mvnRefusedOptions[name]
	}
	stripped := strings.TrimPrefix(word, "-")
	if strings.HasPrefix(word, "--") {
		stripped = word[2:]
	}
	if known(stripped) {
		return true
	}
	if head, _, has := strings.Cut(stripped, "="); has && known(head) {
		return true
	}
	return known(word[1:2])
}

// mvnJVMOptionsWithAValue are the options of the java launcher that take
// the next word as their value (java --help and java --help-extra of the
// JDK the harness runs; probes F3 of batch 13: --add-opens, --add-exports,
// --add-modules and -cp with a space were read).
var mvnJVMOptionsWithAValue = map[string]bool{
	"-cp": true, "-classpath": true, "--class-path": true, "-p": true, "--module-path": true, "--upgrade-module-path": true,
	"--add-modules": true, "--enable-native-access": true, "--enable-final-field-mutation": true, "--add-reads": true,
	"--add-exports": true, "--add-opens": true, "--limit-modules": true, "--patch-module": true, "--source": true,
}

// mvnJVMModuleLists are the options whose value is a list of modules or
// packages, which the JVM refuses when it starts with a dash in the
// OPTION=value form; --module-path, --class-path, --upgrade-module-path,
// --enable-native-access and --enable-final-field-mutation take it (java
// OPTION=-x -version by exit status; review 24, F7).
var mvnJVMModuleLists = map[string]bool{"--add-modules": true, "--limit-modules": true, "--add-opens": true,
	"--add-exports": true, "--add-reads": true, "--patch-module": true}

// mvnJVMOptionsNotModelled are the options of the java launcher after
// which Maven does not run, or that run code of their own before it
// (-javaagent: an agent may set any property), or read options from a file
// of the building machine (@file, which the JVM reads from its working
// directory).
var mvnJVMOptionsNotModelled = map[string]bool{
	"-m": true, "--module": true, "-d": true, "--describe-module": true, "--list-modules": true, "-jar": true,
	"-version": true, "--version": true, "-?": true, "-h": true, "-help": true, "--help": true, "-X": true,
	"--help-extra": true, "--dry-run": true, "--validate-modules": true,
}

// mvnJVMOptionFiles are the options, by the start of the word, that make
// the JVM read more options from a file, as @file does: -XX:VMOptionsFile
// reads any option, -D included (the JVM's argument parser, which java -X
// and java --help-extra do not list; the other -XX options that name a
// file, from java -XX:+PrintFlagsFinal of the JDK the harness runs, read
// compiler commands, class lists, archives and logs, and no option). An
// options file of the clone is read as the JVM reads it
// (mvnVMOptionsWords; cases v11, v12, v18 of review 16); one elsewhere is
// not modelled. -XX:Flags reads flags and never an option (mvnFlagsFile).
var mvnJVMOptionFiles = []string{mvnVMOptionsFile}

// mvnVMOptionsFile is the option that names an options file.
const mvnVMOptionsFile = "-XX:VMOptionsFile="

// mvnFlagsFile is the option that names a flags file: the JVM's
// settings-file reader takes each of its words for a -XX flag, without the
// -XX: (a -D or any other option is no flag: F4, X04), and the JVM does not
// start when the file is not there or holds a word it does not take (whole
// chunk review 6, RV6-M2: F1, F2, F4). It sets no property (F3, O9: until
// 0.29.314 it was read as a source of properties the reader does not know).
const mvnFlagsFile = "-XX:Flags="

// mvnFlagsFileFlags are the flags a flags file may hold that this reader
// knows every JVM Maven 3.10.0 runs on takes, by name: the three collectors
// every HotSpot from JDK 8 to 27 has (mvnGCSelectors), and six boolean
// flags every HotSpot of those years declares on every platform, which
// change nothing Maven reads. Each was taken by the JDK the harness runs
// (X03, X14, X24, X28, X29, X30, X31, X38, X39, X44, X48, X49). The JDK has
// hundreds more, and which it has (UseCompressedOops only on a 64-bit JVM,
// X37), of which type, with which values (MaxHeapSize=64m, X18), and which
// need another flag unlocked first, is the JDK's: a word that is not + or -
// and one of these leaves whether Maven starts not known (X33: a flag the
// JDK refuses beside -XX:+IgnoreUnrecognizedVMOptions, with which Maven
// builds).
var mvnFlagsFileFlags = map[string]bool{
	"UseSerialGC": true, "UseParallelGC": true, "UseG1GC": true,
	"HeapDumpOnOutOfMemoryError": true, "AlwaysPreTouch": true, "UseNUMA": true, "TieredCompilation": true,
	"UnlockDiagnosticVMOptions": true, "UnlockExperimentalVMOptions": true,
}

// mvnGCSelectors are the flags that choose the collector, on any HotSpot
// from JDK 8 to 27. The JVM does not start when more than one is on once
// the flags file and then the command line are read (X07, X19; the
// command line's stand over the file's, X20, X35, X50, X51), nor when one
// the machine would choose by itself is switched off and none is on (X46:
// G1 is this machine's choice, Serial a machine with one processor's), so
// that a flags file that names one is read when exactly one is on.
var mvnGCSelectors = map[string]bool{
	"UseSerialGC": true, "UseParallelGC": true, "UseParallelOldGC": true, "UseG1GC": true,
	"UseConcMarkSweepGC": true, "UseParNewGC": true, "UseZGC": true, "UseShenandoahGC": true, "UseEpsilonGC": true,
}

// mvnGCWord is the collector flag a command-line word switches, as "+Name"
// or "-Name" (-XX:+UseG1GC is "+UseG1GC"); ok is false for any other word.
func mvnGCWord(w string) (string, bool) {
	flag, ok := strings.CutPrefix(w, "-XX:")
	if ok && len(flag) > 1 && (flag[0] == '+' || flag[0] == '-') && mvnGCSelectors[flag[1:]] {
		return flag, true
	}
	return "", false
}

// mvnFlagsWords splits a flags file into its words as the JVM's
// settings-file reader does (Arguments::process_settings_file of HotSpot,
// probes X01 to X51 on the JDK the harness runs): white space (C's isspace)
// separates them; a # met in white space begins a comment to the end of the
// line (X02, X22, X23); inside a word, a single or a double quote takes
// everything to the next quote of its kind, white space included, and is
// dropped (X41), and a line end ends the word all the same; a quote that
// begins a word is a character of it (X08, X32); a NUL ends what the JVM
// reads of a word. A word longer than the JVM's buffer ends its reading of
// the file, and is no flag this reader knows either way. One pass, O(n) in
// the file's bytes.
func mvnFlagsWords(text string) []string {
	var words []string
	var w []byte
	white, comment, inQuote := true, false, false
	var quote byte
	emit := func() {
		if i := bytes.IndexByte(w, 0); i >= 0 {
			w = w[:i]
		}
		words = append(words, string(w))
		w = w[:0]
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		switch {
		case white && comment:
			comment = c != '\n'
		case white && c == '#':
			comment = true
		case white && !mvnCSpace(c):
			white = false
			w = append(w, c)
		case white:
		case c == '\n' || (!inQuote && mvnCSpace(c)):
			emit()
			white, inQuote = true, false
		case !inQuote && (c == '\'' || c == '"'):
			inQuote, quote = true, c
		case inQuote && c == quote:
			inQuote = false
		default:
			w = append(w, c)
		}
	}
	if !white {
		emit()
	}
	return words
}

// mvnCSpace is C's isspace in the C locale.
func mvnCSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

// mvnFlagsFileVerdict is mvnConfigRead for a flags file the JVM starts
// with on every machine, and mvnConfigFlagsFile otherwise: name is as the
// last -XX:Flags writes it, pattern whether its word holds a pattern, gc the
// collector words of the command line in order (mvnGCWord), and optionsFile
// the clone's lookup mvnJVMConfig was given. A file that is not there (F1,
// F2, X10, X11) is one the JVM refuses; one outside the clone, behind a
// link, larger than a build file, a directory (X12, which the JVM reads as
// an empty file) or named by a pattern is not read, and what it holds
// decides whether Maven starts (O9 builds, F5 is refused).
func mvnFlagsFileVerdict(name string, pattern bool, gc []string, optionsFile func(name string) (string, mvnTri)) int {
	if pattern || optionsFile == nil {
		return mvnConfigFlagsFile
	}
	text, state := optionsFile(name)
	if state != mvnOn {
		return mvnConfigFlagsFile
	}
	// on is each collector's state once the file's words and then the
	// command line's are read: a later word of a name stands over an
	// earlier one, as in the JVM (X51; standing rule 2).
	on := map[string]bool{}
	selects := false
	for _, w := range mvnFlagsWords(text) {
		if len(w) < 2 || (w[0] != '+' && w[0] != '-') || !mvnFlagsFileFlags[w[1:]] {
			return mvnConfigFlagsFile
		}
		if mvnGCSelectors[w[1:]] {
			selects = true
			on[w[1:]] = w[0] == '+'
		}
	}
	if !selects {
		return mvnConfigRead
	}
	for _, w := range gc {
		on[w[1:]] = w[0] == '+'
	}
	chosen := 0
	for _, isOn := range on {
		if isOn {
			chosen++
		}
	}
	if chosen != 1 {
		return mvnConfigFlagsFile
	}
	return mvnConfigRead
}

// mvnVMOptionsWords splits an options file into its options as the JVM
// does (probes of the JDK the harness runs, java -XX:VMOptionsFile): white
// space separates them; a single or a double quote takes everything up to
// the next quote of its kind into the option, white space and the other
// quote included, and is itself dropped; a backslash and a # are
// characters. ok is false for an unmatched quote, which the JVM refuses.
func mvnVMOptionsWords(text string) (words []string, ok bool) {
	var w strings.Builder
	in, quote := false, rune(0)
	for _, r := range text {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote != 0:
			w.WriteRune(r)
		case r == '\'' || r == '"':
			quote, in = r, true
		case r == ' ' || r == '\t' || r == '\n' || r == '\r' || r == '\v' || r == '\f':
			if in {
				words = append(words, w.String())
				w.Reset()
				in = false
			}
		default:
			w.WriteRune(r)
			in = true
		}
	}
	if quote != 0 {
		return nil, false
	}
	if in {
		words = append(words, w.String())
	}
	return words, true
}

// mvnDefaultSettingsMovers are the properties that move where Maven looks for its
// settings files (SettingsXmlConfigurationProcessor's default paths, read
// from System.getProperty after maven.config's -D are set): a -D of one in
// maven.config names settings files as -s does (review 42, F2).
var mvnDefaultSettingsMovers = map[string]int{"user.home": mvnConfigMovesUserHome, "maven.conf": mvnConfigMovesMavenConf}

// mvnJVMPropertyVerdict is the verdict on a jvm.config that sets the JVM
// property name to value (as the file writes it), and whether it ends the
// reading: a settings mover names itself, the other properties not modelled
// refuse the file; a property whose effect depends on the JDK
// (mvnJVMPropertyDependsOnTheJDK) is mvnConfigJDKDependent and does not end
// it, so that a refusal that holds on every machine, later in the file, is
// still found.
func mvnJVMPropertyVerdict(name, value string) (int, bool) {
	if verdict, moves := mvnDefaultSettingsMovers[name]; moves {
		return verdict, true
	}
	if mvnJVMPropertyDependsOnTheJDK(name, value) {
		return mvnConfigJDKDependent, false
	}
	return mvnConfigRefused, mvnJVMPropertiesNotModelled[name]
}

// mvnJVMPropertiesNotModelled are the JVM properties a jvm.config can set
// that change where Maven builds or how it starts, and that the mvn script
// does not set again after it (probes L2 of batch 16: -Duser.dir names
// another working directory, and Maven finds no pom there, case v19 of
// review 16; -Dmaven.conf another configuration; -Duser.home another
// ~/.m2, whose settings.xml Maven then reads: review 42, F2), and those with
// which the JVM or Maven does not start, whatever their value, empty
// included (whole-chunk review 5, R5-M3: -Djava.home and
// -Djava.system.class.loader, cases R01v, R31, B4, B6, B12, B14;
// -Djava.nio.file.spi.DefaultFileSystemProvider, R36, B13; -Djdk.module.main,
// R37, B11; Maven 3.10.0 on JDK 27 does not start with any of them).
// The script's own -D options come after the file's, and stand
// (mvnSetAfterJVMConfig).
var mvnJVMPropertiesNotModelled = map[string]bool{"user.dir": true, "maven.conf": true, "user.home": true,
	"java.home": true, "java.system.class.loader": true, "java.nio.file.spi.DefaultFileSystemProvider": true, "jdk.module.main": true}

// mvnJVMPropertyDependsOnTheJDK reports a -D of jvm.config with which
// whether the JVM starts depends on the JDK the build runs on, which is the
// building machine's (whole-chunk review 5, R5-M3). Maven 3.10.0's classes
// are Java 8's (class file version 52), so it runs on JDK 8 and later:
//   - java.security.manager, with any value or none: JDK 8 and 11 install
//     the default security manager for "" and "default" and load any other
//     value as a class ("allow" and "disallow" among them), JDK 12 to 23
//     also take "allow" and "disallow", JDK 24 and later refuse every value
//     but "disallow" (cases R30, B1, B2, B8, B20, B22 refused on JDK 27; R35
//     and B9, whose last -D is disallow, built there);
//   - java.ext.dirs and java.endorsed.dirs with a value that is not empty:
//     JDK 8 takes them, JDK 9 and later refuse them wherever they stand,
//     even when a later -D of the name is empty (R32, R33, B3, B16, B17);
//     one written empty, or with no value, is taken (B10, B15, B21), and so
//     is one of two double quotes, which the JVM takes for empty (whole-chunk
//     review 6, RV6-L1: Q1, E01, E07, E14, E15; two single quotes, and
//     every other value, are refused, E02 to E13: mvnJVMQuotedEmptyDirs).
func mvnJVMPropertyDependsOnTheJDK(name, value string) bool {
	switch name {
	case "java.security.manager":
		return true
	case "java.ext.dirs", "java.endorsed.dirs":
		return value != "" && value != mvnJVMEmptyQuoted
	}
	return false
}

// mvnJVMEmptyQuoted is the value of java.ext.dirs and java.endorsed.dirs
// that HotSpot takes for an empty one: two double quotes, as the JVM is
// given them (jvm.config's words keep their quotes; an options file's
// '""').
const mvnJVMEmptyQuoted = `""`

// mvnJVMQuotedEmptyDirs reports a -D of java.ext.dirs or java.endorsed.dirs
// whose value is two double quotes: the JVM starts, and the property is set
// to the two quotes (E19, E21), which Maven refuses in a version (E17, E18,
// E21). The reader does not check a version's characters, so the name is
// set and its value withheld, never written into a version.
func mvnJVMQuotedEmptyDirs(name, value string) bool {
	return (name == "java.ext.dirs" || name == "java.endorsed.dirs") && value == mvnJVMEmptyQuoted
}

// mvnSetAfterJVMConfig are the JVM properties that are set after
// jvm.config's options on every machine that starts Maven 3.10.0 by its mvn
// script, so that what the file writes for one of them never reaches
// Maven: a -D of one in jvm.config, or in an options file it names, sets
// nothing, is no step of a cycle (resolveUserValues), and its value is the
// building machine's (whole-chunk review 4, M4-2 and M4-3: Maven 3.10.0
// builds K30k, K30p, K31p, K32p, K35p, P01k, P01p, P06k, P06p, P07k and
// P07p, where the reader refused a cycle through one; it gives 27.0.1.0.3
// for Q1's -Djava.version=1.0, and native,reflection for K34k's
// redirectPipeCreationMode=1.0, where the reader stored 1.0). The mvn
// script (libexec/bin/mvn) execs the JVM with $MAVEN_OPTS, which begins
// with jvm.config's text, and then its own -Dclassworlds.conf,
// -Dmaven.home, -Dlibrary.jline.path,
// -Dorg.jline.terminal.exec.redirectPipeCreationMode and
// -Dmaven.multiModuleProjectDirectory, and the JVM takes the last -D of a
// name; the java launcher sets java.class.path from the script's -classpath
// and sun.java.command from the class it runs, both after the options it
// is given; and the class library sets java.version (VersionProps since
// Java 9, sun.misc.Version before) after the command line's properties.
// Each is shown by fixM4's harness on the JDK it runs (a -D of the name
// before -classpath, read back from System.getProperties).
var mvnSetAfterJVMConfig = map[string]bool{
	"classworlds.conf": true, "maven.home": true, "library.jline.path": true,
	"org.jline.terminal.exec.redirectPipeCreationMode": true, "maven.multiModuleProjectDirectory": true,
	"java.class.path": true, "sun.java.command": true, "java.version": true,
}

// mvnJDKMaySetAgain are the JVM properties the JDK the harness runs
// (HotSpot, 27) also sets after the command line's (the same harness as
// mvnSetAfterJVMConfig's), but that no source shows set again on EVERY
// virtual machine Maven runs on: the virtual machine's own (java.vm.*,
// java.vm.specification.*, jdk.debug), what the class library fills from
// the build of the JDK (java.runtime.*, java.specification.*, java.vendor*,
// java.version.date, java.class.version, native.encoding, sun.jnu.encoding,
// sun.management.compiler), the launcher's sun.java.launcher, and
// sun.boot.library.path, which it keeps behind the JDK's own directory. A
// -D of one in jvm.config sets it to a value that is not known (the file's
// or the machine's): never the value, and still a step of a cycle, as
// written. What rests on it is withheld, where Maven on that JDK gives a
// value (P08k, P08p, T01k, T02k): honest, never jvm.config's value (Q2,
// T01v, T02v).
var mvnJDKMaySetAgain = map[string]bool{
	"java.vm.version": true, "java.vm.name": true, "java.vm.vendor": true, "java.vm.info": true,
	"java.vm.compressedOopsMode": true, "java.vm.specification.version": true, "java.vm.specification.vendor": true,
	"java.vm.specification.name": true, "jdk.debug": true,
	"java.runtime.version": true, "java.runtime.name": true, "java.version.date": true, "java.class.version": true,
	"java.specification.version": true, "java.specification.vendor": true, "java.specification.name": true,
	"java.vendor": true, "java.vendor.version": true, "java.vendor.url": true, "java.vendor.url.bug": true,
	"native.encoding": true, "sun.jnu.encoding": true, "sun.management.compiler": true,
	"sun.java.launcher": true, "sun.boot.library.path": true,
}

// mvnCLISetsAgain are the JVM properties MavenCli sets to the running
// Maven's own after it has resolved maven.config's -D options and before it
// builds a model (whole-chunk review 5, R5-M1): a -D of one in jvm.config is
// read as one of mvnJDKMaySetAgain is, set to a value that is not known and
// still a step of a cycle as written, and set whether or not it is written
// empty (MavenCli sets it on every machine). Maven 3.10.0 gives its own for
// R60, R61, A5, A8 and decides R63, R69 by it; it activates by A1 and A2,
// not by A9; it refuses the cycles A3, A4, A10 and A11. R64, a maven.config
// -D that refers to it, takes jvm.config's value in Maven (1.0), which the
// reader withholds (decided: the brief's R5-M1).
var mvnCLISetsAgain = map[string]bool{"maven.version": true, "maven.build.version": true}

// mvnMaySetAgain reports a name whose jvm.config value may be replaced
// before the model is built: by the JDK (mvnJDKMaySetAgain) or by MavenCli
// (mvnCLISetsAgain).
func mvnMaySetAgain(name string) bool {
	return mvnJDKMaySetAgain[name] || mvnCLISetsAgain[name]
}

// mvnBaseDirMark stands, in the name of an options file a jvm.config
// names, for the directory of the build (MAVEN_PROJECTBASEDIR).
const mvnBaseDirMark = "\x00basedir"

// mvnGlobLiteral is the part of a word before its first pattern character;
// what pathname expansion makes of the word begins with it.
func mvnGlobLiteral(w string) (string, bool) {
	if i := strings.IndexAny(w, "*?["); i >= 0 {
		return w[:i], true
	}
	return w, false
}

// mvnJVMConfig reads the -D options of a jvm.config as the mvn script of
// Maven 3.10.0 hands them to the JVM (libexec/bin/mvn, concat_lines and the
// exec after it): the file's line ends become spaces, the text is written
// with the shell's echo, ${MAVEN_PROJECTBASEDIR} and $MAVEN_PROJECTBASEDIR
// become the directory of the build ON THE BUILDING MACHINE, and the text
// is split into words at white space with no quote processing (a quote is
// a character of its word: probes F3 of batch 13, b03, c30), each word a
// pattern the shell expands against the files of the working directory.
//
// verdict is mvnConfigNotModelled when the JVM's properties are not known
// and nothing else is changed: an option that reads more options from a
// file this reader does not read (mvnJVMOptionFiles), and a pattern in a -D
// name (it expands to -D options only: case g02 of review 19). The words
// after such a word are still read, for a refusal that holds on every
// machine (review 20, M-B: -D* -version). It is mvnConfigShell from the
// first word that holds a backslash on: the mvn script writes the file with
// the shell's echo, which reads a backslash as an escape on some machines
// and not on others, each its own way, so what reaches the JVM from that
// word on is the machine's (review 23, H1; the words before it are read).
//
// It is mvnConfigRefused for a text the JVM does not start with or that
// this reader does not model: a word that is no option (a comment, the half
// of a quoted value: probes M5b, V5, F3); an option after which Maven does
// not run; a property that changes where Maven builds
// (mvnJVMPropertiesNotModelled); a pattern whose literal start could make
// any option (it is "-" or "--"); a value option whose value starts with a
// dash (the JVM refuses -cp -version: review 23, M2); and a pattern in an
// option whose value the JVM refuses as written (mvnJVMPatternOptions; case g06 of review 19:
// --add-opens=*). A pattern in the value of a -D leaves the name set to a
// value that is the machine's. It is mvnConfigJDKDependent when a -D, in any
// of those forms, is one with which whether the JVM starts depends on the
// JDK (mvnJVMPropertyDependsOnTheJDK) and no word refuses the file.
//
// unsure are the -D names that may or may not be set; setUnknown are those
// set on every machine to a value of the machine that is never empty
// (MAVEN_PROJECTBASEDIR, a directory; a pattern after a value's first
// character), which a <property> activator without a value finds set
// (case v13 of review 16). written is the value of each of those two as the
// file writes it (the build's directory as mvnBaseDirMark): what the mvn
// script hands the JVM when no file matches the pattern, whose references
// Maven resolves (mvnUserCycle; whole-chunk review 3, M3-2).
func mvnJVMConfig(content string, optionsFile func(name string) (string, mvnTri)) (system map[string]string, unsure map[string]bool, setUnknown map[string]bool, written map[string]string, opaqueAt *mvnJVMOpaque, verdict int) {
	system = map[string]string{}
	if strings.ContainsRune(content, 0) || !utf8.ValidString(content) {
		return nil, nil, nil, nil, nil, mvnConfigRefused
	}
	const machine = mvnBaseDirMark
	content = strings.NewReplacer("${MAVEN_PROJECTBASEDIR}", machine, "$MAVEN_PROJECTBASEDIR", machine).Replace(content)
	words := strings.FieldsFunc(content, func(r rune) bool { return r == ' ' || r == '\t' || r == '\n' || r == '\r' })
	// opaque: the JVM's properties are not known (mvnConfigNotModelled),
	// and the words are still read, for a refusal that holds whatever the
	// shell made of the word before (review 20, M-B).
	opaque := false
	readFile := false
	// at is the place of the option being read, in the order the JVM takes
	// them (an options file's options at its word's place: O1, O1c); last
	// is the place of the last -D of each name, which the JVM takes
	// (overwritten on purpose: a later -D of a name stands over an earlier
	// one, standing rule 2), and sources the places whose properties the
	// reader does not read (mvnJVMOpaque).
	at := 0
	last := map[string]int{}
	var sources []mvnOpaqueSource
	// flags is the flags file the last -XX:Flags names, as written (the JVM
	// reads that one alone: X09, X10; overwritten on purpose), named whether
	// one is, and flagsPattern whether its word holds a pattern the shell may
	// expand; gc the collector flags of the command line, in order
	// (mvnFlagsFileVerdict).
	flags, flagsNamed, flagsPattern := "", false, false
	var gc []string
	// asWritten is the value of the last -D of each name, as the file writes
	// it; written keeps those of the names left unsure or setUnknown.
	asWritten := map[string]string{}
	mark := func(m *map[string]bool, name string) {
		if *m == nil {
			*m = map[string]bool{}
		}
		(*m)[name] = true
	}
	// markMaySetAgain records a -D of a name the JDK or MavenCli may set
	// again (mvnMaySetAgain): set to a value that is not known, kept as
	// written for the cycle; one of the JDK's written empty may be empty or
	// the machine's, so whether it is set at all is not known (MavenCli sets
	// its own on every machine).
	markMaySetAgain := func(name, value string) {
		if value == "" && !mvnCLISetsAgain[name] {
			mark(&unsure, name)
		} else {
			mark(&setUnknown, name)
		}
		asWritten[name] = value
	}
	// jdkDependent: a -D with which whether the JVM starts depends on the
	// JDK (mvnJVMPropertyDependsOnTheJDK); the words after it are still
	// read, for a refusal that holds on every machine.
	jdkDependent := false
	judge := func(name, value string) (int, bool) {
		verdict, ends := mvnJVMPropertyVerdict(name, value)
		if verdict == mvnConfigJDKDependent {
			jdkDependent = true
		}
		return verdict, ends
	}
	for i := 0; i < len(words); i++ {
		w := words[i]
		at++
		if strings.Contains(w, "\\") {
			// The mvn script writes the file with the shell's echo, which
			// reads a backslash as an escape on some machines (dash; macOS's
			// sh, which is bash with xpg_echo) and not on others (bash as sh
			// elsewhere), each its own way: from this word on, what reaches
			// the JVM is the machine's (review 23, H1: four rounds of
			// modelling echo each left a defect). The words before it have
			// been read.
			return nil, nil, nil, nil, nil, mvnConfigShell
		}
		literal, pattern := mvnGlobLiteral(w)
		if pattern {
			name, value, valued := strings.Cut(strings.TrimPrefix(literal, "-D"), "=")
			switch {
			case literal == "-" || literal == "--" || literal == "":
				return nil, nil, nil, nil, nil, mvnConfigRefused // it may expand to any option
			case strings.HasPrefix(literal, "-D") && strings.Contains(name, machine):
				return nil, nil, nil, nil, nil, mvnConfigRefused
			case strings.HasPrefix(literal, "-D") && (!valued || name == ""):
				// It expands to -D options of other names, each one word:
				// what it sets is the JVM's properties only, and none is
				// known (review 19, as L-2); the words after it are read.
				// Every name it makes begins with the literal start of its
				// name ("" for -D*: any name; O2, O3).
				opaque = true
				sources = append(sources, mvnOpaqueSource{prefix: name, at: at})
				continue
			case strings.HasPrefix(literal, "-D"):
				// The name holds no pattern (that case is above): the value
				// as written is the word's after the first "=".
				_, written, _ := strings.Cut(w, "=")
				if verdict, ends := judge(name, written); ends {
					return nil, nil, nil, nil, nil, verdict
				}
				if mvnSetAfterJVMConfig[name] {
					continue // set again after the file (M4-2)
				}
				delete(system, name)
				delete(unsure, name)
				delete(setUnknown, name)
				last[name] = at
				if value == "" && !mvnCLISetsAgain[name] {
					mark(&unsure, name) // a file may make the value empty, or not
				} else {
					mark(&setUnknown, name)
				}
				asWritten[name] = written
				continue
			case mvnJVMTakesAPattern(literal):
				// What it expands to starts as this word does: no -D, and
				// read as the word itself below.
			default:
				// Another option the JVM parses the value of may refuse the
				// pattern left as written (review 19, L-1: case g06,
				// --add-opens=*, "Unable to parse").
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
		}
		if strings.HasPrefix(w, mvnVMOptionsFile) && optionsFile != nil {
			// The JVM reads one, and refuses a second.
			if readFile {
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
			readFile = true
			if _, pattern := mvnGlobLiteral(w); pattern {
				opaque = true // the shell may name another file
				sources = append(sources, mvnOpaqueSource{at: at})
				continue
			}
			text, state := optionsFile(w[len(mvnVMOptionsFile):])
			switch state {
			case mvnOff:
				return nil, nil, nil, nil, nil, mvnConfigRefused // the JVM does not start
			case mvnUnknown:
				opaque = true
				sources = append(sources, mvnOpaqueSource{at: at})
				continue
			}
			options, ok := mvnVMOptionsWords(text)
			if !ok {
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
			for _, o := range options {
				at++
				if c, ok := mvnGCWord(o); ok {
					gc = append(gc, c)
				}
				switch {
				case !strings.HasPrefix(o, "-"), strings.HasPrefix(o, mvnVMOptionsFile),
					strings.HasPrefix(o, "-javaagent") || strings.HasPrefix(o, "-agentlib") || strings.HasPrefix(o, "-agentpath"):
					return nil, nil, nil, nil, nil, mvnConfigRefused
				case strings.HasPrefix(o, mvnFlagsFile):
					// Named as written: the JVM replaces nothing in an
					// options file (X16).
					flags, flagsNamed, flagsPattern = o[len(mvnFlagsFile):], true, false
				case strings.HasPrefix(o, "-D") && o != "-D":
					name, value, _ := strings.Cut(o[2:], "=")
					if verdict, ends := judge(name, value); ends {
						return nil, nil, nil, nil, nil, verdict
					}
					if mvnSetAfterJVMConfig[name] {
						continue // set again after the file (M4-2)
					}
					delete(system, name)
					delete(unsure, name)
					delete(setUnknown, name)
					last[name] = at
					if mvnMaySetAgain(name) {
						markMaySetAgain(name, value)
						continue
					}
					if mvnJVMQuotedEmptyDirs(name, value) {
						mark(&setUnknown, name)
						asWritten[name] = value
						continue
					}
					system[name] = value
				}
			}
			continue
		}
		if strings.HasPrefix(w, mvnFlagsFile) {
			// The JVM reads the flags file it names before it starts; a
			// pattern may name another file (or none: X42).
			flags, flagsNamed, flagsPattern = w[len(mvnFlagsFile):], true, pattern
			continue
		}
		if c, ok := mvnGCWord(w); ok {
			gc = append(gc, c)
		}
		notModelled := false
		for _, f := range mvnJVMOptionFiles {
			notModelled = notModelled || strings.HasPrefix(w, f)
		}
		if notModelled {
			// The JVM's properties are not known; the build's own are.
			opaque = true
			sources = append(sources, mvnOpaqueSource{at: at})
			continue
		}
		switch {
		case !strings.HasPrefix(w, "-"), mvnJVMOptionsNotModelled[w]:
			return nil, nil, nil, nil, nil, mvnConfigRefused
		case strings.HasPrefix(w, "-javaagent") || strings.HasPrefix(w, "-agentlib") || strings.HasPrefix(w, "-agentpath"):
			return nil, nil, nil, nil, nil, mvnConfigRefused
		case w == "--source" || strings.HasPrefix(w, "--source="):
			// The JVM then runs the class Maven names as a source file,
			// which it is not: Maven does not start (review 24, F7).
			return nil, nil, nil, nil, nil, mvnConfigRefused
		case strings.Contains(w, "=") && mvnJVMOptionsWithAValue[w[:strings.Index(w, "=")]]:
			// The option with its value after an equals sign (java
			// OPTION=-x -version by exit status; review 24, F7): -cp, -p
			// and -classpath have no such form; a module or package list
			// that starts with a dash is refused; a path is a path.
			head, value, _ := strings.Cut(w, "=")
			switch {
			case !strings.HasPrefix(head, "--"):
				return nil, nil, nil, nil, nil, mvnConfigRefused
			case mvnJVMModuleLists[head] && strings.HasPrefix(value, "-"):
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
		case mvnJVMOptionsWithAValue[w]:
			if i+1 >= len(words) {
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
			if next := words[i+1]; strings.Contains(next, "\\") {
				return nil, nil, nil, nil, nil, mvnConfigShell // its value is the echo's
			} else if strings.HasPrefix(next, "-") {
				// The JVM takes no value that starts with a dash for any of
				// these: -cp -version is refused (review 23, M2).
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
			if _, pattern := mvnGlobLiteral(words[i+1]); pattern {
				// More than one file would make the words after the first
				// no option: the JVM takes one for the class to run.
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
			i++
		case strings.HasPrefix(w, "-D") && w != "-D":
			name, value, _ := strings.Cut(w[2:], "=")
			if strings.Contains(name, machine) {
				return nil, nil, nil, nil, nil, mvnConfigRefused
			}
			if verdict, ends := judge(name, value); ends {
				return nil, nil, nil, nil, nil, verdict
			}
			if mvnSetAfterJVMConfig[name] {
				continue // set again after the file (M4-2)
			}
			delete(system, name)
			delete(unsure, name)
			delete(setUnknown, name)
			last[name] = at
			if mvnMaySetAgain(name) {
				markMaySetAgain(name, value)
				continue
			}
			if strings.Contains(value, machine) || mvnJVMQuotedEmptyDirs(name, value) {
				mark(&setUnknown, name)
				asWritten[name] = value
				continue
			}
			system[name] = value
		}
	}
	if flagsNamed {
		if verdict := mvnFlagsFileVerdict(flags, flagsPattern, gc, optionsFile); verdict != mvnConfigRead {
			return nil, nil, nil, nil, nil, verdict
		}
	}
	if jdkDependent {
		return nil, nil, nil, nil, nil, mvnConfigJDKDependent
	}
	if opaque {
		// What the reader knows of the JVM's properties all the same: each
		// name's last -D, as written, and where it stands among the sources
		// it does not read (mvnOpaqueStep).
		return nil, nil, nil, nil, &mvnJVMOpaque{system: system, asWritten: asWritten, last: last, sources: sources}, mvnConfigNotModelled
	}
	for _, names := range []map[string]bool{unsure, setUnknown} {
		for name := range names {
			if written == nil {
				written = map[string]string{}
			}
			written[name] = asWritten[name]
		}
	}
	return system, unsure, setUnknown, written, nil, mvnConfigRead
}

// mvnJVMPatternOptions are the starts of the options whose value the JVM
// takes as written when it holds a pattern the shell left as written (java
// OPTION -version of the JDK the harness runs, by exit status; review 20,
// L-A): -ea:*, -da:org.x...*, -verbose:gc*, -verbose*,
// --enable-native-access=ALL-* (a warning), --illegal-access=* (ignored),
// -XX:ErrorFile=*, -Xloggc:*, -splash:*. Refused: -ea*, -esa*,
// --add-modules=ALL-*, --add-opens=*, --add-exports=*, --add-reads=*,
// --limit-modules=*, -agentlib:*. The -X family keeps the rule of review
// 16 (-Xlog:gc*:file=gc.log is taken; -Xss2m* and -XX:+UseG1GC* are not,
// which is the operator's Q3 class: review 20, I-1).
var mvnJVMPatternOptions = []string{"-X", "-ea:", "-da:", "-enableassertions:", "-disableassertions:", "-verbose",
	"--enable-native-access=", "--illegal-access=", "-splash:"}

// mvnJVMTakesAPattern reports a word, up to its first pattern character,
// that starts one of mvnJVMPatternOptions.
func mvnJVMTakesAPattern(literal string) bool {
	for _, start := range mvnJVMPatternOptions {
		if strings.HasPrefix(literal, start) {
			return true
		}
	}
	return false
}

// mvnStartsWithAMark reports a file that starts with a UTF-8 byte-order
// mark, as written.
func mvnStartsWithAMark(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	head := make([]byte, 3)
	n, _ := io.ReadFull(f, head)
	return n == 3 && head[0] == 0xef && head[1] == 0xbb && head[2] == 0xbf
}

// cloneEntry is what is at path inside the clone, looked at a step at a
// time from the clone's root with Lstat, so that no link is ever followed:
// mvnOn with what is there; mvnOff when a step is not there (and no link
// stood before it); mvnUnknown when path is not inside the clone as written
// (cleaned), when a step is a link, or when a step cannot be looked at. A
// place outside the clone is never looked at.
func cloneEntry(root, path string) (os.FileInfo, mvnTri) {
	root, path = filepath.Clean(root), filepath.Clean(path)
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, mvnUnknown
	}
	at := root
	info, err := os.Lstat(at)
	if err != nil {
		return nil, mvnUnknown
	}
	if rel == "." {
		return info, mvnOn
	}
	parts := strings.Split(rel, string(filepath.Separator))
	for i, part := range parts {
		at = filepath.Join(at, part)
		info, err = os.Lstat(at)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return nil, mvnOff
		case err != nil:
			return nil, mvnUnknown
		case info.Mode()&os.ModeSymlink != 0:
			return nil, mvnUnknown
		case i < len(parts)-1 && !info.IsDir():
			return nil, mvnOff // a file has nothing below it
		}
	}
	return info, mvnOn
}

// mvnExtensionCoordinates lists the extensions an extensions.xml names, as
// "group:artifact:version", the first mvnExtensionsListed of them, and
// refuses what Maven 3.10.0's reader refuses (probes L2 of batch 16): a
// document with no root, or another root than extensions; an element
// other than extension in it, or than mvnExtensionFields in one; a field
// written twice, or with an element in it; text other than white space
// between elements (a no-break space is not white space); an extension
// without a groupId, an artifactId or a version.
func mvnExtensionCoordinates(content string) ([]string, error) {
	dec := xml.NewDecoder(strings.NewReader(pomXML10(content)))
	dec.CharsetReader = pomCharsetReader
	dec.Entity = mavenXMLEntities
	var (
		out    []string
		stack  []string
		fields map[string]string
		field  strings.Builder
		rooted bool
	)
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			name := t.Name.Local
			switch len(stack) {
			case 0:
				if rooted || name != "extensions" {
					return nil, fmt.Errorf("root element %q", name)
				}
				rooted = true
			case 1:
				if name != "extension" {
					return nil, fmt.Errorf("element %q in extensions", name)
				}
				fields = map[string]string{}
			case 2:
				if _, seen := fields[name]; seen || !mvnExtensionFields[name] {
					return nil, fmt.Errorf("element %q in an extension", name)
				}
				field.Reset()
			default:
				return nil, fmt.Errorf("element %q in a field", name)
			}
			stack = append(stack, name)
		case xml.EndElement:
			switch len(stack) {
			case 3:
				fields[stack[2]] = mvnTrim(field.String())
			case 2:
				for _, f := range []string{"groupId", "artifactId", "version"} {
					if fields[f] == "" {
						return nil, fmt.Errorf("an extension without a %s", f)
					}
				}
				if len(out) < mvnExtensionsListed {
					out = append(out, fields["groupId"]+":"+fields["artifactId"]+":"+fields["version"])
				}
			}
			stack = stack[:len(stack)-1]
		case xml.CharData:
			if len(stack) == 3 {
				field.Write(t)
			} else if strings.Trim(string(t), " \t\r\n") != "" {
				return nil, fmt.Errorf("text between elements")
			}
		}
	}
	if !rooted {
		return nil, fmt.Errorf("no root element")
	}
	return out, nil
}

// mvnExtensionFields are the elements of an extension in Maven 3.10.0's
// model of extensions.xml (core-extensions 1.1.0).
var mvnExtensionFields = map[string]bool{"groupId": true, "artifactId": true, "version": true, "classLoadingStrategy": true}
