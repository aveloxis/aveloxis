// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/xml"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// A profile's activation as a pom writes it (pomActivation), which the
// stages decide with the build's context (mvn_stages.go: profileStates), and
// the reading of a pom that is NOT a pom Maven can read (parsers.go:
// parsePomVersions).
//
// A file named pom.xml that is not well-formed XML has no model: Maven
// refuses to build it, and the stages have nothing to run over. Its
// declarations are still inventoried, read by their text as every pom was
// before the stages, with the rules of that reader (0.29.277): no command
// line is read, a profile is on when its activators hold in a build that is
// given no property, a <jdk> or <os> activator and a property of the machine
// leave it neither on nor off (pomProfileUnsure), and what such a profile
// sets is withheld (model.VersionReasonProfileNotDetermined). The states,
// the truths and the marker below (pomProfileStates, pomTruth,
// pomUnsureValue) are that reader's alone: the stages carry what is not
// known as a value (mvnTri, mvnValue) and put no marker into a string.

// pomProfileState is whether one profile is part of the default build.
type pomProfileState byte

// The states a profile can be in.
const (
	// pomProfileOff: the profile is not part of the default build.
	pomProfileOff pomProfileState = iota
	// pomProfileOn: it is.
	pomProfileOn
	// pomProfileUnsure: whether it is depends on the machine that builds.
	pomProfileUnsure
)

// pomTruth is what one activator, or all of a profile's, evaluate to.
type pomTruth byte

// What an activator can evaluate to.
const (
	// pomFalse: the activator does not hold.
	pomFalse pomTruth = iota
	// pomTrue: it holds.
	pomTrue
	// pomUnknown: whether it holds is the building machine's.
	pomUnknown
)

// pomUnsureValue stands for the value of a property that a profile whose
// state is pomProfileUnsure sets (or that the pom sets and such a profile
// would set otherwise). No coordinate or version has a NUL in it: a version
// made with it is withheld (model.VersionReasonProfileNotDetermined), a
// coordinate made with it names nothing, and one is never asked of a
// repository (pomTree.remotePom).
const pomUnsureValue = "\x00profile-not-determined"

// pomUnsure reports a string made with the value of a property that is not
// determined.
func pomUnsure(s string) bool { return strings.Contains(s, pomUnsureValue) }

// xmlPomActivation is a profile's <activation>, as written. A pointer is nil
// when the element is absent: Maven asks an activator only when its element
// is there.
type xmlPomActivation struct {
	ActiveByDefault string  `xml:"activeByDefault"`
	JDK             *string `xml:"jdk"`
	OS              *struct {
		Name    *string `xml:"name"`
		Family  *string `xml:"family"`
		Arch    *string `xml:"arch"`
		Version *string `xml:"version"`
	} `xml:"os"`
	Property *struct {
		Name  string `xml:"name"`
		Value string `xml:"value"`
	} `xml:"property"`
	File *struct {
		Exists  string `xml:"exists"`
		Missing string `xml:"missing"`
	} `xml:"file"`
	// Other are the elements this reader does not know (Maven 4's
	// <packaging> and <condition>): an activator whose truth is not read.
	Other []struct {
		XMLName xml.Name
	} `xml:",any"`
}

// pomActivation is one profile's activation, as this reader takes it.
type pomActivation struct {
	// byDefault: <activeByDefault>true</activeByDefault>.
	byDefault bool
	// machine: it names an activator whose truth is the building machine's
	// or is not read (<jdk>, <os>, an element this reader does not know).
	machine bool
	// property is the <property> activator; hasProperty that there is one.
	hasProperty         bool
	propName, propValue string
	// file is the <file> activator; hasFile that there is one.
	hasFile              bool
	fileExists, fileMiss string
	// The machine's activators as written, for the stages, which decide
	// some of them (machineTruth): jdk the <jdk> text (hasJDK that there is
	// one), osFamily the <os><family> text, osOther that <os> names a name,
	// an arch or a version, other that an element this reader does not know
	// is there.
	hasJDK, osOther, other bool
	jdk, osFamily          string
}

// activation is the activation x describes; nil describes none.
func (x *xmlPomActivation) activation() pomActivation {
	if x == nil {
		return pomActivation{}
	}
	a := pomActivation{byDefault: pomActiveByDefault(x.ActiveByDefault), machine: x.JDK != nil || x.OS != nil || len(x.Other) > 0,
		other: len(x.Other) > 0}
	if x.JDK != nil {
		a.hasJDK, a.jdk = true, mvnTrim(*x.JDK)
	}
	if os := x.OS; os != nil {
		if os.Family != nil {
			a.osFamily = mvnTrim(*os.Family)
		}
		a.osOther = os.Name != nil || os.Arch != nil || os.Version != nil || a.osFamily == ""
	}
	if x.Property != nil {
		a.hasProperty, a.propName, a.propValue = true, mvnTrim(x.Property.Name), mvnTrim(x.Property.Value)
	}
	if x.File != nil {
		a.hasFile, a.fileExists, a.fileMiss = true, mvnTrim(x.File.Exists), mvnTrim(x.File.Missing)
	}
	return a
}

// pomActivationOf reads the text of one <activation> element (its opening
// tag to just before its closing one) for the file's own reader, which
// finds elements by their text. A text that is not well-formed is read for
// its activeByDefault alone, as it was before 0.29.277.
func pomActivationOf(element string) pomActivation {
	var x xmlPomActivation
	dec := xml.NewDecoder(strings.NewReader(element + "</activation>"))
	dec.CharsetReader = pomCharsetReader
	if err := dec.Decode(&x); err != nil {
		return pomActivation{byDefault: pomActiveByDefault(extractXMLValue(element+"</activation>", "activeByDefault"))}
	}
	return x.activation()
}

// pomMachinePropertyPrefixes begin the names of the properties a build has
// without anyone giving them: the Java system properties of the JVM that
// runs Maven, Maven's own, and the environment (env.NAME). Whether one is
// set, and to what, is the building machine's (whole-chunk review 5, R5-M4:
// stdin.encoding, which JDK 25 and later set, R21a and R21x).
var pomMachinePropertyPrefixes = []string{
	"env.", "java.", "os.", "user.", "sun.", "jdk.", "maven.", "file.", "path.", "line.", "awt.", "apple.",
	"http.", "https.", "ftp.", "socks", "native.", "stdin.", "stdout.", "stderr.", "classworlds.", "library.", "gopher",
}

// pomMachineProperty reports a property name that the building machine may
// set (pomMachinePropertyPrefixes), and "packaging", which Maven 3.9 and
// later answer from the project being built in a way this reader does not
// model.
func pomMachineProperty(name string) bool {
	if name == "packaging" {
		return true
	}
	for _, prefix := range pomMachinePropertyPrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// property is the truth of the <property> activator in a build that is
// given no property (Maven's PropertyProfileActivator, the property unset):
// with a <value>, the activator holds exactly when the value is written
// "!something" (the unset property is not that something), whatever the
// name's own "!"; with none, exactly when the name is written "!name". A
// property the pom itself sets does not count: Maven asks the properties of
// the command line and of the system only.
func (a pomActivation) property() pomTruth {
	name := strings.TrimPrefix(a.propName, "!")
	switch {
	case name == "":
		return pomFalse // Maven reports the profile as malformed and leaves it off
	case pomMachineProperty(name):
		return pomUnknown
	case a.propValue != "":
		return pomTruthOf(strings.HasPrefix(a.propValue, "!"))
	}
	return pomTruthOf(name != a.propName)
}

// pomTruthOf is a truth that is known.
func pomTruthOf(b bool) pomTruth {
	if b {
		return pomTrue
	}
	return pomFalse
}

// pomProfileEnv is where a pom's <file> activations are decided: the clone,
// and the directory of the pom being built. The zero value is a pom read
// with no clone (ParsePomXMLVersions): no file can be looked for, and a
// <file> activation is not known.
type pomProfileEnv struct {
	root, dir string
	// rootDir is ${project.rootDirectory} for the pom being built
	// (mvnRootDirectory), when rootDirKnown; with it not known, a path that
	// starts with that reference is not known either.
	rootDir      string
	rootDirKnown bool
}

// pomBasedirReferences are the ways a <file> path names the directory of
// the pom being built. (Maven 3.10.0 does not read ${pom.basedir} so: the
// harness saw it left as written.)
var pomBasedirReferences = []string{"${basedir}", "${project.basedir}"}

// file is the truth of the <file> activator. <exists> is asked when it is
// written, and <missing> only when it is not (Maven's FileProfileActivator).
// A path is the building machine's, and not known, when it is not inside
// the clone once ${basedir} is the pom's directory, when it holds any other
// reference, or when a symbolic link stands in its way. Nothing outside the
// clone is looked at, and no link is followed.
func (a pomActivation) file(env pomProfileEnv) pomTruth {
	written, missing := a.fileExists, false
	if written == "" {
		written, missing = a.fileMiss, true
	}
	if written == "" {
		return pomFalse
	}
	exists, known := env.exists(written)
	if !known {
		return pomUnknown
	}
	return pomTruthOf(exists != missing)
}

// exists reports whether the path a <file> activation writes names a file
// or a directory of the clone. known is false when that cannot be decided
// from the clone (file).
func (env pomProfileEnv) exists(written string) (exists, known bool) {
	return env.existsAt(written, false)
}

// existsAt is exists; with literal, a reference still in the path is part of
// the name looked for, as Maven leaves a reference nothing sets (probe A7g).
func (env pomProfileEnv) existsAt(written string, literal bool) (exists, known bool) {
	if env.root == "" || env.dir == "" {
		return false, false
	}
	// Maven reads either separator as the platform's.
	p := strings.ReplaceAll(written, `\`, "/")
	// The reference is replaced by the directory as text, so what follows
	// it is joined to the directory's name only by a separator of its own
	// ("${basedir}src" is a sibling of the directory, as Maven reads it).
	base, based := filepath.ToSlash(env.dir)+"/", false
	for _, ref := range pomBasedirReferences {
		if strings.HasPrefix(p, ref) {
			base, p, based = filepath.ToSlash(env.dir), p[len(ref):], true
			break
		}
	}
	if rest, ok := strings.CutPrefix(p, "${"+mvnRootDirectoryName+"}"); ok && !based && literal {
		// The root directory of the project being built, as text, the same
		// way (fileState gives it; the file's own reader, literal false,
		// does not, and such a path is not known there).
		if !env.rootDirKnown {
			return false, false
		}
		base, p, based = filepath.ToSlash(env.rootDir), rest, true
	}
	if (!literal && strings.Contains(p, "${")) || strings.ContainsRune(p, 0) {
		return false, false
	}
	if !based && (strings.HasPrefix(p, "/") || filepath.IsAbs(filepath.FromSlash(p)) || filepath.VolumeName(filepath.FromSlash(p)) != "") {
		return false, false // a place on the building machine
	}
	root := filepath.Clean(env.root)
	target := filepath.Clean(filepath.FromSlash(base + p))
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false, false // outside the clone: never looked at
	}
	if rel == "." {
		return true, true
	}
	// One step at a time from the clone's root, so that no symbolic link is
	// ever followed: a link may lead out of the clone, and where it leads on
	// the machine that builds is that machine's.
	at := root
	parts := strings.Split(rel, string(filepath.Separator))
	for i, part := range parts {
		at = filepath.Join(at, part)
		info, err := os.Lstat(at)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return false, true
		case err != nil:
			return false, false
		case info.Mode()&os.ModeSymlink != 0:
			return false, false
		case i < len(parts)-1 && !info.IsDir():
			return false, true // a file has nothing below it
		}
	}
	return true, true
}

// explicit is whether the profile names an activator at all, and whether
// all the activators it names hold.
func (a pomActivation) explicit(env pomProfileEnv) (present bool, truth pomTruth) {
	present = a.machine || a.hasProperty || a.hasFile
	if !present {
		return false, pomFalse
	}
	truth = pomTrue
	and := func(t pomTruth) {
		switch {
		case t == pomFalse || truth == pomFalse:
			truth = pomFalse
		case t == pomUnknown:
			truth = pomUnknown
		}
	}
	if a.machine {
		and(pomUnknown)
	}
	if a.hasProperty {
		and(a.property())
	}
	if a.hasFile {
		and(a.file(env))
	}
	return true, truth
}

// pomProfileStates decides the profiles of ONE pom, in the order written
// (see the top of this file for the rules).
func pomProfileStates(acts []pomActivation, env pomProfileEnv) []pomProfileState {
	if len(acts) == 0 {
		return nil
	}
	truths := make([]pomTruth, len(acts))
	held, unknown := 0, 0
	for i, a := range acts {
		if present, truth := a.explicit(env); present {
			truths[i] = truth
		}
		switch truths[i] {
		case pomTrue:
			held++
		case pomUnknown:
			unknown++
		}
	}
	states := make([]pomProfileState, len(acts))
	for i, a := range acts {
		// The other profiles of the pom: how many are active by an
		// activator, and of how many that is not known.
		othersHeld, othersUnknown := held, unknown
		switch truths[i] {
		case pomTrue:
			othersHeld--
		case pomUnknown:
			othersUnknown--
		}
		switch {
		case truths[i] == pomTrue:
			states[i] = pomProfileOn
		case truths[i] == pomUnknown && a.byDefault && othersHeld == 0 && othersUnknown == 0:
			// Active by its activator, or else by default with nothing to
			// switch it off: on either way.
			states[i] = pomProfileOn
		case truths[i] == pomUnknown:
			states[i] = pomProfileUnsure
		case !a.byDefault || othersHeld > 0:
			states[i] = pomProfileOff
		case othersUnknown > 0:
			states[i] = pomProfileUnsure
		default:
			states[i] = pomProfileOn
		}
	}
	return states
}

// pomDepKind is the part of a dependency's management key beside its group
// and artifact: Maven keys dependencyManagement, and the merging of a
// profile's dependencies into the pom's, by group, artifact, type and
// classifier. typ is "" for a jar, the default.
type pomDepKind struct {
	typ, classifier string
}

// pomKindOf is the kind a <type> and a <classifier> as written name.
func pomKindOf(typ, classifier string) pomDepKind {
	typ, classifier = mvnTrim(typ), mvnTrim(classifier)
	if typ == "jar" {
		typ = ""
	}
	return pomDepKind{typ: typ, classifier: classifier}
}

// pomKindSeparator stands between the halves of a management key that is
// not a jar's; no coordinate holds the byte.
const pomKindSeparator = "\x01"

// key is the management key of group:artifact of this kind: the plain
// "group:artifact" for a jar with no classifier.
func (k pomDepKind) key(group, artifact string) string {
	if k == (pomDepKind{}) {
		return group + ":" + artifact
	}
	return group + ":" + artifact + pomKindSeparator + k.typ + pomKindSeparator + k.classifier
}

// pomProfile is one profile of a pom, as written.
type pomProfile struct {
	// id is the profile's <id>.
	id string
	// props are the profile's own properties, in the order written.
	props []pomProperty
	// managed are its dependencyManagement entries.
	managed []pomManaged
	// declared are the management keys of the dependencies it declares
	// WITH a version.
	declared []string
	// modules are its <modules> entries.
	modules []string
	// deps counts the <dependencies> it declares, with a version or not.
	deps int
}

// carries reports a profile that puts something into its pom or declares
// something: a property, a managed entry, a module or a dependency. The
// state of one that carries nothing changes nothing the stages read.
func (p pomProfile) carries() bool {
	return len(p.props)+len(p.managed)+len(p.modules)+p.deps > 0
}

// pomProperty is one property of a pom or of a profile.
type pomProperty struct {
	name, value string
}

// mergeKey is what a managed entry is merged by when a profile is put into
// its pom: an entry of a profile replaces the pom's entry for the same
// group, artifact, type and classifier, whatever the scope of either: a
// profile can make an import an entry of compile scope, and back (probes
// H-C of batch 17; cases i16, i19, i22, i23 of review 20).
func (e pomManaged) mergeKey() string {
	return pomKindOf(e.typ, e.classifier).key(e.group, e.artifact)
}
