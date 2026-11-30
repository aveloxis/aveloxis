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

// Which profiles of a pom are part of the build that is read (0.29.277).
//
// The build that is read is Maven's default one: no -P and no -D on the
// command line. Maven decides a pom's profiles one pom at a time
// (DefaultProfileSelector), and the rules below are the ones Maven 3.10.0
// was seen to follow by the build-tool harness (build_tools_maven_test.go):
//
//   - a profile is ACTIVE when it names at least one activator (<jdk>, <os>,
//     <property>, <file>) and every activator it names holds;
//   - a profile with <activeByDefault>true</activeByDefault> that is not
//     active that way is active too, UNLESS some profile of the SAME pom is
//     active by an activator: then every default profile of that pom is
//     off. A parent's default profile is not switched off by a child's
//     active profile;
//   - a parent's profiles are decided again for each pom that inherits from
//     it, and a <file> path is resolved against the directory of the pom
//     BEING BUILT (the child), not of the pom that holds the profile.
//
// This reader reads a clone on a server. A <file> activation is decided from
// the clone. A <property> activation is decided under the assumption that
// no property is given on the command line. A <jdk> or <os> activation, and
// a property that the machine sets, are the building machine's, which is
// not known here: such a profile is neither on nor off (pomProfileUnsure),
// and whatever it would decide is not determined
// (model.VersionReasonProfileNotDetermined).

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
		Name string `xml:"name"`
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
}

// activation is the activation x describes; nil describes none.
func (x *xmlPomActivation) activation() pomActivation {
	if x == nil {
		return pomActivation{}
	}
	a := pomActivation{byDefault: pomActiveByDefault(x.ActiveByDefault), machine: x.JDK != nil || x.OS != nil || len(x.Other) > 0}
	if x.Property != nil {
		a.hasProperty, a.propName, a.propValue = true, strings.TrimSpace(x.Property.Name), strings.TrimSpace(x.Property.Value)
	}
	if x.File != nil {
		a.hasFile, a.fileExists, a.fileMiss = true, strings.TrimSpace(x.File.Exists), strings.TrimSpace(x.File.Missing)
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
// set, and to what, is the building machine's.
var pomMachinePropertyPrefixes = []string{
	"env.", "java.", "os.", "user.", "sun.", "jdk.", "maven.", "file.", "path.", "line.", "awt.", "apple.",
	"http.", "https.", "ftp.", "socks", "native.", "stdout.", "stderr.", "classworlds.", "library.", "gopher",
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
	if strings.Contains(p, "${") || strings.ContainsRune(p, 0) {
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

// pomLegacyStates are the states of a pom that was FETCHED: a profile is on
// exactly when it is active by default. A fetched pom has no directory to
// look for a file in, and what it contributes is stored as one extract
// (RemotePom) with no way to say "not determined"; it is read as every
// release since 0.29.216 read it.
func pomLegacyStates(acts []pomActivation) []pomProfileState {
	states := make([]pomProfileState, len(acts))
	for i, a := range acts {
		if a.byDefault {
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
	typ, classifier = strings.TrimSpace(typ), strings.TrimSpace(classifier)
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
	// props are the profile's own properties, in the order written.
	props []pomProperty
	// managed are its dependencyManagement entries.
	managed []pomManaged
	// declared are the management keys of the dependencies it declares
	// WITH a version.
	declared []string
	// modules are its <modules> entries.
	modules []string
}

// pomProperty is one property of a pom or of a profile.
type pomProperty struct {
	name, value string
}

// applied is m as the pom being built in dir sees it: with the profiles
// that are on put into it, as Maven injects an active profile into the
// model before anything inherits from it, and with what the profiles that
// are not determined would change marked so (unsure*). A pom with no
// profile is itself.
//
// One model is made for each way a pom's profiles come out and kept on the
// pom (variants): the modules of a reactor whose parent has profiles all
// hold the same one, unless a <file> activation tells them apart.
func (t *pomTree) applied(m *pomModel, dir string) *pomModel {
	if len(m.profiles) == 0 {
		return m
	}
	if m.settled != nil {
		return m.settled
	}
	v := m.variant(pomProfileStates(m.activations, pomProfileEnv{root: t.root, dir: dir}))
	if !m.fileActivated {
		// Nothing about the profiles depends on the directory: decided once.
		m.settled = v
	}
	return v
}

// variant is m with its profiles in the given states.
//
// What no profile changes is shared with m and not copied: the properties
// are copied when a profile that is on sets one, the managed entries when
// one manages, the modules when one adds a module. A pom whose profiles
// only switch each other on and off costs a variant no more than its own
// struct.
func (m *pomModel) variant(states []pomProfileState) *pomModel {
	key := string(pomStateBytes(states))
	if v, ok := m.variants[key]; ok {
		return v
	}
	v := &pomModel{}
	*v = *m
	v.idx, v.variants, v.settled, v.profiles, v.activations = nil, nil, nil, nil, nil
	ownProps, ownManaged, ownModules := false, false, false
	// at is where each managed entry is, by what it manages: a profile's
	// entry for the same thing replaces it in place. Made when the first
	// profile that manages anything is met.
	var at map[string]int
	places := func() map[string]int {
		if at == nil {
			at = make(map[string]int, len(v.managed))
			for i, e := range v.managed {
				if _, earlier := at[e.mergeKey()]; !earlier {
					at[e.mergeKey()] = i
				}
			}
		}
		return at
	}
	for i, p := range m.profiles {
		switch states[i] {
		case pomProfileOn:
			if len(p.props) > 0 && !ownProps {
				v.props, ownProps = make(map[string]string, len(m.props)+len(p.props)), true
				for name, value := range m.props {
					v.props[name] = value
				}
			}
			for _, prop := range p.props {
				v.props[prop.name] = prop.value
				delete(v.unsureProps, prop.name)
			}
			if len(p.managed) > 0 && !ownManaged {
				v.managed, ownManaged = append(make([]pomManaged, 0, len(m.managed)+len(p.managed)), m.managed...), true
			}
			for _, e := range p.managed {
				if place, own := places()[e.mergeKey()]; own {
					v.managed[place] = e
					continue
				}
				at[e.mergeKey()] = len(v.managed)
				v.managed = append(v.managed, e)
			}
			for _, key := range p.declared {
				if v.profileDeclared == nil {
					v.profileDeclared = map[string]bool{}
				}
				v.profileDeclared[key] = true
			}
			if len(p.modules) > 0 && !ownModules {
				v.modules, ownModules = append(make([]string, 0, len(m.modules)+len(p.modules)), m.modules...), true
			}
			v.modules = append(v.modules, p.modules...)
		case pomProfileUnsure:
			for _, prop := range p.props {
				// The same value either way is a value.
				if cur, set := v.props[prop.name]; set && cur == prop.value && !v.unsureProps[prop.name] {
					continue
				}
				if v.unsureProps == nil {
					v.unsureProps = map[string]bool{}
				}
				v.unsureProps[prop.name] = true
			}
			for _, e := range p.managed {
				v.unsureEntry(e, mapHas(places(), e.mergeKey()))
			}
			for _, key := range p.declared {
				if v.unsureDeclared == nil {
					v.unsureDeclared = map[string]bool{}
				}
				v.unsureDeclared[key] = true
			}
		}
	}
	if m.variants == nil {
		m.variants = map[string]*pomModel{}
	}
	m.variants[key] = v
	return v
}

// unsureEntry notes one dependencyManagement entry of a profile whose state
// is not determined. own: the pom has an entry of its own for the same
// thing, which the profile's would replace where it stands.
//
// An import comes after the pom's own imports, so only what those do not
// answer is in doubt (unsureImports), unless it would replace one of them
// (unsureImportsFirst). An entry manages its own key; one written with a
// reference may mean another key in each pom that inherits it, and is
// filed under the half that is written out, as the index files such an
// entry (pomIndex.dynByArtifact), or under none (unsureAllManaged).
func (m *pomModel) unsureEntry(e pomManaged, own bool) {
	note := func(set *map[string]bool, key string) {
		if *set == nil {
			*set = map[string]bool{}
		}
		(*set)[key] = true
	}
	refGroup, refArtifact := strings.Contains(e.group, "${"), strings.Contains(e.artifact, "${")
	switch {
	case e.isImport && own:
		m.unsureImportsFirst = true
	case e.isImport:
		m.unsureImports = true
	case strings.Contains(e.typ+e.classifier, "${") || refGroup && refArtifact:
		m.unsureAllManaged = true
	case refGroup:
		note(&m.unsureByArtifact, e.artifact)
	case refArtifact:
		note(&m.unsureByGroup, e.group)
	default:
		note(&m.unsureManaged, pomKindOf(e.typ, e.classifier).key(e.group, e.artifact))
	}
}

// unsureFor reports whether a profile whose state is not determined may
// manage group:artifact of the kind key names.
func (m *pomModel) unsureFor(group, artifact, key string) bool {
	return m.unsureAllManaged || m.unsureManaged[key] || m.unsureByArtifact[artifact] || m.unsureByGroup[group]
}

// undecided reports a pom, with its profiles applied, in which a profile
// whose state is not determined would change something: a property, an
// entry of dependencyManagement, an import or a declaration.
func (m *pomModel) undecided() bool {
	return len(m.unsureProps)+len(m.unsureManaged)+len(m.unsureByArtifact)+len(m.unsureByGroup)+len(m.unsureDeclared) > 0 ||
		m.unsureAllManaged || m.unsureImports || m.unsureImportsFirst
}

// pomStateBytes is states as bytes, to key a pom's variants by.
func pomStateBytes(states []pomProfileState) []byte {
	out := make([]byte, len(states))
	for i, s := range states {
		out[i] = byte(s)
	}
	return out
}

// mergeKey is what a managed entry is merged by when a profile is put into
// its pom: an entry of a profile replaces the pom's entry for the same
// group, artifact, type and classifier, and an import only an import.
func (e pomManaged) mergeKey() string {
	key := pomKindOf(e.typ, e.classifier).key(e.group, e.artifact)
	if e.isImport {
		return key + pomKindSeparator + "import"
	}
	return key
}
