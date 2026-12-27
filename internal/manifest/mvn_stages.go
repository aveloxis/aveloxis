// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The stages of Maven's model builder, in Maven's order (0.29.29x).
//
// Maven builds the effective model of a pom in two phases (the model
// builder's reference, maven.apache.org/ref/3.9.9/maven-model-builder):
//
//	phase 1: profile activation; raw model validation; model normalization;
//	         profile injection; parent resolution; inheritance assembly;
//	         model interpolation
//	phase 2: ...; dependency management import; dependency management
//	         injection; ...
//
// Each step that can change a dependency's version is one function here, and
// they are called in that order with the build context that was fixed before
// the first of them (mvn_context.go):
//
//	stage 1  profileStates    which profiles of one pom are on, off, unknown
//	stage 3  injectProfiles   the pom with its profiles put into it
//	stage 4  pomTree.chain    the pom's parents (pom_tree.go)
//	stage 5  pomTree.effective the pom and its parents as one model: a view
//	stage 7  mvnEffective.value interpolation, once, in that model
//	phase 2  mvnEffective.ask  import, and the version management gives
//
// What is NOT KNOWN is carried as a value and never as a mark inside a
// string: a profile is mvnUnknown, a text is an mvnValue with a reason, and a
// source of managed versions that could not be read is passed with its
// reason. Unknown follows the rules a value follows: a child's property
// that is known stands over a parent's that is not.

// mvnRole is the part a pom plays in a build, which decides what of the
// build context it is read with.
type mvnRole uint8

// The roles.
const (
	// mvnRoleBuild: a pom of the build, and the parents it inherits from, in
	// the clone or fetched. The whole context applies, and a <file>
	// activator is looked for in the directory of the pom being built
	// (probes F1b to F1j).
	mvnRoleBuild mvnRole = iota
	// mvnRoleImport: a pom imported into dependencyManagement, and its own
	// parents. Its property activators see the command line's -D and the
	// JVM's properties; -P is not applied to
	// it; no <file> activator of it holds; and its texts are interpolated
	// with its own model alone (probes F2b to F2n, F3a to F3d, P8c to P8h,
	// S9, S21).
	mvnRoleImport
	// mvnRoleGradle: a pom Gradle reads as a platform: its profiles that are
	// active by default are on and no other is, as before the stages.
	mvnRoleGradle
)

// mvnValue is a text that is known, or is not and says why.
type mvnValue struct {
	// text is the text, interpolated; it may still hold a ${reference}
	// nothing sets, which Maven leaves as written.
	text string
	// why is "" for a value that is known; otherwise the reason
	// (model.VersionReason*) it is not.
	why string
}

// resolved reports a value that is known, is not empty and holds no
// reference.
func (v mvnValue) resolved() bool {
	return v.why == "" && v.text != "" && !strings.Contains(v.text, "${")
}

// propertyState is the truth of the <property> activator in the build b
// (Maven's PropertyProfileActivator; probes A1 to A3b, A8 to A8e, J2): the
// property is looked for among the user properties and then the JVM's, never
// among the pom's own. With a <value> the activator holds when the property
// has that value, or, written "!value", when it has not; with none, when the
// property is set and not empty, or, the name written "!name", when it is
// not.
func (a pomActivation) propertyState(b *mvnBuild) mvnTri {
	name := strings.TrimPrefix(a.propName, "!")
	if name == "" {
		return mvnOff // Maven reports the profile as malformed and leaves it off
	}
	p := b.userProperty(name)
	if p.set == mvnOff {
		p = b.systemProperty(name)
	}
	if p.set == mvnUnknown {
		return mvnUnknown
	}
	tri := func(holds bool) mvnTri {
		if holds {
			return mvnOn
		}
		return mvnOff
	}
	if a.propValue != "" {
		want, negated := strings.TrimPrefix(a.propValue, "!"), strings.HasPrefix(a.propValue, "!")
		if p.set == mvnOn && !p.known {
			return mvnUnknown // set on every machine, to a value that is the machine's
		}
		equal := p.set == mvnOn && p.value == want
		return tri(equal != negated)
	}
	// Set on every machine with a value of the machine: none of those the
	// JVM always sets is empty.
	nonEmpty := p.set == mvnOn && (!p.known || p.value != "")
	return tri(nonEmpty != (name != a.propName))
}

// mvnMinimumJava is the oldest Java that runs the Maven the reader follows,
// as a java.version is written: maven-core-3.10.0.jar's classes are of
// class-file version 52 (javap -v of org/apache/maven/DefaultMaven.class:
// "major version: 52"), which is Java 8, whose java.version reads
// "1.8.0_NNN"; every later Java's reads "9" and up. A <jdk> activator is
// decided only when it holds, or does not, for every one of them.
var mvnMinimumJava = []int{1, 8}

// machineTruth is the truth of the machine's activators of a profile: the
// <jdk>, the <os>, an element this reader does not know. Most are the
// building machine's (mvnUnknown); these are decided (review 15a, F8):
//
//   - a <jdk> range of one interval that every Java from mvnMinimumJava on
//     is inside ([1.8,) is on) or outside ([1.0,1.1), (,1.8) are off), and a
//     prefix of "1." that no such Java's version begins with (1.4 is off,
//     !1.4 is on), as Maven's JdkVersionProfileActivator compares them
//     (probes F8 of batch 13; a list of intervals is not decided).
//
// No part of an <os> is decided, a <family> included. Maven knows eleven
// family names (org.codehaus.plexus.util.Os), and matches any other text
// as a part of the machine's os.name: Maven 3.10.3 on macOS has the
// profile of <family>os x</family> on and of <family>!os x</family> off,
// so "linux" or "aix" hold wherever the name has the text. (A family
// outside the eleven was taken for one that holds on no machine, on the
// strength of a probe with "zzz", which is in no system's name; the
// pom's own value was then stored where Maven gives the profile's.)
func (a pomActivation) machineTruth() mvnTri {
	if !a.hasJDK && a.osFamily == "" && !a.osOther && !a.other {
		// An extract that does not say which: not decided.
		return mvnUnknown
	}
	truth := mvnOn
	and := func(s mvnTri) {
		switch {
		case s == mvnOff || truth == mvnOff:
			truth = mvnOff
		case s == mvnUnknown:
			truth = mvnUnknown
		}
	}
	if a.other || a.osOther || a.osFamily != "" {
		and(mvnUnknown)
	}
	if a.hasJDK {
		and(mvnJDKTruth(a.jdk))
	}
	return truth
}

// mvnJDKTruth decides a <jdk> activator for every Java from mvnMinimumJava
// on, or says mvnUnknown.
func mvnJDKTruth(v string) mvnTri {
	if v == "" {
		return mvnUnknown
	}
	if v[0] == '[' || v[0] == '(' {
		last := v[len(v)-1]
		inner := v[1 : len(v)-1]
		lo, hi, two := strings.Cut(inner, ",")
		if (last != ']' && last != ')') || !two || strings.ContainsAny(hi, ",[]()") {
			return mvnUnknown
		}
		lo, hi = mvnTrim(lo), mvnTrim(hi)
		loV, okL := mvnVersionParts(lo)
		hiV, okH := mvnVersionParts(hi)
		if (lo != "" && !okL) || (hi != "" && !okH) {
			return mvnUnknown
		}
		min := mvnMinimumJava
		switch {
		case hi == "" && (lo == "" || mvnCompareParts(loV, min) < 0 || (mvnCompareParts(loV, min) == 0 && v[0] == '[')):
			return mvnOn
		case hi != "" && (mvnCompareParts(hiV, min) < 0 || (mvnCompareParts(hiV, min) == 0 && last == ')')):
			return mvnOff
		}
		return mvnUnknown
	}
	prefix, negated := strings.CutPrefix(v, "!")
	rest, isOne := strings.CutPrefix(prefix, "1.")
	if !isOne || rest == "" || rest[0] < '0' || rest[0] > '9' || (rest[0] == '8' && (len(rest) == 1 || rest[1] < '0' || rest[1] > '9')) {
		return mvnUnknown
	}
	// "1." and a digit that is not the 8 of 1.8: no java.version from 1.8
	// on begins so.
	if negated {
		return mvnOn
	}
	return mvnOff
}

func mvnVersionParts(s string) ([]int, bool) {
	var out []int
	for _, p := range strings.FieldsFunc(s, func(r rune) bool { return r == '.' || r == '_' || r == '-' }) {
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil, false
		}
		out = append(out, n)
	}
	return out, len(out) > 0
}

func mvnCompareParts(a, b []int) int {
	for i := 0; i < len(a) || i < len(b); i++ {
		x, y := 0, 0
		if i < len(a) {
			x = a[i]
		}
		if i < len(b) {
			y = b[i]
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
	}
	return 0
}

// fileState is the truth of the <file> activator of a profile that holder
// holds, for the pom being built in basedir.
//
// The path is interpolated with ${basedir}, then ${project.rootDirectory}
// (mvnRootDirectory), then the properties holder itself writes outside its
// profiles, then the user and the JVM properties (probes A7 to A7l: not a
// parent's, not a child's, not another profile's, no other project.*;
// Maven 3.10.0's ProfileActivationFilePathInterpolator, whose value
// sources are in that order); a reference none of them sets stays in the
// path as written.
//
// An imported pom that comes from a package repository has no directory
// (basedir ""), and no <file> activator of it holds (probes F2f to F2l).
// One that is a file of the clone has one, and Maven decides the activator
// there (Maven 3.10.3, a BOM that is a module of the build, its profile's
// <exists>marker</exists> with the marker in the BOM's directory: the
// profile's 2.0 over the BOM's 1.0). It is not decided here: with what the
// path of an imported pom's profile is interpolated was not probed, and
// the activator was taken for one that does not hold, which stored the
// BOM's 1.0 in that build.
func (a pomActivation) fileState(b *mvnBuild, holder *pomModel, role mvnRole, root, basedir string) mvnTri {
	if role == mvnRoleImport && basedir == "" {
		return mvnOff
	}
	written, missing := a.fileExists, false
	if written == "" {
		written, missing = a.fileMiss, true
	}
	if written == "" {
		return mvnOff
	}
	if role == mvnRoleImport {
		return mvnUnknown
	}
	if root == "" || basedir == "" {
		return mvnUnknown
	}
	unknown := false
	path := pomSubstitute(written, func(name string) (string, bool) {
		switch name {
		case "basedir", "project.basedir", mvnRootDirectoryName:
			return "", false // the directory: put in by exists
		}
		if v, ok := holder.props[name]; ok {
			return v, true
		}
		p := b.userProperty(name)
		if p.set == mvnOff {
			p = b.systemProperty(name)
		}
		switch {
		case p.set == mvnUnknown, p.set == mvnOn && !p.known:
			unknown = true
			return "", true
		case p.set == mvnOn:
			return p.value, true
		}
		return "", false
	})
	if unknown {
		return mvnUnknown
	}
	env := pomProfileEnv{root: root, dir: basedir}
	if strings.Contains(path, "${"+mvnRootDirectoryName+"}") {
		env.rootDir, env.rootDirKnown = mvnRootDirectory(b, root, basedir)
	}
	exists, known := env.existsAt(path, true)
	if !known {
		return mvnUnknown
	}
	if exists != missing {
		return mvnOn
	}
	return mvnOff
}

// mvnRootDirectoryName is the reference a <file> activation names the root
// directory of the project being built with.
const mvnRootDirectoryName = "project.rootDirectory"

// mvnRootDirectory is ${project.rootDirectory} for the pom being built in
// basedir, as Maven 3.10.0 gives it to a <file> activation (its
// DefaultRootLocator.findMandatoryRoot, probes T1 to T4, S4, X1 to X9 of
// the whole-program review): the nearest directory from basedir upwards
// that has a .mvn directory (a file named .mvn is none: probe X6); with
// none, maven.multiModuleProjectDirectory, which the mvn script sets to
// the nearest such directory above the directory the build is started in,
// and otherwise to that directory itself. Looked for no higher than the
// clone, as the build's own .mvn is (mvnConfigDir). known is false where
// it is the building machine's: a .mvn that is a link or cannot be looked
// at, a command line that is not read, or one that sets
// maven.multiModuleProjectDirectory itself; and for a merge of builds whose
// fallbacks differ (mvnBuild.fallbackRoot).
func mvnRootDirectory(b *mvnBuild, root, basedir string) (dir string, known bool) {
	switch dir, state := mvnConfigDir(root, basedir); state {
	case mvnOn:
		return dir, true
	case mvnUnknown:
		return "", false
	}
	if b == nil || b.unread != "" {
		return "", false
	}
	if p := b.userProperty("maven.multiModuleProjectDirectory"); p.set != mvnOff {
		return "", false
	}
	if dir := b.fallbackRoot(); dir != "" {
		return dir, true
	}
	return "", false
}

// fallbackRoot is the root directory of a pom with no .mvn from its own
// directory upwards, as the build sets maven.multiModuleProjectDirectory
// (mvnRootDirectory): the directory of the .mvn that applies to the build
// (configDir, which read finds from the start with mvnConfigDir), else the
// start directory. "" when it is not known: a merge of builds whose
// fallbacks differ (rootUnknown), or a build with no start. It is part of
// the build's fieldSignature: two builds that differ only in it answer a
// <file> activation by ${project.rootDirectory} differently (whole-chunk
// review 2, M2-1).
func (b *mvnBuild) fallbackRoot() string {
	switch {
	case b.rootUnknown:
		return ""
	case b.configDir != "":
		return filepath.Clean(b.configDir)
	case b.start == "":
		return ""
	}
	return filepath.Clean(b.start)
}

// profileStates is STAGE 1, profile activation, for one pom in one role
// (Maven's DefaultProfileSelector; probes A4a to A6b, A8f, A8g, A9):
//
//   - a profile the command line asks off is off;
//   - one it asks for is on;
//   - otherwise a profile is on when it names an activator and every
//     activator it names holds;
//   - a profile that is active by default and is not on that way is on
//     when NO profile of the same pom is on, and off otherwise.
//
// basedir is the directory of the pom being built ("" when there is none):
// a parent's profiles are decided again for each pom that inherits.
func (t *pomTree) profileStates(b *mvnBuild, m *pomModel, role mvnRole, basedir string) []mvnTri {
	if len(m.activations) == 0 {
		return nil
	}
	t.profileDecisions += len(m.activations)
	if role == mvnRoleBuild && b != nil && len(b.parts) > 1 && b.unread == "" {
		// A pom that builds started at different roots build: each profile
		// as each of those builds decides it, with its own request and its
		// own activators; a profile the builds decide alike is decided
		// (review 21, F2 and F3: a default profile one root asks on and the
		// other does not ask is on from both).
		var states []mvnTri
		for k, part := range b.parts {
			got := t.profileStates(part, m, role, basedir)
			if k == 0 {
				states = got
				continue
			}
			for i := range states {
				if states[i] != got[i] {
					states[i] = mvnUnknown
				}
			}
		}
		return states
	}
	states := make([]mvnTri, len(m.activations))
	if role == mvnRoleGradle {
		for i, a := range m.activations {
			if a.byDefault {
				states[i] = mvnOn
			}
		}
		return states
	}
	truths := make([]mvnTri, len(m.activations))
	askedOff := make([]bool, len(m.activations))
	requestUnknown := make([]bool, len(m.activations))
	held, unknown := 0, 0
	for i, a := range m.activations {
		truths[i] = t.activated(b, m, i, a, role, basedir, &askedOff[i], &requestUnknown[i])
		switch truths[i] {
		case mvnOn:
			held++
		case mvnUnknown:
			unknown++
		}
	}
	for i, a := range m.activations {
		othersHeld, othersUnknown := held, unknown
		switch truths[i] {
		case mvnOn:
			othersHeld--
		case mvnUnknown:
			othersUnknown--
		}
		switch {
		case askedOff[i]:
			states[i] = mvnOff
		case truths[i] == mvnOn:
			states[i] = mvnOn
		case truths[i] == mvnUnknown && a.byDefault && othersHeld == 0 && othersUnknown == 0 && !requestUnknown[i]:
			// On by its activator, or else by default with nothing to
			// switch it off: on either way. Not when what is not known is
			// the command line's request, which may ask it off (review 20,
			// H-A: two roots, one with -P !d).
			states[i] = mvnOn
		case truths[i] == mvnUnknown:
			states[i] = mvnUnknown
		case !a.byDefault || othersHeld > 0:
			states[i] = mvnOff
		case othersUnknown > 0:
			states[i] = mvnUnknown
		default:
			states[i] = mvnOn
		}
	}
	return states
}

// activated is whether profile i of m is switched on by the command line or
// by its activators; askedOff is set when the command line asks it off, and
// requestUnknown when what the command line asks of it is not known.
func (t *pomTree) activated(b *mvnBuild, m *pomModel, i int, a pomActivation, role mvnRole, basedir string, askedOff, requestUnknown *bool) mvnTri {
	if role == mvnRoleBuild {
		switch state, asked := b.requested(m.profiles[i].id); {
		case asked && state == mvnOff:
			*askedOff = true
			return mvnOff
		case asked && state == mvnUnknown:
			*requestUnknown = true
			return state
		case asked:
			return state
		}
	}
	if !a.machine && !a.hasProperty && !a.hasFile {
		return mvnOff
	}
	truth := mvnOn
	and := func(s mvnTri) {
		switch {
		case s == mvnOff || truth == mvnOff:
			truth = mvnOff
		case s == mvnUnknown:
			truth = mvnUnknown
		}
	}
	if a.machine {
		and(a.machineTruth())
	}
	if a.hasProperty {
		and(a.propertyState(b))
	}
	if a.hasFile {
		and(a.fileState(b, m, role, t.root, basedir))
	}
	return truth
}

// mvnInjected is one pom with its profiles put into it, for one way its
// profiles come out.
type mvnInjected struct {
	// raw is the pom as written; m the pom with the dependencyManagement and
	// the modules of the profiles that are on put in. Its properties are
	// asked of property.
	raw, m *pomModel
	states []mvnTri
	// set are the properties the profiles that are on set: they stand over
	// the pom's own, which are not copied for them (a pom of many
	// properties, read with many outcomes of its profiles, was their
	// product).
	set map[string]string
	// maybeProps are, by name, the values the profiles whose state is NOT
	// KNOWN would give a property.
	maybeProps map[string][]string
	// entryMaybe marks the entries of m.managed that only such a profile
	// holds (they are there, or they are not); entryAlts are, for an entry
	// of the pom, what such profiles would put in its place.
	entryMaybe map[int]bool
	entryAlts  map[int][]pomManaged
	// importMaybeAt is the first place of the list a profile whose state is
	// not known would make an import of; -1 when there is none.
	importMaybeAt int
	// mv is the pom's dependencyManagement with the profiles' entries laid
	// over it; nil when no profile changes it (the pom's own list).
	mv *pomManagedView
	// knownProfileManagement: a profile whose state IS known holds
	// dependencyManagement (see mvnProfileManagementLeavesTreeNotWhole).
	knownProfileManagement bool
}

// property is the value of a property of the pom with its profiles in.
func (in *mvnInjected) property(name string) (string, bool) {
	if v, ok := in.set[name]; ok {
		return v, true
	}
	v, ok := in.raw.props[name]
	return v, ok
}

// properties are all of them, written out (for the stored extract of the
// shape before the stages, and for tests).
func (in *mvnInjected) properties() map[string]string {
	out := make(map[string]string, len(in.raw.props)+len(in.set))
	for name, value := range in.raw.props {
		out[name] = value
	}
	for name, value := range in.set {
		out[name] = value
	}
	return out
}

// entry is the dependencyManagement entry at place j, the profiles' in.
func (in *mvnInjected) entry(j int) pomManaged {
	if in.mv != nil {
		return in.mv.entry(j)
	}
	return in.raw.managed[j]
}

// index is the index of the dependencyManagement with the profiles' in.
func (in *mvnInjected) index() *pomIndex {
	if in.mv != nil {
		return in.mv.index()
	}
	return in.raw.index()
}

// managedList is the dependencyManagement with the profiles' in, written
// out (for the stored extract of a fetched pom).
func (in *mvnInjected) managedList() []pomManaged {
	if in.mv == nil {
		return in.raw.managed
	}
	n := len(in.raw.managed) + len(in.mv.extra)
	out := make([]pomManaged, n)
	for j := range out {
		out[j] = in.mv.entry(j)
	}
	return out
}

// undecided reports that a profile whose state is not known would change
// something of this pom.
func (in *mvnInjected) undecided() bool {
	return len(in.maybeProps)+len(in.entryMaybe)+len(in.entryAlts) > 0
}

// injectProfiles is STAGE 3, profile injection: Maven puts the profiles that
// are on into the pom before anything inherits from it. In the order the
// profiles are written (probes A10a, A10b), a profile's property stands over
// the pom's (A4a), and its dependencyManagement entry takes the place of the
// pom's entry for the same group, artifact, type and classifier, as written
// (A12), or comes after the pom's own.
//
// A profile whose state is not known puts nothing in. What it would set is
// kept beside what is there: a property's other value (maybeProps), an
// entry's replacement (entryAlts), an entry that may or may not be there
// (entryMaybe). A value that is the same either way is a value.
//
// One is made for each way the profiles of a pom come out and kept on the
// pom, as the variants were.
func injectProfiles(raw *pomModel, states []mvnTri) *mvnInjected {
	// The memo is keyed by the states of the profiles that carry something
	// (pomProfile.carries); the state of one that carries nothing changes
	// nothing a stage reads (it was already counted when the others were
	// decided). Review 15b, F2: a parent's content-less <file> profiles,
	// decided again in each module's directory, made one full copy of the
	// parent's dependencyManagement per module (975 KB of poms, 1.47 GB).
	states = mvnCarriedStates(raw, states)
	key := string(mvnStateBytes(states))
	if in, ok := raw.injected[key]; ok {
		return in
	}
	in := &mvnInjected{raw: raw, m: raw, states: states, importMaybeAt: -1}
	// What is copied is only what a profile that is on, or whose state is
	// not known, changes.
	copyManaged, copyModules := false, false
	for i, p := range raw.profiles {
		if states[i] != mvnOff && len(p.managed) > 0 {
			copyManaged = true
		}
		if states[i] == mvnOn && len(p.modules) > 0 {
			copyModules = true
		}
	}
	if len(raw.profiles) > 0 {
		v := raw
		if copyModules {
			v = &pomModel{}
			*v = *raw
			v.idx, v.injected = raw.idx, nil
			v.modules = append([]string(nil), raw.modules...)
		}
		// The profiles' entries are laid over the pom's list, never
		// copied with it (pomManagedView).
		var mv *pomManagedView
		if copyManaged {
			mv = &pomManagedView{base: raw}
			in.mv = mv
		}
		for i, p := range raw.profiles {
			switch states[i] {
			case mvnOn:
				if len(p.managed) > 0 {
					in.knownProfileManagement = true
				}
				for _, prop := range p.props {
					if in.set == nil {
						in.set = map[string]string{}
					}
					in.set[prop.name] = prop.value
					delete(in.maybeProps, prop.name)
				}
				for _, e := range p.managed {
					if place, own := mv.place(e.mergeKey()); own {
						mv.set(place, e)
						delete(in.entryAlts, place)
						delete(in.entryMaybe, place)
						continue
					}
					mv.push(e)
				}
				v.modules = append(v.modules, p.modules...)
			case mvnUnknown:
				for _, prop := range p.props {
					if in.maybeProps == nil {
						in.maybeProps = map[string][]string{}
					}
					in.maybeProps[prop.name] = append(in.maybeProps[prop.name], prop.value)
				}
				for _, e := range p.managed {
					place, own := mv.place(e.mergeKey())
					if !own {
						place = mv.push(e)
						if in.entryMaybe == nil {
							in.entryMaybe = map[int]bool{}
						}
						in.entryMaybe[place] = true
						continue
					}
					if in.entryAlts == nil {
						in.entryAlts = map[int][]pomManaged{}
					}
					in.entryAlts[place] = append(in.entryAlts[place], e)
					if e.importish() && !mv.entry(place).importish() && (in.importMaybeAt < 0 || place < in.importMaybeAt) {
						// It may make an import of an entry (review 20, H-C).
						in.importMaybeAt = place
					}
				}
			default:
				if len(p.managed) > 0 {
					in.knownProfileManagement = true
				}
			}
		}
		// A property a profile that is not known would set to the value it
		// has anyway is a value.
		for name, alts := range in.maybeProps {
			cur, set := in.property(name)
			same := set
			for _, alt := range alts {
				same = same && alt == cur
			}
			if same {
				delete(in.maybeProps, name)
			}
		}
		in.m = v
	}
	if raw.injected == nil {
		raw.injected = map[string]*mvnInjected{}
	}
	raw.injected[key] = in
	return in
}

// mvnCarriedStates is states with every profile that carries nothing
// (pomProfile.carries) taken as off; states itself when there is none such.
func mvnCarriedStates(raw *pomModel, states []mvnTri) []mvnTri {
	var out []mvnTri
	for i, p := range raw.profiles {
		if i < len(states) && states[i] != mvnOff && !p.carries() {
			if out == nil {
				out = append([]mvnTri(nil), states...)
			}
			out[i] = mvnOff
		}
	}
	if out == nil {
		return states
	}
	return out
}

func mvnStateBytes(states []mvnTri) []byte {
	out := make([]byte, len(states))
	for i, s := range states {
		out[i] = byte(s)
	}
	return out
}

// mvnEffectiveKey names one effective model of a walk: the pom, the role it
// is read in, and what the build context says.
type mvnEffectiveKey struct {
	m    *pomModel
	role mvnRole
	// build is the number of the build context (mvnBuild.id) for a pom of
	// the build; consulted, for an imported pom, what the context says of
	// the properties its chain's activators ask for (importSignature).
	build     int
	consulted string
}

// mvnEffective is the effective model of one pom: STAGES 4 and 5, the pom
// and its parents assembled. It is a VIEW: it holds the poms of its chain,
// each with its profiles put in, and nothing that grows with what they say.
// A property is the nearest pom's (probes I1, P6c, A13a); a managed entry
// is looked for in each pom in turn, the nearest first (I5, I9).
type mvnEffective struct {
	tree *pomTree
	b    *mvnBuild
	role mvnRole
	// chain are the poms as written, layers the same with their profiles
	// put in, nearest first.
	chain  []*pomModel
	layers []*mvnInjected
	// tailGap is why the chain does not end at a pom with no parent ("" when
	// it does); tailUnknown why what its missing end says is not known.
	tailGap, tailUnknown string
	// The pom's own coordinates and its parent's, as written.
	group, artifact, version string
	parentGroup, parentVer   string
	parentArtifact           string
	// ci are the values the command line gives the names of a CI-friendly
	// version (mvnCIFriendlyNames), which reach an imported pom too; ciWhy
	// is why they are not known, when they are not.
	ci *mvnCIValues
	// over answers for a property before the poms do: the properties
	// Spring's dependency-management plugin reads a BOM with.
	over func(name string) (string, bool)
	// declaredList and unaskedIs are worked out once (declared, unasked).
	declaredList           []string
	declaredDone           bool
	unaskedIs, unaskedDone bool
	// shadowed is shadowedLayer's answer by layer: 0 not worked out, 1 no
	// import of the layer has a nearer entry's key, 2 one has.
	shadowed []int8
}

// effective is the effective model of m in the build b, built once per walk.
func (t *pomTree) effective(m *pomModel, role mvnRole, b *mvnBuild) *mvnEffective {
	key := mvnEffectiveKey{m: m, role: role}
	switch {
	case b == nil:
	case role == mvnRoleBuild:
		key.build = b.id
	case role == mvnRoleImport:
		key.consulted = t.importSignature(m, b)
	}
	if e, ok := t.effs[key]; ok {
		return e
	}
	if role == mvnRoleImport {
		// One imported pom, read with the command lines of many builds that
		// each switch another of its profiles: the builds times the pom.
		// It is read in mvnImportContexts ways and no more.
		if t.importWays[m] >= mvnImportContexts {
			if t.importWaysPast == 0 {
				t.warn("an imported pom was read with as many different command lines as one analysis reads one with; for the builds past that, what it manages is reported as not obtained", m.path, errImportContexts)
			}
			t.importWaysPast++
			return nil
		}
		if t.importWays == nil {
			t.importWays = map[*pomModel]int{}
		}
		t.importWays[m]++
	}
	e := t.newEffective(m, role, b)
	if role != mvnRoleBuild {
		// An imported pom is the same for every build that says the same of
		// what it asks: it is kept for all of them, and holds none.
		e.b = nil
	}
	if t.effs == nil {
		t.effs = map[mvnEffectiveKey]*mvnEffective{}
	}
	t.effs[key] = e
	return e
}

// mvnImportContexts bounds the ways ONE imported pom is read in one walk: an
// imported pom is the same for every build whose command line says the same
// of the properties its activators ask for (importSignature), so an honest
// clone reads each in one way, or in a few. A clone of many builds whose
// command lines each set another property that a profile of the SAME
// imported pom asks for reads that pom once per build, the builds times the
// pom (a hundred builds over fifty BOMs of twenty thousand profiles: a
// gigabyte). The figure is pomChainLimit, the bound of the other lists a
// build decides the length of; past it the pom is not read for that build,
// which is said (inherited_lookup_failed) and logged, never passed over.
const mvnImportContexts = pomChainLimit

// errImportContexts: the bound above was reached.
var errImportContexts = errors.New("an imported pom is read with no more than mvnImportContexts different command lines in one analysis")

// importSignature is what the build b says of the properties the activators
// of the pom m, and of its parents, ask for: all of the build context an
// imported pom is read with (mvnRoleImport). Two builds that say the same
// share its effective model. It is made from what the BUILD sets, looked up
// among the names the poms ask for, so it costs the size of the command
// line and not the number of profiles (a BOM of twenty thousand profiles
// imported by a hundred builds was their product).
func (t *pomTree) importSignature(m *pomModel, b *mvnBuild) string {
	if b.unread != "" {
		return "\x00" + b.unread
	}
	ci := ""
	for _, name := range []string{"changelist", "revision", "sha1"} {
		if v, ok := b.user[name]; ok {
			ci += fmt.Sprintf("%q\x01%q\x02", name, v)
		}
		if b.userUnsure[name] {
			ci += name + "\x03"
		}
		if b.userSetUnknown[name] {
			ci += name + "\x05"
		}
	}
	// Every name an activator of the import's chain asks, as this build
	// sees it: set or not, its value, and whether that is known (review
	// 21, F1: a name the build has as not known, or a JVM whose properties
	// are not read, was left out, and two builds shared one model).
	chain, _, _ := t.stagedChain(m)
	names := map[string]bool{}
	for _, cm := range chain {
		for name := range cm.activatorNames() {
			names[name] = true
		}
	}
	if len(names) == 0 {
		return ci
	}
	var parts []string
	for name := range names {
		u, sys := b.userProperty(name), b.systemProperty(name)
		// Quoted (%q): a name or value cannot stand for a boundary (review
		// 37, N2's class).
		parts = append(parts, fmt.Sprintf("%q\x01%d%t%t%q\x01%d%t%t%q", name, u.set, u.known, u.notRead, u.value, sys.set, sys.known, sys.notRead, sys.value))
	}
	sort.Strings(parts)
	return ci + "\x04" + strings.Join(parts, "\x02")
}

// mvnChain is one pom's parents as the stages find them.
type mvnChain struct {
	chain        []*pomModel
	gap, unknown string
	// whole: the chain was followed to a pom with no parent.
	whole bool
}

// stagedChain is STAGE 4, parent resolution, for the pom m, worked out once
// per walk: the chain of a pom does not depend on the build that asks.
func (t *pomTree) stagedChain(m *pomModel) (chain []*pomModel, gap, unknown string) {
	if c, ok := t.chains[m]; ok {
		return c.chain, c.gap, c.unknown
	}
	c := &mvnChain{}
	c.chain, c.gap, c.unknown, c.whole = t.chainWhole(m)
	if t.chains == nil {
		t.chains = map[*pomModel]*mvnChain{}
	}
	t.chains[m] = c
	return c.chain, c.gap, c.unknown
}

// activatorNames are the property names the <property> activators of the
// pom's profiles ask for, worked out once.
func (m *pomModel) activatorNames() map[string]bool {
	if m.asksFor == nil {
		m.asksFor = map[string]bool{}
		for _, a := range m.activations {
			if a.hasProperty {
				m.asksFor[strings.TrimPrefix(a.propName, "!")] = true
			}
		}
	}
	return m.asksFor
}

// mvnLayerKey names one way a pom of a chain has its profiles decided: the
// pom, the role, the whole build context (its number), and the directory
// of the pom being built when what the profiles decide can depend on it.
type mvnLayerKey struct {
	m       *pomModel
	role    mvnRole
	build   int
	basedir string
}

// layerStates are profileStates of the chain pom m for the pom being built
// in basedir, decided once for each mvnLayerKey (review 32, H-alpha: a
// parent chain decided again, file activations and all, for each pom and
// context that asks for its coordinates). The directory is part of the key
// only when a profile of m has a file activation: activated reads it for
// nothing else.
func (t *pomTree) layerStates(b *mvnBuild, m *pomModel, role mvnRole, basedir string) []mvnTri {
	if b == nil || len(m.activations) == 0 {
		return t.profileStates(b, m, role, basedir)
	}
	key := mvnLayerKey{m: m, role: role, build: b.id}
	if mvnBasedirDecides(m) {
		key.basedir = basedir
	}
	if states, done := t.layers[key]; done {
		return states
	}
	states := t.profileStates(b, m, role, basedir)
	t.layerWork += len(m.activations)
	if t.layers == nil {
		t.layers = map[mvnLayerKey][]mvnTri{}
	}
	t.layers[key] = states
	return states
}

// mvnBasedirDecides reports whether what the profiles of m decide can
// depend on the directory of the pom being built: a file activation of m.
// (A build that names a settings file is not read: readArgs.)
func mvnBasedirDecides(m *pomModel) bool {
	for _, a := range m.activations {
		if a.hasFile {
			return true
		}
	}
	return false
}

func (t *pomTree) newEffective(m *pomModel, role mvnRole, b *mvnBuild) *mvnEffective {
	chain, gap, unknown := t.stagedChain(m)
	e := &mvnEffective{tree: t, b: b, role: role, chain: chain, tailGap: gap, tailUnknown: unknown, artifact: m.artifact}
	// The directory of the pom being built; and of an imported pom that is
	// a file of the clone, for which it says only that there is one
	// (fileState): a pom from a package repository has none.
	basedir := ""
	if (role == mvnRoleBuild || role == mvnRoleImport) && m.path != "" && !strings.HasPrefix(m.path, "remote:") {
		basedir = filepath.Dir(m.path)
	}
	e.layers = make([]*mvnInjected, len(chain))
	for i, cm := range chain {
		e.layers[i] = injectProfiles(cm, t.layerStates(b, cm, role, basedir))
	}
	if role == mvnRoleImport && b != nil {
		e.ci = b.ciFriendly()
	}
	e.group, e.version = m.group, m.version
	if m.parent != nil {
		e.parentGroup, e.parentVer, e.parentArtifact = m.parent.group, m.parent.version, m.parent.artifact
		if e.group == "" {
			e.group = m.parent.group
		}
		if e.version == "" {
			e.version = m.parent.version
		}
	}
	return e
}

// mvnCIFriendlyNames are the properties of Maven's CI-friendly versions. A
// -D of one of them on the command line (maven.config) reaches every pom of
// the build, an IMPORTED pom and its parents too, where no other -D does:
// it stands over the imported pom's own property, supplies one it does not
// set, and stands over a default profile's (probes F2 to F2e of batch 13:
// revision, sha1 and changelist did; lib.version, rev, revision.x,
// project.version did not, and a -Drevision of jvm.config, a system
// property, did not either).
var mvnCIFriendlyNames = map[string]bool{"revision": true, "sha1": true, "changelist": true}

// mvnModelFields are the fields of the model, beside its coordinates and
// its parent's, that a ${project.NAME} (or ${pom.NAME}, or ${NAME}) reference
// was seen to resolve to in Maven 3.10.0 (probes F5 and F5c of batch 13),
// and whether a child that does not write one inherits its parent's. One a
// pom does not write is not known when Maven gives it a value of its own
// (packaging: jar; build.finalName: artifactId-version), and unresolved
// otherwise. A field not listed here (url, scm.url, build.directory, and
// the rest of the model) is unresolved, and a version written with one is
// not stored (mvnNeverStoreAReference).
var mvnModelFields = map[string]bool{
	"name": false, "packaging": false, "description": true, "inceptionYear": true, "modelVersion": false,
	"organization.name": true, "organization.url": true, "scm.tag": true, "issueManagement.system": true, "ciManagement.system": true,
	"prerequisites.maven": false, "build.finalName": true, "licenses[0].name": true,
}

// mvnLicenseName matches the name of a license of the list by its place:
// Maven reads ${project.licenses[N].name} for any N (case x15 of review
// 16), and a place past the end of the list is unresolved.
var mvnLicenseName = regexp.MustCompile(`^licenses\[[0-9]+\]\.name$`)

// mvnIsModelField reports a field of mvnModelFields, a license by any place.
func mvnIsModelField(field string) bool {
	_, is := mvnModelFields[field]
	return is || mvnLicenseName.MatchString(field)
}

// mvnModelFieldInherited reports a field a child that does not write it
// inherits (mvnModelFields).
func mvnModelFieldInherited(field string) bool {
	if mvnLicenseName.MatchString(field) {
		return mvnModelFields["licenses[0].name"]
	}
	return mvnModelFields[field]
}

// mvnFieldObject is the element of the model a field is part of, when that
// element is inherited WHOLE: the nearest pom that writes the element
// decides, and a field it leaves out is not taken from a parent (probes M1
// of batch 15; cases x07, x08, y01, y02, y05 of review 16). A list of
// licenses is one such element; an empty one is not written.
func mvnFieldObject(field string) string {
	if strings.HasPrefix(field, "licenses[") {
		return "licenses"
	}
	if object, _, ok := strings.Cut(field, "."); ok && mvnWholeObjects[object] {
		return object
	}
	return ""
}

// mvnWholeObjects are the elements mvnFieldObject names.
var mvnWholeObjects = map[string]bool{"organization": true, "scm": true, "issueManagement": true, "ciManagement": true, "licenses": true}

// mvnFieldDefaults are the values Maven gives a field of an element a pom
// writes without that field (probes M1 of batch 15: an scm without a tag
// has the tag HEAD; an empty tag is the empty text).
var mvnFieldDefaults = map[string]string{"scm.tag": "HEAD"}

// writesObject reports whether a pom writes the element object: its marker,
// or one of its fields (an extract stored before the marker was).
func (m *pomModel) writesObject(object string) bool {
	if _, ok := m.fields[object]; ok {
		return true
	}
	for k := range m.fields {
		if strings.HasPrefix(k, object+".") || strings.HasPrefix(k, object+"[") {
			return true
		}
	}
	return false
}

// mvnBareFields are the names an UNPREFIXED reference gives a field of the
// model by: Maven answers them from the user properties, the model's
// properties and the system properties first, and from the model only
// after them; packaging alone is the model's before a property but not
// before a user property (probes H1 of batch 14 and H1b of batch 15; cases
// a01, a03, a26, a28, x01, x02, x06, x14, z04 to z08 of review 16).
func mvnBareField(name string) bool {
	switch name {
	case "version", "groupId", "artifactId", "parent.version", "parent.groupId", "parent.artifactId":
		return true
	}
	return mvnIsModelField(name)
}

// modelField is the value of the model field a reference names: mvnOn with
// the value, mvnOff when it names no field this reader reads, mvnUnknown
// when the value is the building machine's or is not read.
func (e *mvnEffective) modelField(name string) (string, mvnTri) {
	field := ""
	for _, prefix := range []string{"project.", "pom.", ""} {
		if strings.HasPrefix(name, prefix) && mvnIsModelField(name[len(prefix):]) {
			field = name[len(prefix):]
			break
		}
	}
	if field == "" {
		return "", mvnOff
	}
	inherited := mvnModelFieldInherited(field)
	object := mvnFieldObject(field)
	for i, l := range e.layers {
		if i > 0 && !inherited {
			break
		}
		if l.raw.fields == nil && strings.HasPrefix(l.raw.path, "remote:") {
			// A fetched pom stored without its fields: what it says is not
			// known.
			return "", mvnUnknown
		}
		if object != "" && l.raw.writesObject(object) {
			// The element this pom writes decides, whole.
			if v, ok := l.raw.fields[field]; ok {
				return v, mvnOn
			}
			if v, ok := mvnFieldDefaults[field]; ok {
				return v, mvnOn
			}
			return "", mvnOff
		}
		if v, ok := l.raw.fields[field]; ok {
			if field == "build.finalName" && strings.Contains(v, "${") {
				// Not seen what Maven makes of a reference in a written one
				// (a written one without is the value: case x12 of review
				// 16).
				return "", mvnUnknown
			}
			return v, mvnOn
		}
	}
	switch field {
	case "packaging":
		return "jar", mvnOn
	case "build.finalName":
		if e.artifact != "" && e.version != "" {
			return e.artifact + "-" + e.version, mvnOn
		}
	}
	return "", mvnOff
}

// mvnMachineValues are the references whose value is the building machine's
// in every build: the directory the pom is in there, and the time.
var mvnMachineValues = map[string]bool{
	"basedir": true, "project.basedir": true, "pom.basedir": true, "project.baseUri": true, "pom.baseUri": true,
	"build.timestamp": true, "maven.build.timestamp": true,
}

// mvnResolution is what one interpolation met.
type mvnResolution struct {
	// why is the worst reason a reference was not known.
	why string
	// far: a reference was answered by something else than the pom's own
	// text (a parent, the command line).
	far bool
}

// value is STAGE 7, model interpolation, of one text in this effective
// model: once, after the profiles are in and the parents assembled. The
// sources, in Maven's order (the reference's table; probes P1 to P10):
//
//  1. the model's own coordinates, by their project.*, pom.* and bare names;
//  2. the user properties (-D);
//  3. the properties of the poms, the nearest pom first;
//  4. the JVM's system properties, and the environment.
//
// An imported pom is interpolated with 1 and 3 alone. overlay, when not
// nil, answers before 3: the properties of a profile that is not on, for a
// declaration that profile itself writes.
func (e *mvnEffective) value(s string, overlay map[string]string) (mvnValue, bool) {
	if !strings.Contains(s, "${") {
		return mvnValue{text: s}, false
	}
	var res mvnResolution
	text := pomSubstitute(s, func(name string) (string, bool) { return e.resolve(name, overlay, &res) })
	if res.why != "" {
		return mvnValue{why: res.why}, res.far
	}
	return mvnValue{text: text}, res.far
}

// resolve is the value of one reference; ok is false when nothing sets it.
// A reference whose value is not known is answered "" with res.why set.
func (e *mvnEffective) resolve(name string, overlay map[string]string, res *mvnResolution) (string, bool) {
	if e.role != mvnRoleGradle && mvnBareField(name) {
		// An unprefixed field: the properties first, the model after them
		// (mvnBareField). A pom Gradle reads as a platform is read as it
		// was before the stages.
		if name != "packaging" {
			if v, ok := e.fromProperties(name, overlay, res); ok {
				return v, true
			}
		} else if v, ok := e.fromUser(name, res); ok {
			return v, true
		}
		return e.fromModel(name, res)
	}
	if v, ok := e.fromModel(name, res); ok {
		return v, true
	}
	if e.ci != nil {
		// An imported pom: the command line's CI-friendly names stand over
		// its own properties (probes F2 to F2e of batch 13).
		if mvnCIFriendlyNames[name] {
			if e.ci.why != "" {
				return e.unknown(res, e.ci.why)
			}
			if e.ci.unsure[name] {
				return e.unknown(res, model.VersionReasonValueNotRead)
			}
			if v, ok := e.ci.values[name]; ok {
				res.far = true
				return v, true
			}
		}
	}
	if e.role == mvnRoleBuild && mvnMachineValues[name] {
		return e.unknown(res, model.VersionReasonValueNotRead)
	}
	return e.fromProperties(name, overlay, res)
}

// unknown answers a reference whose value is not known, for the reason why.
func (e *mvnEffective) unknown(res *mvnResolution, why string) (string, bool) {
	res.why = worseReason(res.why, why)
	return "", true
}

// fromModel is a reference's value from the model itself: its coordinates
// and its parent's by every spelling Maven reads, and its other fields.
func (e *mvnEffective) fromModel(name string, res *mvnResolution) (string, bool) {
	switch name {
	case "project.version", "pom.version", "version":
		if e.version != "" {
			return e.version, true
		}
	case "project.groupId", "pom.groupId", "groupId":
		if e.group != "" {
			return e.group, true
		}
	case "project.artifactId", "pom.artifactId", "artifactId":
		if e.artifact != "" {
			return e.artifact, true
		}
	case "project.parent.version", "parent.version":
		if e.parentVer != "" {
			return e.parentVer, true
		}
	case "project.parent.groupId", "parent.groupId":
		if e.parentGroup != "" {
			return e.parentGroup, true
		}
	case "pom.parent.version", "pom.parent.groupId", "project.parent.artifactId", "pom.parent.artifactId", "parent.artifactId":
		// Maven reads these spellings too (probes P4b and F1 of batch 13).
		// A pom Gradle reads as a platform is read as it was before the
		// stages, which did not.
		if v := map[string]string{"pom.parent.version": e.parentVer, "pom.parent.groupId": e.parentGroup,
			"project.parent.artifactId": e.parentArtifact, "pom.parent.artifactId": e.parentArtifact, "parent.artifactId": e.parentArtifact}[name]; v != "" && e.role != mvnRoleGradle {
			return v, true
		}
	}
	if e.role != mvnRoleGradle {
		if v, state := e.modelField(name); state != mvnOff {
			if state == mvnUnknown {
				return e.unknown(res, model.VersionReasonValueNotRead)
			}
			return v, true
		}
	}
	return "", false
}

// fromUser is a reference's value from the user properties of the build
// (-D).
func (e *mvnEffective) fromUser(name string, res *mvnResolution) (string, bool) {
	if e.role != mvnRoleBuild {
		return "", false
	}
	switch p := e.b.userProperty(name); {
	case p.set == mvnUnknown && e.b != nil && e.b.unread != "":
		return e.unknown(res, e.b.unread)
	case p.set == mvnUnknown && p.notRead:
		return e.unknown(res, model.VersionReasonValueNotRead)
	case p.set == mvnUnknown:
		return e.unknown(res, model.VersionReasonProfileNotDetermined)
	case p.set == mvnOn && !p.known:
		// Set to a value of the building machine (a session directory):
		// no value of a model this reader writes.
		return e.unknown(res, model.VersionReasonValueNotRead)
	case p.set == mvnOn:
		res.far = true
		return p.value, true
	}
	return "", false
}

// fromProperties is a reference's value from the properties, in Maven's
// order: the user properties, the model's (the nearest pom first, a
// profile's among its pom's) and the system properties.
func (e *mvnEffective) fromProperties(name string, overlay map[string]string, res *mvnResolution) (string, bool) {
	if e.over != nil {
		if v, ok := e.over(name); ok {
			res.far = true
			return v, true
		}
	}
	if v, ok := e.fromUser(name, res); ok {
		return v, true
	}
	if v, ok := overlay[name]; ok {
		return v, true
	}
	for i, layer := range e.layers {
		if len(layer.maybeProps[name]) > 0 {
			// A profile whose state is not known would set it otherwise.
			return e.unknown(res, model.VersionReasonProfileNotDetermined)
		}
		if v, ok := layer.property(name); ok {
			res.far = res.far || i > 0
			return v, true
		}
	}
	if e.role == mvnRoleBuild {
		switch p := e.b.systemProperty(name); {
		case p.set == mvnUnknown, p.set == mvnOn && !p.known:
			return e.unknown(res, model.VersionReasonValueNotRead)
		case p.set == mvnOn:
			res.far = true
			return p.value, true
		}
	}
	return "", false
}

// unasked reports whether this model's chain declares a repository that is
// never asked.
func (e *mvnEffective) unasked() bool {
	if !e.unaskedDone {
		e.unaskedIs, e.unaskedDone = chainAsker(e.chain).unasked(), true
	}
	return e.unaskedIs
}

// declared are the repositories this model's chain declares and that may be
// fetched from.
func (e *mvnEffective) declared() []string {
	if e.declaredDone {
		return e.declaredList
	}
	var only *pomModel
	declaring := 0
	for _, m := range e.chain {
		if len(m.fetchable) > 0 && !strings.HasPrefix(m.path, "remote:") {
			if declaring++; only == nil {
				only = m
			}
		}
	}
	switch declaring {
	case 0:
	case 1:
		e.declaredList = only.fetchable
	default:
		e.declaredList = fetchableDeclared(e.chain)
	}
	e.declaredDone = true
	return e.declaredList
}

// mvnReading is the reading of ONE file by the stages: what its questions
// worked out that depends on the model asking, kept for that file only (a
// key of a file and of what another file says is a product across files).
type mvnReading struct {
	first   map[mvnListAt]*mvnFirstKeys
	imports map[mvnImportAt]*mvnImportCoordinates
	// takes: by the place of a row among the rows of the pom, what a
	// dependency that writes no version, and was given none in this
	// reading, may yet take of the entries of its tree (mvnTake). Only
	// such rows have one.
	takes map[int]mvnTake
}

// mvnTake is what a dependency that writes no version may take of the
// dependencyManagement entries of its tree, in one reading of its pom or
// in the readings of several builds joined (SettleMavenManaged keeps an
// entry inventoried while a dependency left with no version may take it).
type mvnTake struct {
	// open: which entry manages the dependency is not known. It may take
	// any entry of its name.
	open bool
	// version, has: an entry that was read would give it this version.
	version string
	has     bool
	// more are the other versions the readings of other builds would give
	// it (mvnRootsFold.takeIn); a single reading leaves none.
	more []string
}

// gives reports that version is one the dependency may be given.
func (t mvnTake) gives(version string) bool {
	if t.has && t.version == version {
		return true
	}
	for _, v := range t.more {
		if v == version {
			return true
		}
	}
	return false
}

// take records what the row at place i may take (mvnTake). A reading that
// is not kept (nil) records nothing.
func (rd *mvnReading) take(i int, t mvnTake) {
	if rd == nil {
		return
	}
	if rd.takes == nil {
		rd.takes = map[int]mvnTake{}
	}
	rd.takes[i] = t
}

// mvnListAt names one list of a pom's reference-keyed entries as one
// effective model reads it (pomIndex files them).
type mvnListAt struct {
	e    *mvnEffective
	l    *mvnInjected
	kind byte
	half string
}

// mvnFirstKeys is, for such a list, the first entry that means each key in
// the model, and why an entry's key is not known when one is not.
type mvnFirstKeys struct {
	first   map[string]int
	unknown string
}

type mvnImportAt struct {
	e *mvnEffective
	l *mvnInjected
	n int
}

type mvnImportCoordinates struct {
	group, artifact, version string
	// why is why the coordinates are not known; dead that the import was
	// looked for and is no pom this tree can read, with why (reason) and
	// why what it says is not known (unknown).
	why             string
	dead            bool
	reason, unknown string
}

// firstRef is the first entry of list (reference-keyed entries of layer l)
// whose coordinates mean key in e. unknown is not "" when an entry of the
// list is written with a value that is not known: it may manage anything.
func (e *mvnEffective) firstRef(rd *mvnReading, l *mvnInjected, list []int, at mvnListAt, key string) (j int, found bool, unknown string) {
	if len(list) == 0 {
		return 0, false, ""
	}
	means := func(j int) (string, string) {
		en := l.entry(j)
		var why string
		part := func(s string) string {
			v, _ := e.value(s, nil)
			why = worseReason(why, v.why)
			return v.text
		}
		typ := part(en.typ)
		k := pomKindOf(typ, part(en.classifier)).key(part(en.group), part(en.artifact))
		if en.maybeImport() && part(en.scope) == "import" && typ == "pom" && why == "" {
			// An import in this model: Maven takes it out of the list it
			// manages by (it is asked among the imports, askImports), and
			// no question means the empty key.
			return "", ""
		}
		return k, why
	}
	if rd == nil || len(list) <= pomRefListSmall {
		for _, n := range list {
			switch k, why := means(n); {
			case why != "":
				unknown = worseReason(unknown, why)
			case k == key && !found:
				j, found = n, true
			}
		}
		return j, found, unknown
	}
	keys, ok := rd.first[at]
	if !ok {
		keys = &mvnFirstKeys{first: make(map[string]int, len(list))}
		for _, n := range list {
			k, why := means(n)
			if why != "" {
				keys.unknown = worseReason(keys.unknown, why)
				continue
			}
			if !mapHas(keys.first, k) {
				keys.first[k] = n
			}
		}
		if rd.first == nil {
			rd.first = map[mvnListAt]*mvnFirstKeys{}
		}
		rd.first[at] = keys
	}
	j, found = keys.first[key]
	return j, found, keys.unknown
}

// importAt is what import n of layer l is in e, worked out once per file.
func (e *mvnEffective) importAt(rd *mvnReading, l *mvnInjected, n int) *mvnImportCoordinates {
	at := mvnImportAt{e, l, n}
	if rd != nil {
		if got, ok := rd.imports[at]; ok {
			return got
		}
	}
	en := l.entry(l.index().pos(n))
	got := &mvnImportCoordinates{}
	part := func(s string) string {
		v, _ := e.value(s, nil)
		got.why = worseReason(got.why, v.why)
		return v.text
	}
	got.group, got.artifact, got.version = part(en.group), part(en.artifact), part(en.version)
	if rd != nil {
		if rd.imports == nil {
			rd.imports = map[mvnImportAt]*mvnImportCoordinates{}
		}
		rd.imports[at] = got
	}
	return got
}

// importIs reports whether the entry en is an import in e: one whose type
// and scope are written out is one when they are pom and import; one that
// writes either with a reference (pomManaged.maybeImport) is one when they
// interpolate to pom and import, as Maven imports by the model as
// interpolated. why is not "" when that is not known: a reference to a
// value that is not known.
func (e *mvnEffective) importIs(en pomManaged) (imports bool, why string) {
	if !en.maybeImport() {
		return en.isImport, ""
	}
	typ, _ := e.value(en.typ, nil)
	scope, _ := e.value(en.scope, nil)
	if why := worseReason(typ.why, scope.why); why != "" {
		return false, why
	}
	return typ.text == "pom" && scope.text == "import", ""
}

// mvnAsk is one question put to an effective model: which version
// dependencyManagement gives a coordinate.
type mvnAsk struct {
	rd *mvnReading
	// searched: an imported pom is searched once per question; within are
	// the ones the question is inside of now (one met again there imports
	// itself, which Maven refuses to build).
	searched, within map[*mvnEffective]bool
	// b is the build that asks: an imported pom is read with it.
	b *mvnBuild
	// gap is the worst reason a pom the question MET could not be obtained;
	// before the worst reason among the sources the question has come PAST
	// whose content is not known. An answer found with a before is not known
	// to be the answer, and is withheld with it.
	gap, before string
	// branched: the question is being asked one way of an uncertain import
	// (importEachWay), anywhere in the import tree below it; branchings
	// counts the uncertain imports asked each way, and steps the imports a
	// way has looked at (mvnWaySteps).
	branched   bool
	branchings int
	steps      int
	// scope is the <scope> of the entry the question ended at, as the model
	// that holds the entry values it, and scopeIs what is known of it
	// (entryScope). They ride beside the answer and decide nothing of it: a
	// question whose ways give one version and several scopes still has that
	// version (importEachWay).
	scope   string
	scopeIs mvnScopeState
	// held: the question ended at an entry of a pom that was read which
	// manages the coordinate in this model, whatever it can say of its
	// version: an entry that answered, one that writes no version or one
	// that nothing sets, or one whose version is a value that is not known.
	// No other entry is the dependency's then. Not set where what ended the
	// question may or may not be the dependency's entry (an entry keyed by
	// a value that is not known, one only a profile of unknown state holds).
	// A question asked each way of an uncertain import goes on with the
	// first way's (importEachWay): the tree of such an import is not read
	// whole, every entry of it stays, and nothing reads this there
	// (SettleMavenManaged).
	held bool
	// forScope: the question is put for the scope alone, by a dependency
	// that writes its version (managedScope). It asks no repository: it
	// follows an import only into a pom of the clone that is read from
	// files alone (pomTree.obtainUnasked), and it is over at the first
	// import it cannot follow (ended): that import is not known to it, and
	// nothing behind it gives a scope. It leaves nothing for the walk to
	// remember of an import, and what the walk remembers of one that led
	// nowhere says only that the question cannot follow it either
	// (askImports).
	forScope bool
	ended    bool
}

// mvnScopeState is what is known of the scope of the entry that manages a
// dependency.
type mvnScopeState uint8

const (
	// mvnScopeNone: no entry answered. The zero value.
	mvnScopeNone mvnScopeState = iota
	// mvnScopeKnown: the entry's scope is a value ("" when it writes none).
	mvnScopeKnown
	// mvnScopeUndecided: the entry's scope is written with a value that is
	// not known, that nothing sets, or that a profile whose state is not
	// known may change; or the entry is a fetched pom's, whose scope is not
	// kept.
	mvnScopeUndecided
)

// mvnManagedAnswer is the answer of one question (managedEntry).
type mvnManagedAnswer struct {
	// version, found, stop, hosts, gap and before are managedVersion's.
	version     string
	found, stop bool
	hosts       []string
	gap, before string
	// scope and scopeIs are the scope of the entry that answered, when one
	// did: found, or stop at an entry that manages the dependency and
	// cannot say at what version. It is what that entry gives a dependency
	// that writes no <scope>. scopeIs is mvnScopeNone when no entry
	// answered, or when what stopped the question is not known to be an
	// entry for the dependency (before is then not "").
	scope   string
	scopeIs mvnScopeState
	// held is the question's (mvnAsk.held): an entry that was read manages
	// the dependency in this model, and no other does.
	held bool
}

// mvnBranchings bounds the uncertain imports one question asks each way,
// and mvnWaySteps the imports one way may look at before it is given up
// (not known): a chain is pomChainLimit poms, and a way that looks at as
// many imports as pomChainLimit chains of pomChainLimit poms has left any
// pom a repository writes (review 23, H2: every nested BOM branched again,
// 2^depth, 205 s for one walk over 24 BOMs).
const (
	mvnBranchings = pomChainLimit
	mvnWaySteps   = pomChainLimit * pomChainLimit
)

func (q *mvnAsk) pass(reason, unknown string) {
	q.gap = worseReason(q.gap, reason)
	q.before = worseReason(q.before, unknown)
}

// managedVersion is PHASE 2, dependency management import and injection,
// for one dependency that writes no version: the version the effective
// model manages group:artifact of the kind at.
//
// The sources are asked in Maven's order (probes I3a to I3d, I5, I9 to I9d):
// the entries each pom of the chain writes, the nearest pom first and in a
// pom the first that means the coordinate; then, should the chain be missing
// its far end, nothing that is known; then the poms the chain imports, the
// nearest pom's first, in the order written, each read as its own effective
// model in the import role.
//
// found: a source that was read manages it at a version that is known. stop:
// a source that was read manages it and cannot say at what version; no later
// source is asked. gap and before are mvnAsk's: a version found with a
// before is NOT the version, and the caller withholds it with that reason
// (SR-5: only a source known not to manage the coordinate is passed in
// silence).
func (e *mvnEffective) managedVersion(rd *mvnReading, group, artifact string, kind pomDepKind) (version string, found, stop bool, hosts []string, gap, before string) {
	a := e.managedEntry(rd, group, artifact, kind)
	return a.version, a.found, a.stop, a.hosts, a.gap, a.before
}

// managedEntry is managedVersion's question with the whole answer: the
// version, and the scope of the entry that gave it. Maven injects one
// managed entry into a dependency, whole: its version where the dependency
// writes none, and its scope where the dependency writes none (Maven
// 3.10.3: a dependency with its own version and no <scope>, managed at
// test, is "[test]" in the build's log; one that writes <scope/> stays
// "[compile]"). So the one question answers for both, and a dependency
// that writes a version asks it for the scope alone (valueRowsWith).
func (e *mvnEffective) managedEntry(rd *mvnReading, group, artifact string, kind pomDepKind) mvnManagedAnswer {
	return e.answer(&mvnAsk{rd: rd, b: e.b, searched: map[*mvnEffective]bool{}, gap: e.tailGap}, group, artifact, kind)
}

// managedScope is managedEntry's question put for the scope alone, by a
// dependency that writes its version. It asks no package repository for
// anything (mvnAsk.forScope): a dependency that writes no version has
// always asked for its managing entry, and with it for the parents and
// BOMs that question needs, but one that writes its version asked for
// nothing before scopes were read, and reading a scope must change
// neither which coordinates an analysis asks for nor when. (It did: a pom
// whose dependencies all write their versions had its imported BOMs asked
// for while it was read, ahead of the parents later poms need for their
// versions, and a walk that reached its limit of coordinates then left a
// parent unasked and a version withheld.)
//
// So the scope is given only where the entry is found in files of the
// clone with no pom before it that would have to be asked for. An import
// that is not followed is not known, and nothing behind it gives a scope.
func (e *mvnEffective) managedScope(rd *mvnReading, group, artifact string, kind pomDepKind) mvnManagedAnswer {
	return e.answer(&mvnAsk{rd: rd, b: e.b, searched: map[*mvnEffective]bool{}, gap: e.tailGap, forScope: true}, group, artifact, kind)
}

func (e *mvnEffective) answer(q *mvnAsk, group, artifact string, kind pomDepKind) mvnManagedAnswer {
	version, found, hosts, stop := e.ask(q, group, artifact, kind, 0)
	return mvnManagedAnswer{version: version, found: found, stop: stop, hosts: hosts, gap: q.gap, before: q.before,
		scope: q.scope, scopeIs: q.scopeIs, held: q.held}
}

// entryScope is the scope the entry at place j of layer l gives, in this
// model: the entry's own <scope>, interpolated as its version is. It is not
// decided when it is written with a value that is not known or that nothing
// sets (Maven refuses such a build: "Invalid Collect Request"), or when a
// profile whose state is not known would put an entry of another scope in
// its place. Nor is the scope of an entry of a fetched pom decided: the
// stored copy of a fetched pom does not keep the scope of an entry
// (pomManaged.scope), and Maven gives the dependency whatever that entry
// writes (Maven 3.10.3, a parent fetched from a repository that manages
// the dependency at test, at system: "[test]", "[system]").
func (e *mvnEffective) entryScope(l *mvnInjected, j int) (string, mvnScopeState) {
	if strings.HasPrefix(l.raw.path, "remote:") {
		return "", mvnScopeUndecided
	}
	v, _ := e.value(l.entry(j).scope, nil)
	if v.why != "" || strings.Contains(v.text, "${") {
		return "", mvnScopeUndecided
	}
	for _, alt := range l.entryAlts[j] {
		if av, _ := e.value(alt.scope, nil); av.why != "" || av.text != v.text {
			return "", mvnScopeUndecided
		}
	}
	return v.text, mvnScopeKnown
}

func (e *mvnEffective) ask(q *mvnAsk, group, artifact string, kind pomDepKind, depth int) (version string, found bool, hosts []string, stop bool) {
	key := kind.key(group, artifact)
	jar := kind == (pomDepKind{})
	notKnown := func(why string) (string, bool, []string, bool) {
		q.pass(why, why)
		return "", false, nil, true
	}
	for _, l := range e.layers {
		idx := l.index()
		best, has, unknown := 0, false, ""
		earlier := func(j int, ok bool, why string) {
			if ok && (!has || j < best) {
				best, has = j, true
			}
			unknown = worseReason(unknown, why)
		}
		if jar {
			best, has = idx.plainAt(key)
		} else {
			best, has = idx.typedAt(key)
		}
		if jar && len(idx.dynamic) > 0 {
			if strings.Contains(group, ":") || strings.Contains(artifact, ":") {
				earlier(e.firstRef(q.rd, l, idx.dynamic, mvnListAt{e, l, '*', ""}, key))
			} else {
				earlier(e.firstRef(q.rd, l, idx.dynByArtifact[artifact], mvnListAt{e, l, 'a', artifact}, key))
				earlier(e.firstRef(q.rd, l, idx.dynByGroup[group], mvnListAt{e, l, 'g', group}, key))
				earlier(e.firstRef(q.rd, l, idx.dynBoth, mvnListAt{e, l, 'b', ""}, key))
			}
		}
		if len(idx.typedDynamic) > 0 {
			earlier(e.firstRef(q.rd, l, idx.typedDynamic, mvnListAt{e, l, 't', ""}, key))
		}
		if unknown != "" {
			// An entry of this pom is keyed by a value that is not known: it
			// may be the one that manages the coordinate.
			return notKnown(unknown)
		}
		if !has {
			continue
		}
		if l.entryMaybe[best] {
			// Only a profile whose state is not known holds the entry.
			return notKnown(model.VersionReasonProfileNotDetermined)
		}
		v, _ := e.value(l.entry(best).version, nil)
		if v.why != "" {
			// The entry manages it, at a version that is not known (Maven
			// 3.10.3, an entry at ${env.X} in the module and one at 4 in
			// its parent: "g:m:jar:5" with X set to 5, and the pom refused
			// with X not set; never the parent's 4).
			q.held = true
			return notKnown(v.why)
		}
		for _, alt := range l.entryAlts[best] {
			// What such a profile would put in its place: the same version
			// either way is a version.
			if av, _ := e.value(alt.version, nil); av.why != "" || av.text != v.text || alt.importish() != l.entry(best).importish() {
				return notKnown(model.VersionReasonProfileNotDetermined)
			}
		}
		// This entry manages it: its scope with its version. One that
		// cannot say at what version (it writes none, or one that nothing
		// sets) manages the artifact all the same, and gives its scope to a
		// dependency that writes a version of its own (Maven 3.10.3, an
		// entry of scope test with no <version>, or with <version>${nope}:
		// "s1:lib:jar:1.0 [test]").
		q.scope, q.scopeIs = e.entryScope(l, best)
		q.held = true
		if v.resolved() {
			return v.text, true, nil, false
		}
		return v.text, false, nil, true
	}
	// No pom of the chain that was read manages it. One that could not be
	// obtained may, and it comes before every import.
	q.before = worseReason(q.before, e.tailUnknown)
	if depth >= pomChainLimit {
		for _, l := range e.layers {
			if l.index().count() > 0 {
				q.pass(model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound)
				break
			}
		}
		return "", false, nil, false
	}
	return e.importsFrom(q, 0, 0, group, artifact, kind, depth, nil)
}

// importsFrom asks the imports of the layers from layer li's k-th on, in
// order. fix and branched are askImports's, for layer li.
func (e *mvnEffective) importsFrom(q *mvnAsk, li, k int, group, artifact string, kind pomDepKind, depth int, fix map[int]*pomManaged) (string, bool, []string, bool) {
	for ; li < len(e.layers); li, k, fix = li+1, 0, nil {
		v, ok, via, stop, done := e.askImports(q, li, e.layers[li], group, artifact, kind, depth, k, fix)
		if ok || stop || done {
			return v, ok, via, stop
		}
	}
	return "", false, nil, false
}

// shadowedLayer reports a layer one of whose imports has the merge key of
// an entry of a nearer layer; worked out once per layer.
func (e *mvnEffective) shadowedLayer(li int) bool {
	if li == 0 {
		return false
	}
	if e.shadowed == nil {
		e.shadowed = make([]int8, len(e.layers))
	}
	if e.shadowed[li] == 0 {
		e.shadowed[li] = 1
		l := e.layers[li]
		im := l.index()
		for n := 0; n < im.count() && e.shadowed[li] == 1; n++ {
			key := l.entry(im.pos(n)).mergeKey()
			for _, near := range e.layers[:li] {
				if near.hasKey(key) != mvnOff {
					e.shadowed[li] = 2
				}
			}
		}
	}
	return e.shadowed[li] == 2
}

// hasKey is whether this pom, its profiles in, has an entry of the merge
// key: mvnUnknown when only a profile whose state is not known holds it.
func (in *mvnInjected) hasKey(key string) mvnTri {
	var j int
	var ok bool
	if in.mv != nil {
		j, ok = in.mv.place(key)
	} else {
		j, ok = in.raw.mergePlaces()[key]
	}
	switch {
	case !ok:
		return mvnOff
	case in.entryMaybe[j]:
		return mvnUnknown
	}
	return mvnOn
}

// askImports asks the poms that layer l imports, in order.
//
// An import that leads nowhere is remembered so that a pom with many of
// them costs a question nothing after the first: for every question of the
// walk when its coordinates are written out and no pom of the clone has
// them (on the pom's index: pomIndex.dead, compacted into live), for this
// file's questions when its coordinates depend on the model asking
// (mvnImportCoordinates.dead). A question takes the reason of every import
// it passes that leads nowhere, and of none it does not reach.
//
// An import that a profile whose state is not known adds, or puts another
// entry in the place of, is asked each way (fix: the entry at a place, nil
// for none), from there through every later import of the chain; the
// answer is the answer when every way gives it, and done is then true
// (review 21, F6: case zc18). Inside one way (branched) another such import
// is not asked each way again: not known.
func (e *mvnEffective) askImports(q *mvnAsk, li int, l *mvnInjected, group, artifact string, kind pomDepKind, depth, from int, fix map[int]*pomManaged) (version string, found bool, hosts []string, stop, done bool) {
	idx := l.index().pomImports
	idx.compact()
	idx.inUse++
	defer func() { idx.inUse-- }()
	pass := func(reason, unknown string) {
		// "Not found" from the repositories that were asked is not the
		// answer of every repository while the build declares one that is
		// never asked.
		if unknown == "" && reason != "" && e.tree.remote != nil && e.unasked() {
			unknown = model.VersionReasonInheritedNotFound
		}
		if q.forScope && reason != "" {
			// An import the question for a scope cannot follow: one it
			// tried, or one the walk remembers as leading nowhere for a
			// question that asked (no pom of the clone has its
			// coordinates, so this question cannot follow it either). That
			// the repositories have no such pom is their answer to THAT
			// question, and a question for a scope asks none: to it the
			// import is not known, and the question is over, with no
			// entry. Nothing behind the import gives a scope, and what the
			// row is given does not turn on which question was put first.
			q.ended = true
		}
		q.pass(reason, unknown)
	}
	// The pom's compacted list carries the reasons of the dead imports it
	// leaves out; where a nearer pom takes the place of one of them, every
	// import is walked instead, each where it stands (shadowedLayer).
	liveLen, liveAt, gapAt := idx.liveLen, idx.liveAt, idx.gapAt
	walkAll := e.shadowedLayer(li)
	if walkAll {
		liveLen = idx.count
		liveAt = func(k int) int { return k }
		gapAt = func(int) (string, string) { return "", "" }
	}
	maybePassed := l.importMaybeAt < 0 || (from > 0 && idx.pos(liveAt(from-1)) > l.importMaybeAt)
	for k := from; k < liveLen(); k++ {
		if q.forScope {
			// Over at the first import it cannot follow, and that is true
			// of an import the walk remembers as leading nowhere too: such
			// a one is left out of the list walked here, and its reason
			// stands before the next import (gapAt). Without this end a pom
			// whose dependencies all write their versions, under imports
			// no pom of the clone has, looks at every import for every
			// dependency, since the question leaves nothing to remember
			// (2,000 dependencies under 2,000 imports: four million steps;
			// with it, one a dependency).
			pass(gapAt(k))
			if q.ended {
				return "", false, nil, false, true
			}
		}
		n := liveAt(k)
		e.tree.importSteps++
		if q.branched {
			if q.steps++; q.steps > mvnWaySteps {
				return "", false, nil, false, true // this way is given up (importEachWay)
			}
		}
		if !maybePassed && idx.pos(n) > l.importMaybeAt {
			// An import a profile whose state is not known may put here.
			maybePassed = true
			q.pass(model.VersionReasonProfileNotDetermined, model.VersionReasonProfileNotDetermined)
		}
		// Maven merges the dependencyManagement of a pom and its parents by
		// group, artifact, type and classifier before it imports: an entry
		// of that key in a nearer pom, of any scope, takes the place of this
		// import (probes F5 of batch 18; cases zc07, zc09, zc16, zd05 of
		// review 21).
		f, fixed := fix[idx.pos(n)]
		shadowed := mvnOff
		if walkAll && !fixed {
			key := l.entry(idx.pos(n)).mergeKey()
			for _, near := range e.layers[:li] {
				switch near.hasKey(key) {
				case mvnOn:
					shadowed = mvnOn
				case mvnUnknown:
					if shadowed == mvnOff {
						shadowed = mvnUnknown
					}
				}
			}
		}
		if shadowed == mvnOn {
			continue
		}
		if shadowed == mvnUnknown {
			// Only a profile whose state is not known holds the nearer
			// entry: asked with the import and without it (review 23, M3).
			// Every way the place itself may be is asked too: what another
			// profile of unknown state puts there (review 24, F1: case k01).
			own := l.entry(idx.pos(n))
			given := []*pomManaged{nil, &own}
			for _, alt := range l.entryAlts[idx.pos(n)] {
				if alt.importish() {
					a := alt
					given = append(given, &a)
				} else {
					given = append(given, nil)
				}
			}
			if v, ok, via, st, same := e.importEachWay(q, li, l, group, artifact, kind, depth, k, idx.pos(n), given); same {
				return v, ok, via, st, true
			}
			q.pass(model.VersionReasonProfileNotDetermined, model.VersionReasonProfileNotDetermined)
			continue
		}
		if dead, reason, unknown := idx.deadOf(n); dead {
			pass(reason, unknown)
			continue
		}
		at := idx.pos(n)
		if !fixed && (l.entryMaybe[at] || len(l.entryAlts[at]) > 0) {
			if v, ok, via, st, same := e.importEachWay(q, li, l, group, artifact, kind, depth, k, at, nil); same {
				return v, ok, via, st, true
			}
			// What it gives is not known, here in the order.
			q.pass(model.VersionReasonProfileNotDetermined, model.VersionReasonProfileNotDetermined)
			continue
		}
		if fixed && f == nil {
			continue // not an import this way
		}
		plain := idx.key(n) != ""
		en := l.entry(at)
		if fixed {
			en = *f
			plain = en.importKey() != ""
		}
		switch imports, why := e.importIs(en); {
		case why != "":
			// Whether it is an import is not known: what comes after it is
			// not known to be the answer (never a later import's version
			// where Maven may take this one's).
			q.pass(why, why)
			continue
		case !imports:
			continue // an entry of the list in this model, asked above (ask)
		}
		bg, ba, bv := en.group, en.artifact, en.version
		var c *mvnImportCoordinates
		if fixed && !plain {
			parts := [3]string{}
			why := ""
			for i, s := range []string{en.group, en.artifact, en.version} {
				v, _ := e.value(s, nil)
				parts[i], why = v.text, worseReason(why, v.why)
			}
			if why != "" {
				q.pass(why, why)
				continue
			}
			bg, ba, bv = parts[0], parts[1], parts[2]
		} else if !plain {
			c = e.importAt(q.rd, l, n)
			if c.dead {
				pass(c.reason, c.unknown)
				continue
			}
			if c.why != "" {
				q.pass(c.why, c.why)
				continue
			}
			bg, ba, bv = c.group, c.artifact, c.version
		}
		// The asker's own verdict on a repository that is never asked is NOT
		// handed to the lookup: what is remembered of an import that led
		// nowhere holds for every pom that inherits it (pass applies the
		// verdict as the reason is taken).
		var bom *pomModel
		var reason, unknown string
		if q.forScope {
			bom, reason, unknown = e.tree.obtainUnasked(bg, ba, bv, pomAsker{from: l.raw.path, reading: e.chain[0].path})
		} else {
			bom, reason, unknown = e.tree.obtain(bg, ba, bv,
				pomAsker{from: l.raw.path, reading: e.chain[0].path, declared: e.declared})
		}
		if bom == nil {
			pass(reason, unknown)
			switch {
			case q.forScope:
				// Not followed, which says nothing of what a repository
				// has: nothing is remembered of it, for the questions that
				// ask.
			case fixed:
				// Another way's import: nothing is remembered of it.
			case plain && !e.tree.inClone(bg, ba, bv):
				idx.markDead(n, reason, unknown)
			case plain:
				// A pom of the clone has the coordinates, in some build:
				// whether it is a candidate depends on the pom being read.
			case q.rd != nil:
				c.dead, c.reason, c.unknown = true, reason, unknown
			}
			continue
		}
		be := e.tree.effective(bom, e.importRole(), q.b)
		if be == nil {
			// Not read for this build (mvnImportContexts): not known.
			q.pass(model.VersionReasonInheritedLookupFailed, model.VersionReasonInheritedLookupFailed)
			continue
		}
		if q.searched[be] {
			if q.within[be] {
				q.pass(model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound)
			}
			continue
		}
		q.searched[be] = true
		q.gap = worseReason(q.gap, be.tailGap)
		if q.within == nil {
			q.within = map[*mvnEffective]bool{}
		}
		q.within[be] = true
		v, ok, via, stop := be.ask(q, group, artifact, kind, depth+1)
		delete(q.within, be)
		if ok || stop {
			pass(gapAt(k))
			if !ok {
				return v, false, nil, true, false
			}
			return v, true, mergeHosts(chainHosts(be.chain), via), false, false
		}
	}
	if !maybePassed {
		q.pass(model.VersionReasonProfileNotDetermined, model.VersionReasonProfileNotDetermined)
	}
	pass(gapAt(liveLen()))
	return "", false, nil, false, false
}

// importEachWay asks the imports of layer l from the k-th on, once for each
// way the entry at place at may be (the pom's own, absent when only a
// profile whose state is not known holds it, and each such profile's
// entry: an import, or none when it makes the place no import). same is
// false when the ways do not all give one answer, or one of them meets
// another such place.
func (e *mvnEffective) importEachWay(q *mvnAsk, li int, l *mvnInjected, group, artifact string, kind pomDepKind, depth, k, at int, given []*pomManaged) (version string, found bool, hosts []string, stop, same bool) {
	if q.branched || q.branchings >= mvnBranchings {
		// Asked each way once in a question, wherever in the tree of
		// imports, and no more than mvnBranchings times in all.
		return "", false, nil, false, false
	}
	q.branchings++
	ways := given
	if ways == nil && l.entryMaybe[at] {
		ways = append(ways, nil)
	}
	own := l.entry(at)
	if given == nil {
		ways = append(ways, &own)
	}
	for _, alt := range l.entryAlts[at] {
		if given != nil {
			break
		}
		if alt.importish() {
			a := alt
			ways = append(ways, &a)
		} else {
			ways = append(ways, nil)
		}
	}
	type outcome struct {
		version     string
		found, stop bool
		hosts       []string
		q           mvnAsk
	}
	var first *outcome
	// The steps of all the ways together are bounded by mvnWaySteps (review
	// 26, F-3: one way per profile touching the place, each up to the
	// bound, took 315 s for one walk).
	steps := 0
	// scopeSame: every way ended at an entry of one scope. It is no part of
	// the answer being the same: ways that give one version and two scopes
	// give that version, and a scope that is not decided.
	scopeSame := true
	for _, way := range ways {
		w := *q
		w.branched, w.steps = true, steps
		w.searched, w.within = map[*mvnEffective]bool{}, map[*mvnEffective]bool{}
		for be := range q.searched {
			w.searched[be] = true
		}
		for be := range q.within {
			w.within[be] = true
		}
		v, ok, via, st := e.importsFrom(&w, li, k, group, artifact, kind, depth, map[int]*pomManaged{at: way})
		if steps = w.steps; steps > mvnWaySteps {
			return "", false, nil, false, false
		}
		got := outcome{v, ok, st, via, w}
		if first == nil {
			first = &got
			continue
		}
		if got.version != first.version || got.found != first.found || got.stop != first.stop || w.gap != first.q.gap || w.before != first.q.before {
			return "", false, nil, false, false
		}
		if w.scope != first.q.scope || w.scopeIs != first.q.scopeIs {
			scopeSame = false
		}
	}
	// The question goes on as the first way left it, branched no more than
	// it was before.
	first.q.branched, first.q.steps = q.branched, q.steps
	*q = first.q
	if !scopeSame {
		q.scope, q.scopeIs = "", mvnScopeUndecided
	}
	return first.version, first.found, first.hosts, first.stop, true
}

// importRole is the role a pom this model imports is read in.
func (e *mvnEffective) importRole() mvnRole {
	if e.role == mvnRoleGradle {
		return mvnRoleGradle
	}
	return mvnRoleImport
}

// buildOfPom is the context of the build the pom m is part of: the build
// started in the directory of its root pom, or, when the maven.config of a
// directory names that root pom with -f, the build started there (probes X2e
// to X2h: the .mvn that applies is the start directory's, and the one beside
// the pom that -f names is not read).
//
// A MODULE's own .mvn is not read: Maven started at the root of a build
// does not read it (probes M1a, M1e), and the build that is read is the one
// started there. A module that has a .mvn of its own, built by starting
// Maven IN that module, may resolve other versions; the reader does not
// answer for that build.
func (t *pomTree) buildOfPom(m *pomModel) *mvnBuild {
	if strings.HasPrefix(m.path, "remote:") || m.path == "" {
		return t.builds.at(t.root)
	}
	roots := append(append([]string(nil), t.rootPomsOf(m.path)...), t.possibleRootsOf(m.path)...)
	if t.rootsPast[filepath.Clean(m.path)] {
		return t.builds.pastRoots()
	}
	first := t.buildOfRoot(roots[0])
	if len(roots) == 1 {
		return first
	}
	// Builds started at different roots build this pom: one of them is
	// read when they answer alike (case b73 of r4-15a); otherwise what they
	// disagree on is not known (mvnBuilds.merged).
	list := []*mvnBuild{first}
	alike := true
	for _, r := range roots[1:] {
		b := t.buildOfRoot(r)
		list = append(list, b)
		alike = alike && b.sig == first.sig
	}
	if alike {
		return first
	}
	return t.builds.merged(list, m.path)
}

// buildOfRoot is the context of the build started at the root pom root.
func (t *pomTree) buildOfRoot(root string) *mvnBuild {
	if t.fileBuilds == nil {
		t.fileBuilds = map[string][]*mvnBuild{}
		dirs := append([]string(nil), t.mvnDirs...)
		sort.Strings(dirs)
		for _, dir := range dirs {
			b := t.builds.at(dir)
			for _, f := range b.altFile {
				t.fileBuilds[f] = append(t.fileBuilds[f], b)
			}
		}
	}
	if named := t.fileBuilds[root]; len(named) > 0 {
		return named[0]
	}
	return t.builds.at(filepath.Dir(root))
}

// rootPomsOf are the root poms of the builds the pom at path is part of:
// the poms of its build (the poms joined by <modules> entries) that no pom
// lists as a module and from which <modules> entries lead to it, nearest
// the clone's root first (mvnRootBefore). A build with none (its modules
// list each other round) is read pom by pom, each as started in its own
// directory; a pom no root leads to is read from the first root.
func (t *pomTree) rootPomsOf(path string) []string {
	path = filepath.Clean(path)
	t.indexRoots()
	if roots, ok := t.buildRoots[path]; ok {
		return roots
	}
	return []string{path}
}

// mvnRootContexts bounds the contexts indexRoots keeps for one pom, and
// mvnRootEntries the pairs of a pom and a context it keeps for the walk:
// a pom is read with its roots' contexts merged (mvnBuilds.merged) however
// many there are up to the first, and by root while they are fewer than
// mvnImportContexts (readsByRoot). The bounds keep what is held for a
// clone of many tops reaching many poms from growing with their product
// (review 26, F-8; review 27, H-2: 1,024 tops each reaching 13,200 poms
// held 2.4 GB); past them the pom's command line is not known (rootsPast).
// pomChainLimit builds of pomChainLimit contexts each make the first; a
// reactor of pomChainLimit squared poms, each in that many contexts, the
// second.
const (
	mvnRootContexts = pomChainLimit * pomChainLimit
	mvnRootEntries  = mvnRootContexts * pomChainLimit * pomChainLimit
)

// mvnRootEntry is one root of a pom: the context (an index into
// pomTree.rootCtx), the root (an index into the roots indexRoots walks),
// and whether the root reaches the pom only through a profile whose state
// is not known.
type mvnRootEntry struct {
	ctx, top int32
	maybe    bool
}

// mvnModules are the modules of one aggregator as indexRoots follows them,
// by pom index: the plain ones (its own <modules>, the same for every
// context: worked out once a pom, review 29, F-1) and those its profiles
// add, for sure (an on profile) and maybe (a profile whose state is not
// known). A profile module whose string the merged list already holds adds
// nothing: Maven merges a profile into the model without the strings it
// already has (review 29, F-3: x06), and a plain list keeps every entry it
// has, so a string listed twice there is two arrivals.
type mvnModules struct {
	plain, sure, maybe []int32
}

// mvnProfileModule is one module entry of a profile, resolved once (it
// does not depend on the context: review 30, L-3): the string as written,
// the pom it names, and whether that pom is one of the clone that can be
// read.
type mvnProfileModule struct {
	mod string
	pi  int32
	ok  bool
}

// mvnRootWalk is what the walk of a root left after the tops found: the
// poms it reaches (each with whether only maybe), or that Maven refuses to
// start there.
type mvnRootWalk struct {
	ctx     int32
	refused bool
	reach   []int32
	maybe   []bool
}

// indexRoots works out, once, the roots of every pom: each pom no pom
// lists as a module (a top) is started from, and the <modules> entries are
// followed down as the build started there reads them, each aggregator's
// profiles decided in THAT build's context (review 26, F-4). A pom reached
// for sure is the root's; one reached only through a profile whose state is
// not known has it as a possible root (possibleRootsOf).
//
// The reach of a root is walked twice (review 29, F-4: the result must not
// depend on the order modules are listed in): over the sure edges first,
// which gives the sure reach, and then over every edge, for the poms
// reached maybe. A second sure arrival at a pom, while it is open (an
// aggregation cycle, review 27, M-1) or after (the pom, or one with its
// coordinates, is in the reactor twice, review 29, F-3: Maven refuses
// with "is duplicated in the reactor"), makes the root one Maven refuses
// to start: it gives no pom an answer. The coordinates are the ones the
// build started at the root gives (review 30, H-1 and M-1): a part written
// as a property is worked out in that build's context, and a part that
// context does not give (or that a parent the chain did not find may set)
// can be any value: when another pom the root reaches has the same known
// parts, the question is open and every pom the root reaches is reached
// maybe, never refused on a guess (review 32, M-alpha). A cycle found only
// over every edge makes every pom the root reaches a maybe; a second
// arrival through a profile whose state is not known is not counted (Maven
// builds it, or the build is refused and has no answer).
//
// After the tops, every pom no top reaches for sure is walked as a root in
// its own directory's context (review 29, F-2: a pom listed only in an
// aggregator's own context, or only by a pom no root builds, is built
// started at itself). Which of those walks are roots depends on what they
// reach, never on the names of the directories (review 30, M-2): taken in
// the order of what reaches what (the walks that reach each other for sure
// together), a walk is a root unless a root outside its group reaches its
// pom for sure. A ring of poms that reach each other for sure is a group
// of roots each (review 30, L-1: they disagree, and are withheld). The
// walks after the tops are bounded together by mvnRootEntries visits;
// past that, no pom of the clone has its command line known (rootsPast).
// A pom still without a sure root is its own root, read without a reach
// (review 27, H-1). One root is kept for each context of a pom.
func (t *pomTree) indexRoots() {
	t.indexTree()
	if t.buildRoots != nil {
		return
	}
	t.buildRoots, t.maybeRoots, t.rootsPast = map[string][]string{}, map[string][]string{}, map[string]bool{}
	poms := make([]string, 0, len(t.buildOf))
	for p := range t.buildOf {
		poms = append(poms, p)
	}
	sort.Slice(poms, func(i, j int) bool { return mvnRootBefore(poms[i], poms[j]) })
	pomIndex := make(map[string]int32, len(poms))
	for i, p := range poms {
		pomIndex[p] = int32(i)
	}
	// The coordinates, as Maven compares them for "is duplicated in the
	// reactor": group, artifact and version, each the pom's own or its
	// parent element's. A part written as it is is the same in every
	// context; one that rests on a property is worked out in the context of
	// each root that reaches the pom, and only for a pom that can be the
	// same project as another of the clone at all (comparable: no part
	// written as it is differs from that other's; review 32, H-alpha and
	// M-alpha). A pom with a part it does not give is not compared (Maven
	// refuses such a pom for its own reason).
	type coordParts struct {
		parts [3]string
		// known: the parts known, a bit each (group 1, artifact 2,
		// version 4).
		known uint8
	}
	raw := make([]coordParts, len(poms))
	comparable := make([]bool, len(poms))
	complete := make([]bool, len(poms))
	for i, p := range poms {
		m := t.model(p)
		if m == nil {
			continue
		}
		group, version := m.group, m.version
		if m.parent != nil {
			if group == "" {
				group = m.parent.group
			}
			if version == "" {
				version = m.parent.version
			}
		}
		raw[i].parts = [3]string{group, m.artifact, version}
		complete[i] = group != "" && m.artifact != "" && version != ""
		for k, part := range raw[i].parts {
			if !strings.Contains(part, "${") {
				raw[i].known |= 1 << k
			}
		}
	}
	// comparableIndex counts the poms by which of their parts are known,
	// and by the values of each subset of those.
	coordKey := func(c coordParts, sub uint8) string {
		var b strings.Builder
		for k := 0; k < 3; k++ {
			if sub&(1<<k) != 0 {
				b.WriteString(c.parts[k])
			}
			b.WriteByte(0)
		}
		return b.String()
	}
	matching := func(index map[[2]uint8]map[string]int, c coordParts) int {
		n := 0
		for mask := uint8(0); mask < 8; mask++ {
			sub := c.known & mask
			n += index[[2]uint8{mask, sub}][coordKey(c, sub)]
		}
		return n
	}
	indexCoord := func(index map[[2]uint8]map[string]int, c coordParts) {
		for sub := uint8(0); sub < 8; sub++ {
			if sub&^c.known != 0 {
				continue
			}
			k := [2]uint8{c.known, sub}
			if index[k] == nil {
				index[k] = map[string]int{}
			}
			index[k][coordKey(c, sub)]++
		}
	}
	all := map[[2]uint8]map[string]int{}
	for i := range poms {
		if complete[i] {
			indexCoord(all, raw[i])
		}
	}
	for i := range poms {
		// Itself is one of those it matches.
		comparable[i] = complete[i] && matching(all, raw[i]) > 1
	}
	// inContext are the parts of a comparable pom whose parts rest on a
	// property, in each context, worked out once a pom and context. They
	// are bounded by mvnRootEntries twice: the pairs kept, and the profiles
	// the chains decide for them (layerWork); past either, the parts that
	// rest on a property are not known.
	inContext := map[uint64]coordParts{}
	workFrom := t.layerWork
	coordOf := func(pi, ci int32, ctx *mvnBuild) coordParts {
		c := raw[pi]
		if c.known == 7 {
			return c
		}
		key := uint64(uint32(pi))<<32 | uint64(uint32(ci))
		if got, done := inContext[key]; done {
			return got
		}
		if len(inContext) >= mvnRootEntries || t.layerWork-workFrom >= mvnRootEntries {
			return c
		}
		t.coordsWorked++
		e := t.newEffective(t.model(poms[pi]), mvnRoleBuild, ctx)
		for k, s := range []string{e.group, e.artifact, e.version} {
			if c.known&(1<<k) != 0 {
				continue
			}
			v, _ := e.value(s, nil)
			// A part a missing parent may set is not known (review 32,
			// L-beta): what the chain found does not hold the whole model.
			// Every property part of such a pom is, even one the command
			// line or the pom itself sets (review 35, H1: the coordinator's
			// decision; narrowing it stored wrong versions).
			if v.why == "" && e.tailGap == "" && e.tailUnknown == "" {
				c.parts[k], c.known = v.text, c.known|1<<k
			}
		}
		inContext[key] = c
		return c
	}
	ctxOf := map[string]int32{}
	entries := make([][]mvnRootEntry, len(poms))
	hasSure := make([]bool, len(poms))
	// at finds a pom's entry for a context, to keep one a context (a
	// context that reaches it for sure and through a profile counts once:
	// review 27, I-1).
	at := map[uint64]int32{}
	total := 0
	mark := func(pi int32, ctx, root int32, maybe bool) {
		if !maybe {
			hasSure[pi] = true
		}
		key := uint64(uint32(pi))<<32 | uint64(uint32(ctx))
		if k, had := at[key]; had {
			if !maybe {
				entries[pi][k].maybe = false
			}
			return
		}
		// The bound counts contexts, each one a part a pom is read in
		// (valueRowsByRoot reads the pom once for each; until whole-chunk
		// review 5, R5-M2, it held every part's rows at once). Whole-chunk
		// review 3 (M3-1) counted readings instead, so that tops with no
		// .mvn, each its own context by its start alone, stayed under it;
		// review 4 (M4-1) found that bound the parts only by mvnRootEntries:
		// 16,384 such tops over a pom of 1,000 dependencies held 6.4 GB.
		// Reverted: such a pom past mvnRootContexts tops is withheld (where
		// Maven gives a value: a known over-withholding), never read per
		// part beyond the bound.
		if len(entries[pi]) >= mvnRootContexts || total >= mvnRootEntries {
			t.rootsPast[poms[pi]] = true
			return
		}
		at[key] = int32(len(entries[pi]))
		entries[pi] = append(entries[pi], mvnRootEntry{ctx, root, maybe})
		total++
	}
	// The modules of each pom: the plain ones and each profile's, resolved
	// once, and what its profiles add once for each way the profiles that
	// list modules come out. What the profiles add is counted against
	// mvnRootEntries; past it, it is worked out again at each visit (from
	// the entries resolved once) and not kept.
	type addedKey struct {
		pi     int32
		states string
	}
	type added struct{ sure, maybe []int32 }
	plainOf := make([][]int32, len(poms))
	plainDone := make([]bool, len(poms))
	listing := make([][]int, len(poms))
	profileMods := make([][][]mvnProfileModule, len(poms))
	addedOf := map[addedKey]added{}
	kept := 0
	target := func(m *pomModel, mod string) (int32, bool) {
		p := modulePom(m.path, mod)
		i, ok := pomIndex[p]
		return i, ok && t.model(p) != nil
	}
	modulesIn := func(pi int32, ctx *mvnBuild) mvnModules {
		m := t.model(poms[pi])
		if m == nil || strings.HasPrefix(m.path, "remote:") {
			return mvnModules{}
		}
		if !plainDone[pi] {
			plainDone[pi] = true
			for _, mod := range m.modules {
				if j, ok := target(m, mod); ok {
					plainOf[pi] = append(plainOf[pi], j)
				}
			}
			t.rootModules += len(plainOf[pi])
			var inPlain map[string]bool
			for i, prof := range m.profiles {
				if len(prof.modules) == 0 {
					continue
				}
				if inPlain == nil {
					inPlain = make(map[string]bool, len(m.modules))
					for _, mod := range m.modules {
						inPlain[mod] = true
					}
				}
				var list []mvnProfileModule
				for _, mod := range prof.modules {
					if !inPlain[mod] {
						j, ok := target(m, mod)
						list = append(list, mvnProfileModule{mod, j, ok})
					}
				}
				listing[pi] = append(listing[pi], i)
				profileMods[pi] = append(profileMods[pi], list)
				t.rootModules += len(list)
			}
		}
		mods := mvnModules{plain: plainOf[pi]}
		if len(listing[pi]) == 0 {
			return mods
		}
		states := t.profileStates(ctx, m, mvnRoleBuild, filepath.Dir(m.path))
		key := make([]byte, len(listing[pi]))
		for k, i := range listing[pi] {
			key[k] = byte(states[i])
		}
		ak := addedKey{pi, string(key)}
		if a, done := addedOf[ak]; done {
			mods.sure, mods.maybe = a.sure, a.maybe
			return mods
		}
		var a added
		merged := map[string]bool{}
		for k, i := range listing[pi] {
			if states[i] != mvnOn {
				continue
			}
			list := profileMods[pi][k]
			var add []string
			for _, pm := range list {
				if !merged[pm.mod] {
					add = append(add, pm.mod)
					if pm.ok {
						a.sure = append(a.sure, pm.pi)
					}
				}
			}
			for _, mod := range add {
				merged[mod] = true
			}
		}
		maybeSeen := map[int32]bool{}
		for k, i := range listing[pi] {
			if states[i] != mvnUnknown {
				continue
			}
			for _, pm := range profileMods[pi][k] {
				if pm.ok && !merged[pm.mod] && !maybeSeen[pm.pi] {
					maybeSeen[pm.pi] = true
					a.maybe = append(a.maybe, pm.pi)
				}
			}
		}
		if kept+len(a.sure)+len(a.maybe) < mvnRootEntries {
			kept += len(a.sure) + len(a.maybe) + 1
			t.rootModules += len(a.sure) + len(a.maybe)
			addedOf[ak] = a
		}
		mods.sure, mods.maybe = a.sure, a.maybe
		return mods
	}
	t.rootCtx = nil
	// The walk of one root: the state of each pom over the sure edges
	// (sureState) and over every edge (anyState), 1 open, 2 done; the
	// modules of the poms met, for the root context; the coordinates met.
	sureState := make([]int8, len(poms))
	anyState := make([]int8, len(poms))
	cur := make([]mvnModules, len(poms))
	curDone := make([]bool, len(poms))
	var sureList, anyList, curList []int32
	var met []coordParts
	visits := 0
	contextOf := func(root string) (int32, *mvnBuild) {
		ctx := t.buildOfRoot(root)
		ci, known := ctxOf[ctx.sig]
		if !known {
			ci = int32(len(t.rootCtx))
			ctxOf[ctx.sig] = ci
			t.rootCtx = append(t.rootCtx, ctx)
		}
		return ci, ctx
	}
	// walk walks the root and hands each pom it reaches, and whether only
	// maybe, to emit; refused is a root Maven refuses to start.
	walk := func(rootIndex, ci int32, ctx *mvnBuild, emit func(pi int32, maybe bool)) (refused bool) {
		defer func() {
			for _, pi := range sureList {
				sureState[pi] = 0
			}
			for _, pi := range anyList {
				anyState[pi] = 0
			}
			for _, pi := range curList {
				curDone[pi], cur[pi] = false, mvnModules{}
			}
			sureList, anyList, curList, met = sureList[:0], anyList[:0], curList[:0], met[:0]
		}()
		mods := func(pi int32) mvnModules {
			if !curDone[pi] {
				curDone[pi], cur[pi] = true, modulesIn(pi, ctx)
				curList = append(curList, pi)
			}
			return cur[pi]
		}
		maybeEdges, unknownCoord := false, false
		var sure func(pi int32)
		sure = func(pi int32) {
			if refused {
				return
			}
			visits++
			if sureState[pi] != 0 {
				// Open: an aggregation cycle. Done: the pom twice.
				refused = true
				return
			}
			sureState[pi] = 1
			sureList = append(sureList, pi)
			if comparable[pi] {
				met = append(met, coordOf(pi, ci, ctx))
			}
			ms := mods(pi)
			maybeEdges = maybeEdges || len(ms.maybe) > 0
			for _, j := range ms.plain {
				sure(j)
			}
			for _, j := range ms.sure {
				sure(j)
			}
			sureState[pi] = 2
		}
		sure(rootIndex)
		if !refused && len(met) > 1 {
			// Two poms the build gives the same coordinates are the same
			// project twice: refused. A pom with a part the build does not
			// give may be one with any pom met whose known parts match its
			// own: the question is open, and every pom is reached maybe.
			index := map[[2]uint8]map[string]int{}
			for _, c := range met {
				indexCoord(index, c)
			}
			for _, c := range met {
				if matching(index, c) > 1 {
					if c.known == 7 && index[[2]uint8{7, 7}][coordKey(c, 7)] > 1 {
						refused = true
						break
					}
					unknownCoord = true
				}
			}
		}
		if refused {
			// Maven started here refuses the build: no answer from it.
			return true
		}
		if !maybeEdges {
			for _, pi := range sureList {
				emit(pi, unknownCoord)
			}
			return false
		}
		cycleMaybe := false
		var any func(pi int32)
		any = func(pi int32) {
			visits++
			switch anyState[pi] {
			case 1:
				cycleMaybe = true
				return
			case 2:
				return
			}
			anyState[pi] = 1
			anyList = append(anyList, pi)
			ms := mods(pi)
			for _, list := range [][]int32{ms.plain, ms.sure, ms.maybe} {
				for _, j := range list {
					any(j)
				}
			}
			anyState[pi] = 2
		}
		any(rootIndex)
		for _, pi := range anyList {
			emit(pi, cycleMaybe || unknownCoord || sureState[pi] == 0)
		}
		return false
	}
	var roots []string
	walked := make([]bool, len(poms))
	for i, p := range poms {
		if !t.moduleListed[p] {
			walked[i] = true
			ri := int32(len(roots))
			roots = append(roots, p)
			ci, ctx := contextOf(p)
			walk(int32(i), ci, ctx, func(pi int32, maybe bool) { mark(pi, ci, ri, maybe) })
		}
	}
	// The poms no top reaches for sure, each walked in its own context.
	var left []int32
	place := make([]int32, len(poms))
	for i := range poms {
		place[i] = -1
		if !hasSure[i] && !walked[i] {
			place[i] = int32(len(left))
			left = append(left, int32(i))
		}
	}
	walks := make([]mvnRootWalk, len(left))
	visits = 0
	for k, pi := range left {
		if visits > mvnRootEntries {
			// Past the bound: what the walks after the tops would decide
			// is not known, for any pom.
			for _, p := range poms {
				t.rootsPast[p] = true
			}
			break
		}
		ci, ctx := contextOf(poms[pi])
		w := &walks[k]
		w.ctx = ci
		w.refused = walk(pi, ci, ctx, func(r int32, maybe bool) {
			w.reach = append(w.reach, r)
			w.maybe = append(w.maybe, maybe)
		})
	}
	// What reaches what among them, for sure; the groups that reach each
	// other (strongly connected, Tarjan), which come out each after every
	// group it reaches.
	reachedBy := make([][]int32, len(left))
	reaches := make([][]int32, len(left))
	for k := range walks {
		for n, r := range walks[k].reach {
			if q := place[r]; q >= 0 && int(q) != k && !walks[k].maybe[n] {
				reaches[k] = append(reaches[k], q)
				reachedBy[q] = append(reachedBy[q], int32(k))
			}
		}
	}
	group := make([]int32, len(left))
	low := make([]int32, len(left))
	seen := make([]int32, len(left))
	onStack := make([]bool, len(left))
	var stack []int32
	var groups [][]int32
	counter := int32(0)
	for i := range group {
		group[i] = -1
	}
	var connect func(k int32)
	connect = func(k int32) {
		counter++
		seen[k], low[k] = counter, counter
		stack = append(stack, k)
		onStack[k] = true
		for _, q := range reaches[k] {
			if seen[q] == 0 {
				connect(q)
				low[k] = min(low[k], low[q])
			} else if onStack[q] {
				low[k] = min(low[k], seen[q])
			}
		}
		if low[k] == seen[k] {
			var g []int32
			for {
				q := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				onStack[q] = false
				group[q] = int32(len(groups))
				g = append(g, q)
				if q == k {
					break
				}
			}
			groups = append(groups, g)
		}
	}
	for k := range left {
		if seen[k] == 0 {
			connect(int32(k))
		}
	}
	isRoot := make([]bool, len(left))
	for g := len(groups) - 1; g >= 0; g-- {
		for _, k := range groups[g] {
			isRoot[k] = !walks[k].refused
			for _, r := range reachedBy[k] {
				if group[r] != int32(g) && isRoot[r] {
					isRoot[k] = false
					break
				}
			}
		}
	}
	for k, pi := range left {
		if !isRoot[k] {
			continue
		}
		ri := int32(len(roots))
		roots = append(roots, poms[pi])
		for n, r := range walks[k].reach {
			mark(r, walks[k].ctx, ri, walks[k].maybe[n])
		}
	}
	for i, p := range poms {
		var sure, possible []string
		for _, e := range entries[i] {
			if e.maybe {
				possible = append(possible, roots[e.top])
			} else {
				sure = append(sure, roots[e.top])
			}
		}
		sort.Slice(sure, func(i, j int) bool { return mvnRootBefore(sure[i], sure[j]) })
		sort.Slice(possible, func(i, j int) bool { return mvnRootBefore(possible[i], possible[j]) })
		if len(sure) == 0 {
			// No root builds it for sure (each that would is refused): it
			// is its own root, read in its own directory's context, and
			// maybe from the possible roots.
			sure = []string{p}
		}
		t.buildRoots[p], t.maybeRoots[p] = sure, possible
	}
}

// possibleRootsOf are the poms no pom lists as a module from which
// <modules> entries lead to the pom at path only through a profile whose
// state, in the build started there, is not known: Maven started there may
// build it, or not (review 24, F6: case r20). Its value is read with their
// builds beside its roots' (indexRoots).
func (t *pomTree) possibleRootsOf(path string) []string {
	t.indexRoots()
	return t.maybeRoots[filepath.Clean(path)]
}

// mvnRootBefore orders the root poms of a build: the one nearest the
// clone's root first, and of those the first in byte order (case b73 of
// r4-15a).
func mvnRootBefore(a, b string) bool {
	da, db := strings.Count(filepath.ToSlash(a), "/"), strings.Count(filepath.ToSlash(b), "/")
	return da < db || (da == db && a < b)
}

// stagedModules are the modules of the build the pom m is the root of or a
// part of: its own <modules> and those of its profiles that are on, read
// with the command line of the directory the pom is in.
func (t *pomTree) stagedModules(m *pomModel) []string {
	if len(m.profiles) == 0 || strings.HasPrefix(m.path, "remote:") {
		return m.modules
	}
	dir := filepath.Dir(m.path)
	return injectProfiles(m, t.profileStates(t.builds.at(dir), m, mvnRoleBuild, dir)).m.modules
}

// stagedCoordinates is "group:artifact:version" of the pom m as its own
// effective model has them, for the index of the tree; known is false when
// a part of them is not known (the pom is then found under no coordinates).
// A part nothing sets keeps its reference.
func (t *pomTree) stagedCoordinates(m *pomModel) (key string, known bool) {
	e := t.newEffective(m, mvnRoleBuild, t.builds.at(filepath.Dir(m.path)))
	known = true
	part := func(s string) string {
		v, _ := e.value(s, nil)
		known = known && v.why == ""
		return v.text
	}
	return part(e.group) + ":" + part(e.artifact) + ":" + part(e.version), known
}
