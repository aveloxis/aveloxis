// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// SourceManaged is the version source of a dependency whose pom gives it no
// version and whose version comes from dependencyManagement: in the same
// pom, a parent, or an imported BOM (repo_deps_libyear.version_source).
const SourceManaged = model.VersionSourceManaged

// pomTree reads a clone's Maven poms as Maven does: as a tree (v0.29.178;
// summary/70, 4.4), and since 0.29.29x by the steps of Maven's own model
// builder in Maven's order (mvn_stages.go), with the build's command line
// read first (mvn_context.go). It holds what those need: each pom as
// written, which poms are one build, how a parent and an imported pom are
// found, and what was asked of the repositories.
//
// It follows the Cargo workspace index's rules: one index per walk; nothing
// is read above the clone's root; Lstat before every read, and a symlink is
// refused. And SR-6: a parent is taken only when the pom at its place has
// the coordinates the child names; a BOM, which has coordinates and no
// place, only when exactly one pom in the tree has them.
type pomTree struct {
	root   string
	logger *slog.Logger
	// models caches each pom read, by cleaned absolute path; a nil entry
	// is a pom that could not be read or parsed.
	models map[string]*pomModel
	// byCoord maps "group:artifact:version" to the poms in the tree with
	// those coordinates; built once, on the first BOM import.
	byCoord  map[string][]string
	pomFiles []string
	// buildOf names the build each pom of the clone is part of: the poms
	// joined by <modules> entries are one build, named by the first of
	// their paths (indexTree). A pom no pom lists as a module, and that
	// lists none, is a build of its own.
	buildOf map[string]string
	// unread are the files of the clone that were looked at as poms, are
	// there, and could not be read (model): by cleaned absolute path. What
	// such a pom says is not known, which is not the same as there being no
	// pom (round 8).
	unread map[string]*pomUnread
	// unreadList are the unread poms in the order noted; unreadBy files
	// them by what was made out of them, for couldBeUnread, and unreadFiled
	// is how many of the list are filed. Pointers: the tree the index is
	// built with (indexTree) notes into the same ones.
	unreadList  *[]*pomUnread
	unreadBy    map[string]bool
	unreadFiled int
	// pathOnly: this tree is the one the index is built with, and finds a
	// parent at its relativePath alone (the index it would look in is the
	// one being built).
	pathOnly bool
	// remote answers for a parent or BOM that is not in the tree (0.29.181);
	// nil: nothing is asked, and nothing is said about what was not asked.
	remote PomSource
	// remoteAnswers caches each coordinate asked, for the walk.
	remoteAnswers map[string]remoteAnswer
	// importSteps counts every import a question passed over or looked at,
	// and asked the questions put to the source, for tests (a count where a
	// clock cannot tell: passing a thousand dead imports costs microseconds).
	importSteps int
	asked       int
	// remoteLimit is how many coordinates this walk may ask the source for
	// (SetRemotePomLimit); 0: no limit of its own. notAsked counts the
	// questions past it.
	remoteLimit int
	notAsked    int
	// builds are the build contexts of the walk; effs the effective models
	// built, by pom, role and context; chains each pom's parents; buildRoots
	// names, for each pom, the root poms of its builds, and fileBuilds the
	// contexts whose maven.config names a pom with -f, by that pom; mvnDirs
	// the directories of the clone that have a .mvn.
	builds *mvnBuilds
	effs   map[mvnEffectiveKey]*mvnEffective
	chains map[*pomModel]*mvnChain
	// importWays counts, for each imported pom, the ways it was read
	// (mvnImportContexts); importWaysPast the readings not made past it.
	importWays     map[*pomModel]int
	importWaysPast int
	buildRoots     map[string][]string
	// byRoot is readsByRoot's answer: 0 not worked out, 1 no, 2 yes.
	byRoot int
	// maybeRoots are possibleRootsOf's answers.
	maybeRoots map[string][]string
	// rootsPast are the poms indexRoots found in too many contexts.
	rootsPast map[string]bool
	// rootCtx are the distinct contexts of the tops (indexRoots).
	rootCtx []*mvnBuild
	// layers are layerStates' answers; layerWork counts the profiles they
	// decided, and coordsWorked the coordinates indexRoots worked out in a
	// context (review 32, H-alpha).
	layers       map[mvnLayerKey][]mvnTri
	layerWork    int
	coordsWorked int
	// profileDecisions counts the profiles profileStates decided (review
	// 33, F2: what the layer cache saves).
	profileDecisions int
	// rootModules counts the module entries indexRoots keeps: each pom's
	// plain modules once, and what its profiles add for each way they come
	// out, up to mvnRootEntries (review 29, F-1).
	rootModules int
	fileBuilds  map[string][]*mvnBuild
	mvnDirs     []string
	// moduleListed are the poms some pom lists as a module (indexBuilds).
	moduleListed map[string]bool
	// filesAlone is readFromFilesAlone's answer for each pom asked about.
	filesAlone map[*pomModel]bool
	// mayTake is, by the path of a pom that was read, what its dependencies
	// that were left with no version may yet take of the entries of their
	// tree (noteTakes; SettleMavenManaged reads it).
	mayTake map[string]*pomTakes
}

// What bounds the reading of a build tree (0.29.213).
//
// Rounds 2 to 6 of the review each found a path through these readers whose
// time or memory was a product of what several files say, and each was met
// with an allowance counted in the code: units of work per byte read, bytes
// kept per byte read, requests per byte read, a wall-clock backstop. Round 6
// found five more uncounted paths, and found the allowances themselves
// refusing an honest build and giving a wrong version. They are gone. The
// bound on a walk's time and memory is the operating system's: the collector
// runs the whole manifest pass in a child process with a limit on its CPU
// time and on its heap, and a repository that passes either has its analysis
// stopped and reported by name (internal/collector, manifest_child.go).
//
// What stays here is what makes an HONEST large build cheap, as plain code,
// and what is about correctness:
//
//   - what a pom says is indexed once, on its model (pomIndex), and an
//     effective model (mvnEffective) is a view over its chain of models;
//   - nothing kept for the walk is keyed by a pair (a file, and something
//     another file says): what depends on the file asking is kept for that
//     file's reading only (mvnReading.imports);
//   - a file larger than a build file is, is not read (MaxBuildFileBytes); a
//     chain of parents or imports ends at pomChainLimit, which is what ends a
//     cycle; an interpolation ends at pomInterpolatedLimit.

// pomRefListSmall: a list this short is compared entry by entry; a longer
// one is worked out once for the file being read (firstRef).
const pomRefListSmall = 8

func mapHas(m map[string]int, k string) bool { _, ok := m[k]; return ok }

type remoteAnswer struct {
	model   *pomModel
	outcome RemoteOutcome
}

// PomSource obtains a pom that is not in the repository being read, by its
// coordinates, from a Maven repository. The collector supplies one; this
// package does no network I/O.
//
// declared are the repositories the requesting pom's own tree declares and
// that may be fetched from (https, no credentials, readable), the child's
// first. Whether they are asked, and after which configured repositories,
// is the source's decision.
type PomSource interface {
	RemotePom(group, artifact, version string, declared []string) (*RemotePom, RemoteOutcome)
}

// RemoteOutcome is what came of asking for one pom.
type RemoteOutcome int

const (
	// RemoteFound: the pom was obtained.
	RemoteFound RemoteOutcome = iota
	// RemoteNotFound: every repository asked answered that it has none.
	// That is an answer. (Until 0.29.214 a source also gave it for a
	// coordinate it would not ask for; that is RemoteNotAsked now.)
	RemoteNotFound
	// RemoteFailed: a repository did not answer, and nothing is stored for
	// the coordinate. Not an answer (SR-5).
	RemoteFailed
	// RemoteRefused: the only repository that could have it may not be
	// fetched from.
	RemoteRefused
	// RemoteNotAsked (0.29.214): no repository was asked, because the
	// coordinate is not one a request can be built from. What such a pom
	// says is NOT KNOWN, which "not found" (every repository answered) is
	// not: a version that a pom consulted after it would give is withheld
	// (mvnEffective.managedVersion). It is reported as "not found" is
	// (inherited_not_found, whose meaning has always included "was never
	// asked for").
	RemoteNotAsked
)

// RemotePom is what a pom contributes to a child's effective model, as
// extracted and stored: coordinates, its parent, its properties and its
// dependencyManagement. A stored result is this, not the document.
type RemotePom struct {
	Group      string            `json:"group"`
	Artifact   string            `json:"artifact"`
	Version    string            `json:"version"`
	Parent     *RemotePomParent  `json:"parent,omitempty"`
	Properties map[string]string `json:"properties,omitempty"`
	Managed    []RemoteManaged   `json:"managed,omitempty"`
	// ServedBy is the host of the repository that served the pom
	// (0.29.185). Set by the source for each answer; it is not part of the
	// stored extract, which is kept per repository already.
	ServedBy string `json:"-"`
	// Raw (0.29.29x) is the pom AS WRITTEN, its profiles undecided: what the
	// stages are run over with the asking build's context. An extract
	// stored before then has none, and is read as it was (its profiles
	// decided when it was stored).
	Raw *RemotePomRaw `json:"raw,omitempty"`
	// TooLarge marks the answer stored for a pom whose extract does not fit
	// the frame it is handed to the reader in: the pom is there, and what
	// it says is not known.
	TooLarge bool `json:"too_large,omitempty"`
	// Shape is the shape of the extract: RemotePomShape for one parsed now
	// (ParseRemotePom), 0 for one stored before 0.29.310 (EarlierShape).
	Shape int `json:"shape,omitempty"`
}

// RemotePomShape is the shape ParseRemotePom gives an extract: 1 since
// 0.29.310, whose managed entries keep a <scope> written with a reference
// (RemoteManaged.Scope). Raised when a stored extract no longer holds what
// the reader reads.
const RemotePomShape = 1

// EarlierShape reports an extract the reader does not read as it reads a
// pom parsed now, which is DUE for asking again (the Maven pom source asks
// for it again whatever its expiry says, and serves it as it is until that
// succeeds): one with no Raw (before 0.29.29x: its profiles decided when it
// was stored), and one of an earlier Shape with a managed entry, of the pom
// or of a profile, that may have been a BOM import whose scope was written
// with a reference: not an import, of type pom or of a type written with a
// reference, and no Scope kept (whole-chunk review 2, M2-4: such an entry
// read as an entry, never an import, for good; the extracts of 0.29.29x to
// 0.29.309, on development databases only). An entry of a literal type
// other than pom is never an import, and an earlier extract with none of
// those reads as one parsed now does.
func (r *RemotePom) EarlierShape() bool {
	if r.Raw == nil {
		return true
	}
	if r.Shape >= RemotePomShape {
		return false
	}
	lost := func(list []RemoteManaged) bool {
		for _, e := range list {
			if !e.Import && e.Scope == "" && (e.Type == "pom" || strings.Contains(e.Type, "${")) {
				return true
			}
		}
		return false
	}
	if lost(r.Raw.Managed) {
		return true
	}
	for _, p := range r.Raw.Profiles {
		if lost(p.Managed) {
			return true
		}
	}
	return false
}

// RemotePomRaw is the part of a fetched pom, as written, that can change a
// version in a build that inherits from it or imports it.
type RemotePomRaw struct {
	// Fields are the fields of the model a ${project.*} reference names
	// (mvnModelFields), as written.
	Fields     map[string]string  `json:"fields,omitempty"`
	Properties [][2]string        `json:"properties,omitempty"`
	Managed    []RemoteManaged    `json:"managed,omitempty"`
	Profiles   []RemotePomProfile `json:"profiles,omitempty"`
}

// RemotePomProfile is one profile of a fetched pom, as written.
type RemotePomProfile struct {
	ID         string               `json:"id,omitempty"`
	Activation *RemotePomActivation `json:"activation,omitempty"`
	Properties [][2]string          `json:"properties,omitempty"`
	Managed    []RemoteManaged      `json:"managed,omitempty"`
}

// RemotePomActivation is a profile's activation, as this reader takes it:
// Machine stands for a <jdk>, an <os> or an activator it does not know.
type RemotePomActivation struct {
	Default bool `json:"default,omitempty"`
	Machine bool `json:"machine,omitempty"`
	// The machine's activators as written (pomActivation): with none of
	// them, an activation with Machine set is not decided.
	HasJDK        bool   `json:"has_jdk,omitempty"`
	JDK           string `json:"jdk,omitempty"`
	OSFamily      string `json:"os_family,omitempty"`
	OSOther       bool   `json:"os_other,omitempty"`
	Other         bool   `json:"other,omitempty"`
	HasProperty   bool   `json:"has_property,omitempty"`
	PropertyName  string `json:"property_name,omitempty"`
	PropertyValue string `json:"property_value,omitempty"`
	HasFile       bool   `json:"has_file,omitempty"`
	FileExists    string `json:"file_exists,omitempty"`
	FileMissing   string `json:"file_missing,omitempty"`
}

// RemotePomParent names a remote pom's own parent.
type RemotePomParent struct {
	Group    string `json:"group"`
	Artifact string `json:"artifact"`
	Version  string `json:"version"`
}

// RemoteManaged is one dependencyManagement entry; Import marks a BOM
// import.
type RemoteManaged struct {
	Group    string `json:"group"`
	Artifact string `json:"artifact"`
	Version  string `json:"version"`
	Import   bool   `json:"import,omitempty"`
	// Type and Classifier (0.29.277) are the entry's <type>, when it is not
	// jar, and its <classifier>: with the group and the artifact they are
	// what the entry manages. An extract stored before then has neither,
	// and its entries read as a jar's, as they did.
	Type       string `json:"type,omitempty"`
	Classifier string `json:"classifier,omitempty"`
	// Scope is the entry's <scope>, kept only for an entry whose type or
	// scope is written with a reference and which is an import where they
	// interpolate to pom and import (pomManaged.maybeImport). An extract
	// stored before has none, and such an entry reads as it did then: an
	// entry, never an import.
	Scope string `json:"scope,omitempty"`
}

// ParseRemotePom extracts a fetched pom: what it says AS WRITTEN (Raw), which
// is what the stages read with the asking build's context, and beside it
// the properties and entries with the profiles that are active by default
// put in, as every extract held them before the pom was kept as written: a
// program of an earlier release reads those, and so does this one for an
// extract that has no Raw.
func ParseRemotePom(content string) (*RemotePom, error) {
	m, err := decodePom(content, "")
	if err != nil {
		return nil, err
	}
	out := &RemotePom{Group: m.group, Artifact: m.artifact, Version: m.version, Raw: remoteRawOf(m), Shape: RemotePomShape}
	if m.parent != nil {
		out.Parent = &RemotePomParent{Group: m.parent.group, Artifact: m.parent.artifact, Version: m.parent.version}
	}
	states := make([]mvnTri, len(m.activations))
	for i, a := range m.activations {
		if a.byDefault {
			states[i] = mvnOn
		}
	}
	with := injectProfiles(m, states)
	out.Properties = with.properties()
	for _, e := range with.managedList() {
		kind := pomKindOf(e.typ, e.classifier)
		if e.isImport {
			kind = pomDepKind{} // an import is told by Import
		}
		out.Managed = append(out.Managed, RemoteManaged{Group: e.group, Artifact: e.artifact, Version: e.version, Import: e.isImport,
			Type: kind.typ, Classifier: kind.classifier, Scope: e.importScope()})
	}
	return out, nil
}

// remoteRawOf is what a decoded pom says, as written, for the stored
// extract (RemotePom.Raw).
func remoteRawOf(m *pomModel) *RemotePomRaw {
	pairs := func(props map[string]string) [][2]string {
		names := make([]string, 0, len(props))
		for name := range props {
			names = append(names, name)
		}
		sort.Strings(names)
		var out [][2]string
		for _, name := range names {
			out = append(out, [2]string{name, props[name]})
		}
		return out
	}
	managed := func(list []pomManaged) []RemoteManaged {
		var out []RemoteManaged
		for _, e := range list {
			out = append(out, RemoteManaged{Group: e.group, Artifact: e.artifact, Version: e.version, Import: e.isImport,
				Type: e.typ, Classifier: e.classifier, Scope: e.importScope()})
		}
		return out
	}
	raw := &RemotePomRaw{Fields: m.fields, Properties: pairs(m.props), Managed: managed(m.managed)}
	// A profile that sets no property and manages nothing changes a model
	// in one way only: being on, it switches the pom's default profiles
	// off. In a pom with no default profile it changes nothing, and is not
	// kept (a pom of twenty thousand such profiles is its coordinates).
	anyDefault := false
	for _, a := range m.activations {
		anyDefault = anyDefault || a.byDefault
	}
	for i, p := range m.profiles {
		a := m.activations[i]
		if !anyDefault && len(p.props)+len(p.managed) == 0 {
			continue
		}
		rp := RemotePomProfile{ID: p.id, Managed: managed(p.managed)}
		if a != (pomActivation{}) {
			rp.Activation = &RemotePomActivation{Default: a.byDefault, Machine: a.machine, HasJDK: a.hasJDK, JDK: a.jdk, OSFamily: a.osFamily,
				OSOther: a.osOther, Other: a.other, HasProperty: a.hasProperty,
				PropertyName: a.propName, PropertyValue: a.propValue, HasFile: a.hasFile, FileExists: a.fileExists, FileMissing: a.fileMiss}
		}
		for _, prop := range p.props {
			rp.Properties = append(rp.Properties, [2]string{prop.name, prop.value})
		}
		raw.Profiles = append(raw.Profiles, rp)
	}
	return raw
}

// modelOf is a fetched pom as the tree reads one: as written, its profiles
// undecided, when the extract holds that (Raw); and for an extract stored
// before it did, the properties and entries it was stored with, its
// profiles decided then (the ones active by default) and no longer there.
// Its parent is remote too: a fetched pom has no place in this clone.
func (r *RemotePom) modelOf(key string) *pomModel {
	if r.Raw == nil {
		return r.earlierModelOf(key)
	}
	m := &pomModel{path: "remote:" + key, group: r.Group, artifact: r.Artifact, version: r.Version, props: map[string]string{}, servedBy: r.ServedBy,
		fields: map[string]string{}}
	for k, v := range r.Raw.Fields {
		m.fields[k] = v
	}
	if r.Parent != nil {
		m.parent = &pomParentRef{group: r.Parent.Group, artifact: r.Parent.Artifact, version: r.Parent.Version}
	}
	managed := func(list []RemoteManaged) []pomManaged {
		var out []pomManaged
		for _, e := range list {
			out = append(out, pomManaged{group: e.Group, artifact: e.Artifact, version: e.Version, isImport: e.Import, typ: e.Type, classifier: e.Classifier, scope: e.Scope})
		}
		return out
	}
	for _, kv := range r.Raw.Properties {
		m.props[kv[0]] = kv[1]
	}
	m.managed = managed(r.Raw.Managed)
	for _, rp := range r.Raw.Profiles {
		p := pomProfile{id: rp.ID, managed: managed(rp.Managed)}
		for _, kv := range rp.Properties {
			p.props = append(p.props, pomProperty{name: kv[0], value: kv[1]})
		}
		var a pomActivation
		if ra := rp.Activation; ra != nil {
			a = pomActivation{byDefault: ra.Default, machine: ra.Machine, hasJDK: ra.HasJDK, jdk: ra.JDK, osFamily: ra.OSFamily,
				osOther: ra.OSOther, other: ra.Other, hasProperty: ra.HasProperty, propName: ra.PropertyName,
				propValue: ra.PropertyValue, hasFile: ra.HasFile, fileExists: ra.FileExists, fileMiss: ra.FileMissing}
		}
		m.fileActivated = m.fileActivated || a.hasFile
		m.profiles, m.activations = append(m.profiles, p), append(m.activations, a)
	}
	return m
}

// earlierModelOf is modelOf for an extract that has no Raw.
func (r *RemotePom) earlierModelOf(key string) *pomModel {
	m := &pomModel{path: "remote:" + key, group: r.Group, artifact: r.Artifact, version: r.Version, props: r.Properties, servedBy: r.ServedBy}
	if m.props == nil {
		m.props = map[string]string{}
	}
	if r.Parent != nil {
		m.parent = &pomParentRef{group: r.Parent.Group, artifact: r.Parent.Artifact, version: r.Parent.Version}
	}
	for _, e := range r.Managed {
		m.managed = append(m.managed, pomManaged{group: e.Group, artifact: e.Artifact, version: e.Version, isImport: e.Import,
			typ: e.Type, classifier: e.Classifier, scope: e.Scope})
	}
	return m
}

// remotePom asks the source for one coordinate, once per walk. reason is
// why a pom was not obtained; "" when it was, or when nothing was asked
// because no source is installed.
//
// It is the ONE place the source is asked (TestOnlyRemotePomAsksTheSource).
// declared is called only when a request is made. How many coordinates a
// walk may ask for is the caller's to say (SetRemotePomLimit; the collector
// gives its maxRemotePomCoordinates): a request is a network round trip, not
// work of this package, and each answer is kept for the walk, so the limit is
// also what bounds how many are kept. An import whose coordinates hold a
// reference is another coordinate in each module that inherits it, and
// modules times imports of them asked 199,651 times for 194 KB of poms
// (review round 5).
//
// unknown is not "" when what the pom says is NOT KNOWN, and is then the
// reason a version that a pom consulted AFTER it would give is withheld
// with (mvnEffective.managedVersion). Only an answer of "not found" from every
// repository read makes a pom known to say nothing. A pom that was not
// asked for (no source is installed; a snapshot, a range, a coordinate with
// an unresolved reference; the walk's limit) is not known (round 7: each of
// these was passed over as if it had answered, and the next BOM's version
// was stored).
func (t *pomTree) remotePom(group, artifact, version string, declared func() []string) (m *pomModel, reason, unknown string) {
	if t.remote == nil {
		return nil, "", model.VersionReasonInheritedNotFound
	}
	// A snapshot is whatever was built last, a range (or LATEST, RELEASE:
	// Maven's names for "whichever is newest") is not one pom, and an
	// unresolved reference is not a coordinate: none is asked for.
	// A coordinate written with a property of a Gradle build whose value is
	// not read (projectProperty) is not asked for either, and what it
	// would manage is withheld for THAT reason (0.29.218, review round 11:
	// it said "not found", as if a repository had been asked).
	if strings.Contains(group+artifact+version, gradleUnreadProperty) {
		return nil, model.VersionReasonValueNotRead, model.VersionReasonValueNotRead
	}
	if group == "" || artifact == "" || version == "" || strings.Contains(group+artifact+version, "${") ||
		strings.Contains(strings.ToUpper(version), "SNAPSHOT") || strings.ContainsAny(version, "[](),") ||
		version == "LATEST" || version == "RELEASE" {
		return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
	}
	key := group + ":" + artifact + ":" + version
	ans, asked := t.remoteAnswers[key]
	if !asked {
		if t.remoteLimit > 0 && t.asked >= t.remoteLimit {
			// Not asked, and not remembered: the answers kept are no more
			// than the limit. Not an answer (SR-5): what depends on it is
			// not determined.
			if t.notAsked == 0 {
				t.warn("this walk has asked for as many parent and BOM poms as one analysis may; the ones still wanted are not asked for, and what depends on them is reported as not obtained", "remote:"+key, errRemotePomLimit)
			}
			t.notAsked++
			return nil, model.VersionReasonInheritedLookupFailed, model.VersionReasonInheritedLookupFailed
		}
		t.asked++
		pom, outcome := t.remote.RemotePom(group, artifact, version, declared())
		ans = remoteAnswer{outcome: outcome}
		if outcome == RemoteFound && pom != nil && !pom.TooLarge {
			ans.model = pom.modelOf(key)
		} else if outcome == RemoteFound {
			ans.outcome = RemoteFailed // "found" with no pom is not an answer (SR-5)
		}
		if t.remoteAnswers == nil {
			t.remoteAnswers = map[string]remoteAnswer{}
		}
		t.remoteAnswers[key] = ans
	}
	return ans.reason()
}

// errRemotePomLimit: the walk's limit on the coordinates it asks its source
// for was reached.
var errRemotePomLimit = errors.New("the limit on the poms one analysis asks repositories for was reached")

// reason is the answer as its callers take it: the pom, or why there is
// none (reason), and whether what the pom says is therefore NOT KNOWN
// (unknown: the reason a version behind it is withheld with; "" when every
// repository answered that there is no such pom, which is an answer).
func (ans remoteAnswer) reason() (m *pomModel, reason, unknown string) {
	switch ans.outcome {
	case RemoteFound:
		return ans.model, "", ""
	case RemoteFailed:
		return nil, model.VersionReasonInheritedLookupFailed, model.VersionReasonInheritedLookupFailed
	case RemoteRefused:
		return nil, model.VersionReasonInheritedRepositoryRefused, model.VersionReasonInheritedRepositoryRefused
	case RemoteNotAsked:
		return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
	}
	return nil, model.VersionReasonInheritedNotFound, ""
}

// worseReason orders the reasons a chain can have: a failed lookup may yet
// succeed and outranks the rest; a refusal is the operator's and outranks
// "not found"; a pom that could not be had outranks a profile that was not
// applied. A coordinate written with a value that was not read (remotePom,
// 0.29.218) is said before "not found": it is why nothing was asked for. A
// profile whose state is not determined (0.29.277) outranks one that is on
// and declares the dependency: the first may change at another machine.
func worseReason(a, b string) string {
	rank := func(r string) int {
		switch r {
		case model.VersionReasonInheritedLookupFailed:
			return rankLookupFailed
		case model.VersionReasonInheritedRepositoryRefused:
			return rankRepositoryRefused
		case model.VersionReasonValueNotRead:
			return rankValueNotRead
		case model.VersionReasonInheritedNotFound:
			return rankNotFound
		case model.VersionReasonProfileNotDetermined:
			return rankProfileNotDetermined
		case model.VersionReasonProfileManaged:
			return rankProfileManaged
		}
		return rankNoReason
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

// The order worseReason puts the reasons in, the least first.
const (
	rankNoReason = iota
	rankProfileManaged
	rankProfileNotDetermined
	rankNotFound
	rankValueNotRead
	rankRepositoryRefused
	rankLookupFailed
)

func newPomTree(root string, logger *slog.Logger) *pomTree {
	t := &pomTree{root: filepath.Clean(root), logger: logger, models: map[string]*pomModel{}, unread: map[string]*pomUnread{}, unreadList: new([]*pomUnread)}
	t.builds = &mvnBuilds{root: t.root, warn: t.warn, debug: t.debugf}
	return t
}

// pomModel is what one pom says, as written.
type pomModel struct {
	path                     string
	group, artifact, version string
	parent                   *pomParentRef
	props                    map[string]string
	managed                  []pomManaged
	// modules are the <modules> entries, as written; profileManagement is
	// true when a <profile> holds a dependencyManagement entry. The stages
	// apply the entries of a profile that is part of the build; a tree
	// that has such a profile is still not read whole, by decision
	// (mvnProfileManagementLeavesTreeNotWhole).
	modules           []string
	profileManagement bool
	// profiles are the pom's profiles as written, and activations their
	// activations, one for one. fileActivated: one of them names a <file>,
	// so which are on depends on the directory of the pom being built.
	profiles      []pomProfile
	activations   []pomActivation
	fileActivated bool
	// repositories are the <repositories> and <pluginRepositories> the pom
	// declares, each classified (0.29.184).
	repositories []DeclaredRepository
	// fetchable are the addresses of those that may be fetched from, in the
	// order written, each once: fetchableDeclared of this pom alone. Every
	// effective model whose chain has no other declaring pom holds THIS
	// slice (mvnEffective.declared).
	fetchable []string
	// unasked: the pom declares a repository for dependencies that is never
	// asked (repositoryUnasked).
	unasked bool
	// servedBy is the repository host a fetched pom came from; "" for a
	// pom of the clone.
	servedBy string
	// idx is index()'s answer.
	idx *pomIndex
	// mergeAt is mergePlaces's answer.
	mergeAt map[string]int
	// injected are this pom with its profiles put in, by the states they
	// were given (injectProfiles): the staged reader's variants.
	injected map[string]*mvnInjected
	// asksFor is activatorNames's answer.
	asksFor map[string]bool
	// fields are the fields of the model a ${project.*} reference names, as
	// written (mvnModelFields): "name", "organization.name",
	// "licenses[0].name"; nil for a fetched pom stored without them.
	fields map[string]string
}

// pomIndex is what one pom's dependencyManagement says, read once and
// shared by every effective model the pom is part of. plain maps
// "group:artifact", for the entries whose coordinates are written out, to
// the position of the first such entry; dynamic are the positions of the
// entries whose group or artifact holds a ${reference}, which mean
// different things in different effective models and are interpolated when
// asked; imports are the positions of the BOM imports, with importKeys
// their "group:artifact:version" where that is written out ("" otherwise).
type pomIndex struct {
	plain   map[string]int
	dynamic []int
	// The reference-keyed entries again, by the half of the key that IS
	// written out: an entry "${project.groupId}:module-7" can only ever be
	// the answer to a question about an artifact named module-7, so a
	// question compares the entries filed under its own artifact (or
	// group) and the ones with a reference in both halves, not all of
	// them. Each list is in the order written. (Round 4: every such entry
	// was interpolated for every question, and a reactor whose parent
	// manages its 300 modules that way lost 98 of them to the work bound.)
	dynByArtifact map[string][]int
	dynByGroup    map[string][]int
	dynBoth       []int
	// typed are the entries that manage something other than the plain jar:
	// one with a <type> that is not jar, or a <classifier>. Maven keys
	// dependencyManagement by group, artifact, type and classifier, so such
	// an entry answers only for a dependency of its own kind, and plain,
	// dynamic and the dyn lists hold the jar entries alone. typed maps the
	// management key (pomDepKind.key), for the entries written out, to the
	// first one; typedDynamic are the positions of those with a reference
	// in any part of the key, which are interpolated when asked.
	typed        map[string]int
	typedDynamic []int
	// typedMore and plainMore are, in a profile's overlay of a pom's
	// list (pomManagedView), the extra entries' own: plain and typed are
	// then the pom's, shared and never written.
	plainMore, typedMore map[string]int
	// overlay: this index is a view's, over its pom's (shared) one;
	// ownByArtifact and ownByGroup: the view has copied that map.
	overlay, ownByArtifact, ownByGroup bool
	// The imports, shared with the pom's own index by a view whose
	// profiles change none of them.
	*pomImports
}

// pomImports are the BOM imports of a pom's list and what has been learnt
// of them.
type pomImports struct {
	// imports and importKeys are EVERY import the pom declares, in order,
	// and are never changed: SettleMavenManaged reads them to judge whether
	// the tree is whole. (Round 3 dropped the dead ones from this list
	// itself, and a tree with an unobtainable BOM read as whole.)
	imports    []int
	importKeys []string
	// dead marks, by its place in imports, each import with written-out
	// coordinates that was looked for and is no pom this tree can read,
	// with why (deadReason; "" for an ambiguous one).
	dead       []bool
	deadReason []string
	// deadUnknown is, for a dead import, why what it says is not known
	// (remotePom's unknown; for one that is ambiguous in the tree, that
	// too); "" for one that every repository answered "not found" for.
	deadUnknown []string
	// live are the places in imports a question still tries, in order: all
	// of them at first, less the dead ones once compact has run. So a pom
	// with many imports that lead nowhere costs a question nothing for them
	// after the first. gapBefore[k] is the worst reason among the dead
	// imports dropped from in front of live[k] (its last element: among
	// all that were dropped): a question takes the reasons of the dead
	// imports it PASSES, which are the ones before its answer, and not of
	// those after it (round 4: it took them all, so a version's reason
	// depended on which pom had been read before).
	live      []int
	gapBefore []string
	// unknownBefore is gapBefore for deadUnknown: the worst reason among
	// the dropped imports in front of live[k] whose content is not known.
	unknownBefore []string
	// stale: an import has died since compact last ran; inUse counts the
	// questions in the middle of the list, which compact must not move.
	stale bool
	inUse int
	// base, in a profile's overlay of a pom's list (pomManagedView), is
	// the pom's own imports, shared and only read (review 19, M-2: each
	// view filed all 4,100 imports of a pom again). over are, by their
	// number, the pom's imports a profile's entry takes the place of, and
	// extra the imports after them; their dead marks are the overlay's own
	// (overDead), the others' the pom's.
	base     *pomImports
	over     map[int]pomImportOver
	extra    []pomImportOver
	overDead map[int]pomImportDead
	// byPos is numberAt's answer.
	byPos map[int]int
}

// numberAt is the number of the import at place j of the pom's list;
// worked out once per pom.
func (im *pomImports) numberAt(j int) int {
	if im.byPos == nil {
		im.byPos = make(map[int]int, len(im.imports))
		for n, p := range im.imports {
			im.byPos[p] = n
		}
	}
	return im.byPos[j]
}

// pomImportOver is an import of an overlay: its place in the list and its
// written-out coordinates ("" when they hold a reference).
type pomImportOver struct {
	pos int
	key string
}

// pomImportDead is what an overlay learnt of one of its own imports.
type pomImportDead struct{ reason, unknown string }

// count is the number of imports.
func (im *pomImports) count() int {
	if im.base != nil {
		return len(im.base.imports) + len(im.extra)
	}
	return len(im.imports)
}

// pos is the place in the list of import n.
func (im *pomImports) pos(n int) int {
	if im.base == nil {
		return im.imports[n]
	}
	if o, ok := im.over[n]; ok {
		return o.pos
	}
	if b := len(im.base.imports); n >= b {
		return im.extra[n-b].pos
	}
	return im.base.imports[n]
}

// key is the written-out coordinates of import n ("" with a reference).
func (im *pomImports) key(n int) string {
	if im.base == nil {
		return im.importKeys[n]
	}
	if o, ok := im.over[n]; ok {
		return o.key
	}
	if b := len(im.base.imports); n >= b {
		return im.extra[n-b].key
	}
	return im.base.importKeys[n]
}

// own reports an import whose dead mark is the overlay's.
func (im *pomImports) own(n int) bool {
	_, over := im.over[n]
	return over || n >= len(im.base.imports)
}

// deadOf is whether import n leads nowhere, and why.
func (im *pomImports) deadOf(n int) (dead bool, reason, unknown string) {
	if im.base == nil {
		return im.dead[n], im.deadReason[n], im.deadUnknown[n]
	}
	if !im.own(n) {
		return im.base.deadOf(n)
	}
	d, ok := im.overDead[n]
	return ok, d.reason, d.unknown
}

// markDead marks import n as leading nowhere.
func (im *pomImports) markDead(n int, reason, unknown string) {
	switch {
	case im.base == nil:
		im.dead[n], im.deadReason[n], im.deadUnknown[n], im.stale = true, reason, unknown, true
	case !im.own(n):
		im.base.markDead(n, reason, unknown)
	default:
		if im.overDead == nil {
			im.overDead = map[int]pomImportDead{}
		}
		im.overDead[n] = pomImportDead{reason, unknown}
	}
}

// liveLen, liveAt and gapAt walk the imports a question tries: the pom's
// own compacted list (compact), or, in an overlay, every import in order
// (its dead ones are passed with their reasons where they stand, which is
// what the compacted list's gaps carry).
func (im *pomImports) liveLen() int {
	if im.base != nil {
		return im.count()
	}
	return len(im.live)
}

func (im *pomImports) liveAt(k int) int {
	if im.base != nil {
		return k
	}
	return im.live[k]
}

func (im *pomImports) gapAt(k int) (reason, unknown string) {
	if im.base != nil {
		return "", ""
	}
	return im.gapBefore[k], im.unknownBefore[k]
}

// compact drops the imports that have died from live, carrying their
// reasons into gapBefore.
func (im *pomImports) compact() {
	if im.base != nil || !im.stale || im.inUse > 0 {
		return
	}
	live, gaps, unknowns := make([]int, 0, len(im.live)), make([]string, 0, len(im.live)+1), make([]string, 0, len(im.live)+1)
	carry, carryUnknown := "", ""
	for k, n := range im.live {
		if im.dead[n] {
			carry = worseReason(carry, im.deadReason[n])
			carryUnknown = worseReason(carryUnknown, im.deadUnknown[n])
			continue
		}
		live, gaps = append(live, n), append(gaps, worseReason(im.gapBefore[k], carry))
		unknowns = append(unknowns, worseReason(im.unknownBefore[k], carryUnknown))
	}
	gaps = append(gaps, worseReason(im.gapBefore[len(im.live)], carry))
	unknowns = append(unknowns, worseReason(im.unknownBefore[len(im.live)], carryUnknown))
	im.live, im.gapBefore, im.unknownBefore, im.stale = live, gaps, unknowns, false
}

func (m *pomModel) index() *pomIndex {
	if m.idx != nil {
		return m.idx
	}
	idx := &pomIndex{plain: map[string]int{}, pomImports: &pomImports{}}
	for i, e := range m.managed {
		idx.add(i, e)
	}
	idx.pomImports.sized()
	m.idx = idx
	return idx
}

// add files the entry e, at place i of the list, in the index. In a view's
// index (overlay) the pom's maps and lists are not written: a list is
// extended as a copy (its capacity is its length), a map of lists is
// copied the first time, and the written-out keys go to the view's own
// maps.
func (idx *pomIndex) add(i int, e pomManaged) {
	refGroup, refArtifact := strings.Contains(e.group, "${"), strings.Contains(e.artifact, "${")
	first := func(own *map[string]int, shared map[string]int, key string) {
		if mapHas(shared, key) || mapHas(*own, key) {
			return
		}
		if *own == nil {
			*own = map[string]int{}
		}
		(*own)[key] = i
	}
	switch {
	case e.isImport:
		idx.pomImports.add(i, e)
	case e.maybeImport():
		// An import in a model where its type and scope interpolate to pom
		// and import, an entry where they do not: filed as both, and each
		// question decides which it is in its model (importIs; firstRef
		// passes it over where it is an import).
		idx.pomImports.add(i, e)
		idx.typedDynamic = append(idx.typedDynamic, i)
	case strings.Contains(e.typ+e.classifier, "${"):
		idx.typedDynamic = append(idx.typedDynamic, i)
	case pomKindOf(e.typ, e.classifier) != (pomDepKind{}):
		if refGroup || refArtifact {
			idx.typedDynamic = append(idx.typedDynamic, i)
			break
		}
		key := pomKindOf(e.typ, e.classifier).key(e.group, e.artifact)
		if idx.overlay {
			first(&idx.typedMore, idx.typed, key)
		} else {
			first(&idx.typed, nil, key)
		}
	case refGroup || refArtifact:
		idx.dynamic = append(idx.dynamic, i)
		switch {
		case refGroup && refArtifact:
			idx.dynBoth = append(idx.dynBoth, i)
		case refGroup:
			idx.dynByArtifact = mvnAppendFiled(idx.dynByArtifact, e.artifact, i, idx.overlay && !idx.ownByArtifact)
			idx.ownByArtifact = true
		default:
			idx.dynByGroup = mvnAppendFiled(idx.dynByGroup, e.group, i, idx.overlay && !idx.ownByGroup)
			idx.ownByGroup = true
		}
	default:
		key := e.group + ":" + e.artifact
		if idx.overlay {
			first(&idx.plainMore, idx.plain, key)
		} else {
			first(&idx.plain, nil, key)
		}
	}
}

// mvnAppendFiled appends i to the list filed under key; shared: the map is
// another index's, copied before it is written (once: the copy's lists are
// then the view's own, with the pom's lists' capacity cut to their length
// so that an append copies them).
func mvnAppendFiled(m map[string][]int, key string, i int, shared bool) map[string][]int {
	if shared {
		own := make(map[string][]int, len(m)+1)
		for k, l := range m {
			own[k] = l[:len(l):len(l)]
		}
		m = own
	}
	if m == nil {
		m = map[string][]int{}
	}
	m[key] = append(m[key], i)
	return m
}

// plainAt is the place of the first entry managing the plain jar key.
func (idx *pomIndex) plainAt(key string) (int, bool) {
	if j, ok := idx.plain[key]; ok {
		return j, true
	}
	j, ok := idx.plainMore[key]
	return j, ok
}

// typedAt is plainAt for an entry of another kind (pomIndex.typed).
func (idx *pomIndex) typedAt(key string) (int, bool) {
	if j, ok := idx.typed[key]; ok {
		return j, true
	}
	j, ok := idx.typedMore[key]
	return j, ok
}

// add files the import e at place i.
func (im *pomImports) add(i int, e pomManaged) {
	key := e.importKey()
	if im.base != nil {
		im.extra = append(im.extra, pomImportOver{i, key})
		return
	}
	im.live = append(im.live, len(im.imports))
	im.imports = append(im.imports, i)
	im.importKeys = append(im.importKeys, key)
}

// sized makes what is learnt of the imports, once they are all filed.
func (im *pomImports) sized() {
	if im.base != nil {
		return
	}
	im.dead, im.deadReason, im.deadUnknown = make([]bool, len(im.imports)), make([]string, len(im.imports)), make([]string, len(im.imports))
	im.gapBefore, im.unknownBefore = make([]string, len(im.imports)+1), make([]string, len(im.imports)+1)
}

// pomManagedView is a pom's dependencyManagement with the entries of the
// profiles that are on, or whose state is not known, laid over it: an
// entry that takes the place of one of the pom's (by the merge key) is
// kept by that place, one that comes after them in extra; the pom's own
// list and index are shared, never copied (review 16, M2: a copy per way
// the profiles came out made a parent of 6,500 entries, read in 2,400
// module directories with different marker files, cost 1.6 GB).
type pomManagedView struct {
	base    *pomModel
	replace map[int]pomManaged
	extra   []pomManaged
	// at are the merge keys of the extra entries, to their places.
	at map[string]int
	// importsTouched: a profile's entry is an import, or replaces one.
	// kindChanged: a profile's entry makes an import of an entry of the
	// pom, or the other way round; the view is then filed whole (index),
	// which costs what a copy did, for such a pom alone.
	importsTouched, kindChanged bool
	idx                         *pomIndex
}

// mergePlaces maps the merge key of each entry of the pom's own list to
// the first place it has; worked out once per pom.
func (m *pomModel) mergePlaces() map[string]int {
	if m.mergeAt == nil {
		m.mergeAt = make(map[string]int, len(m.managed))
		for i, e := range m.managed {
			if _, earlier := m.mergeAt[e.mergeKey()]; !earlier {
				m.mergeAt[e.mergeKey()] = i
			}
		}
	}
	return m.mergeAt
}

// place is where an entry of the merge key is in the view.
func (v *pomManagedView) place(key string) (int, bool) {
	if j, ok := v.at[key]; ok {
		return j, true
	}
	j, ok := v.base.mergePlaces()[key]
	return j, ok
}

// set puts e at place j of the view.
func (v *pomManagedView) set(j int, e pomManaged) {
	if e.isImport != v.entry(j).isImport || e.maybeImport() != v.entry(j).maybeImport() {
		// An import made an entry, or an entry an import: the place is
		// filed under another kind (kindChanged).
		v.kindChanged = true
	}
	if n := len(v.base.managed); j >= n {
		v.extra[j-n] = e
	} else {
		if v.replace == nil {
			v.replace = map[int]pomManaged{}
		}
		if e.importish() || v.base.managed[j].importish() {
			v.importsTouched = true
		}
		v.replace[j] = e
	}
	v.idx = nil
}

// push puts e after every entry of the view and gives its place.
func (v *pomManagedView) push(e pomManaged) int {
	j := len(v.base.managed) + len(v.extra)
	v.extra = append(v.extra, e)
	if v.at == nil {
		v.at = map[string]int{}
	}
	v.at[e.mergeKey()] = j
	if e.importish() {
		v.importsTouched = true
	}
	v.idx = nil
	return j
}

// entry is the entry at place j.
func (v *pomManagedView) entry(j int) pomManaged {
	if e, ok := v.replace[j]; ok {
		return e
	}
	if n := len(v.base.managed); j >= n {
		return v.extra[j-n]
	}
	return v.base.managed[j]
}

// index is the view's index: the pom's, with the extra entries filed in
// the view's own maps, and the imports the pom's unless a profile changes
// one of them (then they are filed again, in order: their number, never
// the list's).
func (v *pomManagedView) index() *pomIndex {
	if v.idx != nil {
		return v.idx
	}
	if v.kindChanged {
		idx := &pomIndex{plain: map[string]int{}, pomImports: &pomImports{}}
		for j, n := 0, len(v.base.managed)+len(v.extra); j < n; j++ {
			idx.add(j, v.entry(j))
		}
		idx.pomImports.sized()
		v.idx = idx
		return idx
	}
	b := v.base.index()
	idx := &pomIndex{plain: b.plain, typed: b.typed, overlay: true,
		dynamic: b.dynamic[:len(b.dynamic):len(b.dynamic)], dynBoth: b.dynBoth[:len(b.dynBoth):len(b.dynBoth)],
		typedDynamic:  b.typedDynamic[:len(b.typedDynamic):len(b.typedDynamic)],
		dynByArtifact: b.dynByArtifact, dynByGroup: b.dynByGroup, pomImports: b.pomImports}
	if v.importsTouched {
		// The pom's imports, with the places a profile's entry takes laid
		// over them; the extra ones are filed after them (add).
		over := &pomImports{base: b.pomImports}
		for j, e := range v.replace {
			if !e.importish() {
				continue
			}
			n := b.pomImports.numberAt(j)
			if over.over == nil {
				over.over = map[int]pomImportOver{}
			}
			over.over[n] = pomImportOver{j, e.importKey()}
		}
		idx.pomImports = over
	}
	for k, e := range v.extra {
		idx.add(len(v.base.managed)+k, e)
	}
	v.idx = idx
	return idx
}

type pomParentRef struct {
	group, artifact, version string
	// relativePath is where the child says its parent is; "../pom.xml"
	// when the element is absent. inTree is false for an EMPTY element,
	// which is Maven's way of saying "resolve it from a repository".
	relativePath string
	inTree       bool
}

type pomManaged struct {
	group, artifact, version string
	// isImport: the entry's type is written pom and its scope import, so it
	// is a BOM import in every model.
	isImport bool
	// typ and classifier are the entry's <type> and <classifier> as
	// written: with the group and the artifact they are what it manages
	// (pomDepKind).
	typ, classifier string
	// scope is the entry's <scope> as written ("" for none): what tells an
	// import (maybeImport), and the scope the entry gives a dependency
	// that writes none (mvnEffective.entryScope). The text is the pom's
	// own, so what is kept of it is bounded by the size of the file. An
	// entry of a pom fetched from a repository has it only where it may
	// make the entry an import (importScope: what the stored extract
	// keeps); the scope such an entry gives a dependency is not decided
	// (entryScope).
	scope string
}

// importScope is the entry's scope where it may be what makes the entry an
// import (maybeImport), and "" otherwise: what the stored extract of a
// fetched pom keeps of it (RemoteManaged.Scope), unchanged since the extract
// took its shape.
func (e pomManaged) importScope() string {
	if !e.maybeImport() {
		return ""
	}
	return e.scope
}

// maybeImport reports an entry that is an import in a model where its type
// and scope, one of them written with a reference, interpolate to pom and
// import, and an entry of dependencyManagement where they do not. Maven
// imports by the model as interpolated (probes O to O3 of the whole-program
// review: a type ${bt} that is pom, with scope import, is followed); which
// it is, is decided for each model (mvnEffective.importIs).
func (e pomManaged) maybeImport() bool {
	if e.isImport || !strings.Contains(e.typ+e.scope, "${") {
		return false
	}
	return (e.typ == "pom" || strings.Contains(e.typ, "${")) && (e.scope == "import" || strings.Contains(e.scope, "${"))
}

// importish reports an entry that is, or may be, an import: what is filed
// among a pom's imports.
func (e pomManaged) importish() bool { return e.isImport || e.maybeImport() }

// importKey is an import's coordinates written out, "group:artifact:version",
// by which what is learnt of it is kept for every model; "" when they hold a
// reference, or when the entry is an import only in some models
// (maybeImport), whose fate is the model's.
func (e pomManaged) importKey() string {
	if e.maybeImport() || strings.Contains(e.group+e.artifact+e.version, "${") {
		return ""
	}
	return e.group + ":" + e.artifact + ":" + e.version
}

type xmlPom struct {
	GroupID    string `xml:"groupId"`
	ArtifactID string `xml:"artifactId"`
	Version    string `xml:"version"`
	Parent     *struct {
		GroupID      string  `xml:"groupId"`
		ArtifactID   string  `xml:"artifactId"`
		Version      string  `xml:"version"`
		RelativePath *string `xml:"relativePath"`
	} `xml:"parent"`
	Properties struct {
		Entries []struct {
			XMLName xml.Name
			Value   string `xml:",chardata"`
		} `xml:",any"`
	} `xml:"properties"`
	Managed      []xmlPomDependency `xml:"dependencyManagement>dependencies>dependency"`
	Repositories []struct {
		URL string `xml:"url"`
	} `xml:"repositories>repository"`
	PluginRepositories []struct {
		URL string `xml:"url"`
	} `xml:"pluginRepositories>pluginRepository"`
	Modules []string `xml:"modules>module"`
	// The fields of the model a ${project.*} reference can name and a
	// version can be written with (mvnModelFields).
	Name          *string `xml:"name"`
	Packaging     *string `xml:"packaging"`
	Description   *string `xml:"description"`
	InceptionYear *string `xml:"inceptionYear"`
	ModelVersion  *string `xml:"modelVersion"`
	// The elements inherited whole (mvnFieldObject) are read as elements,
	// so that one written without the field is told from one not written.
	Organization *struct {
		Name *string `xml:"name"`
		URL  *string `xml:"url"`
	} `xml:"organization"`
	Scm *struct {
		Tag *string `xml:"tag"`
	} `xml:"scm"`
	IssueManagement *struct {
		System *string `xml:"system"`
	} `xml:"issueManagement"`
	CIManagement *struct {
		System *string `xml:"system"`
	} `xml:"ciManagement"`
	Prerequisite *string `xml:"prerequisites>maven"`
	FinalName    *string `xml:"build>finalName"`
	Licenses     []struct {
		Name *string `xml:"name"`
	} `xml:"licenses>license"`
	Profiles []struct {
		ID         string            `xml:"id"`
		Activation *xmlPomActivation `xml:"activation"`
		Properties struct {
			Entries []struct {
				XMLName xml.Name
				Value   string `xml:",chardata"`
			} `xml:",any"`
		} `xml:"properties"`
		Managed      []xmlPomDependency `xml:"dependencyManagement>dependencies>dependency"`
		Dependencies []xmlPomDependency `xml:"dependencies>dependency"`
		Modules      []string           `xml:"modules>module"`
	} `xml:"profiles>profile"`
}

// xmlPomDependency is one <dependency> of a pom, as written: a declaration,
// or an entry of dependencyManagement.
type xmlPomDependency struct {
	GroupID    string `xml:"groupId"`
	ArtifactID string `xml:"artifactId"`
	Version    string `xml:"version"`
	Type       string `xml:"type"`
	Classifier string `xml:"classifier"`
	Scope      string `xml:"scope"`
}

// managed is the dependencyManagement entry d writes, its scope with it.
func (d xmlPomDependency) managed() pomManaged {
	return pomManaged{group: mvnTrim(d.GroupID), artifact: mvnTrim(d.ArtifactID), version: mvnTrim(d.Version),
		isImport: mvnTrim(d.Scope) == "import" && mvnTrim(d.Type) == "pom",
		typ:      mvnTrim(d.Type), classifier: mvnTrim(d.Classifier), scope: mvnTrim(d.Scope)}
}

// model reads and parses the pom at path once. nil: it is outside the
// clone, is not a regular file (a symlink is refused), or could not be read
// or parsed.
func (t *pomTree) model(path string) *pomModel {
	path = filepath.Clean(path)
	if m, seen := t.models[path]; seen {
		return m
	}
	t.models[path] = nil
	if !regularBuildFile(t.root, path) {
		if buildFileTooLarge(path) {
			t.warn("a pom of the tree is larger than a pom is, and was not read: what it says is not known", path, errBuildFileTooLarge)
		}
		t.noteUnread(path, "")
		return nil
	}
	content, err := ReadManifest(path)
	if err != nil {
		t.warn("a pom of the tree could not be read: what it says is not known", path, err)
		t.noteUnread(path, "")
		return nil
	}
	m, err := decodePom(string(content), path)
	if err != nil {
		t.warn("a pom of the tree could not be parsed: what it says is not known", path, err)
		t.noteUnread(path, string(content))
		return nil
	}
	t.models[path] = m
	return m
}

// pomUnread is a file of the clone that is there, was looked at as a pom, and
// could not be read: it is a link, is not a regular file, is larger than a
// pom is, or does not parse. head is the start of its text when that could
// be had; the coordinates are what can be made out of it, each "" when it
// cannot (identify).
type pomUnread struct {
	path                     string
	head                     string
	identified               bool
	group, artifact, version string
}

// pomUnreadHead is how much of a pom that could not be read is looked at for
// its own coordinates, which a pom states before anything long.
const pomUnreadHead = 64 << 10

// noteUnread records that the file at path exists inside the clone and was
// not read. content is its text when it was read and did not parse.
func (t *pomTree) noteUnread(path, content string) {
	if rel, err := filepath.Rel(t.root, path); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return // not a file of this clone: nothing is said of what is outside it
	}
	info, err := os.Lstat(path)
	if err != nil || info.IsDir() {
		return // there is no such file: a pom that is absent is not one that could not be read
	}
	if len(content) > pomUnreadHead {
		content = content[:pomUnreadHead]
	}
	if content == "" && info.Mode().IsRegular() && regularFileInClone(t.root, path) {
		// Too large to read whole: its start, which is where a pom says what
		// it is.
		if f, err := os.Open(path); err == nil {
			head := make([]byte, pomUnreadHead)
			n, _ := io.ReadFull(f, head)
			f.Close()
			content = string(head[:n])
		}
	}
	u := &pomUnread{path: path, head: content}
	t.unread[path] = u
	*t.unreadList = append(*t.unreadList, u)
}

// identify makes out what it can of an unread pom's own coordinates from its
// start: the project's artifactId, and its groupId and version or, where it
// states none, its parent's. Whatever cannot be made out stays "".
func (u *pomUnread) identify() {
	if u.identified {
		return
	}
	u.identified = true
	head := pomXML10(u.head)
	dec := xml.NewDecoder(strings.NewReader(head))
	dec.Strict = false
	dec.CharsetReader = func(_ string, in io.Reader) (io.Reader, error) { return in, nil }
	var stack []string
	var parentGroup, parentVersion string
	for {
		tok, err := dec.Token()
		if err != nil {
			break
		}
		switch e := tok.(type) {
		case xml.StartElement:
			stack = append(stack, e.Name.Local)
		case xml.EndElement:
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		case xml.CharData:
			text := mvnTrim(string(e))
			if text == "" || len(stack) < 2 || stack[0] != "project" {
				continue
			}
			switch {
			case len(stack) == 2 && stack[1] == "groupId":
				u.group = text
			case len(stack) == 2 && stack[1] == "artifactId":
				u.artifact = text
			case len(stack) == 2 && stack[1] == "version":
				u.version = text
			case len(stack) == 3 && stack[1] == "parent" && stack[2] == "groupId":
				parentGroup = text
			case len(stack) == 3 && stack[1] == "parent" && stack[2] == "version":
				parentVersion = text
			}
		}
	}
	if u.group == "" {
		u.group = parentGroup
	}
	if u.version == "" {
		u.version = parentVersion
	}
}

// unreadAt reports a file of the clone at path that is there and was not
// read as a pom.
func (t *pomTree) unreadAt(path string) bool {
	_, is := t.unread[filepath.Clean(path)]
	return is
}

// couldBeUnread reports whether a pom of the clone that could not be read
// may be the one with these coordinates: by what can be made out of it, it
// is that artifact, and its group and version are those or cannot be made
// out. A pom of which nothing can be made out may be any.
//
// The unread poms are filed once by what was made out of them, a part that
// was not made out filed as "any" (unreadKey), and a question looks its
// eight ways of being answered up. (Round 9: every question read the whole
// list, 16,000 questions over 16,000 unread poms in ten seconds.)
func (t *pomTree) couldBeUnread(group, artifact, version string) bool {
	if t.unreadBy == nil {
		t.unreadBy = map[string]bool{}
	}
	// The ones noted since the last question: each is filed once.
	for ; t.unreadFiled < len(*t.unreadList); t.unreadFiled++ {
		u := (*t.unreadList)[t.unreadFiled]
		u.identify()
		made := func(s string) string {
			if s == "" || strings.Contains(s, "${") {
				return unreadAny
			}
			return s
		}
		t.unreadBy[unreadKey(made(u.artifact), made(u.group), made(u.version))] = true
	}
	for _, a := range []string{artifact, unreadAny} {
		for _, g := range []string{group, unreadAny} {
			for _, v := range []string{version, unreadAny} {
				if t.unreadBy[unreadKey(a, g, v)] {
					return true
				}
			}
		}
	}
	return false
}

// unreadAny stands for a coordinate of an unread pom that could not be made
// out; no coordinate holds the byte.
const unreadAny = "\x00"

func unreadKey(artifact, group, version string) string {
	return artifact + "\x01" + group + "\x01" + version
}

// pomXML10 is a pom's text with an XML 1.1 declaration read as 1.0. Go's
// decoder refuses 1.1, and nothing a pom says depends on which it is.
// Maven 3.10.3 does not read such a pom: for a project pom that declares
// 1.1 it prints "only 1.0 is supported as <?xml version not '1.1'" and
// builds nothing. The pom is read here all the same, for what its text
// declares.
func pomXML10(content string) string {
	// Behind a byte-order mark too (round 9: the mark is not white space,
	// and the declaration after it was not looked at).
	content = strings.TrimPrefix(content, "\ufeff")
	start := strings.Index(content, "<?xml")
	if start < 0 || strings.TrimSpace(content[:start]) != "" {
		return content
	}
	end := strings.Index(content[start:], "?>")
	if end < 0 {
		return content
	}
	decl := content[start : start+end]
	for _, q := range []string{`"`, `'`} {
		if at := strings.Index(decl, "version="+q+"1.1"+q); at >= 0 {
			return content[:start+at] + "version=" + q + "1.0" + q + content[start+at+len("version=")+5:]
		}
	}
	return content
}

// pomCharsetReader reads a pom in the encoding its declaration names, as
// Maven does (round 8: every label was passed through as if it were UTF-8,
// and a pom in ISO-8859-1 with one accented letter did not parse). UTF-8 and
// UTF-16 arrive decoded already (ReadManifest). The single-byte encodings
// poms are written in are decoded here: ISO-8859-1, Windows-1252 and
// US-ASCII. Any other label is taken to agree with ASCII, as nearly every
// encoding a pom could name does, and is refused at the first byte that is
// not ASCII: what that byte means is not known.
func pomCharsetReader(label string, in io.Reader) (io.Reader, error) {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "", "utf-8", "utf8", "utf-16", "utf-16le", "utf-16be", "utf16", "ucs-2", "iso-10646-ucs-2":
		return in, nil
	case "iso-8859-1", "iso8859-1", "iso_8859-1", "iso8859_1", "latin1", "latin-1", "l1", "iso-ir-100", "cp819", "ibm819", "csisolatin1":
		return &pomByteReader{in: in, decode: func(b byte) (rune, bool) { return rune(b), true }}, nil
	case "windows-1252", "cp1252", "cp-1252", "x-cp1252", "ms-ansi":
		return &pomByteReader{in: in, decode: func(b byte) (rune, bool) {
			if b >= 0x80 && b <= 0x9f {
				if r := pomWindows1252[b-0x80]; r != 0 {
					return r, true
				}
				return 0xFFFD, true // five bytes the encoding leaves undefined
			}
			return rune(b), true
		}}, nil
	case "us-ascii", "ascii", "ansi_x3.4-1968", "iso646-us", "646":
		return &pomByteReader{in: in, decode: func(b byte) (rune, bool) {
			if b >= 0x80 {
				return 0xFFFD, true // not ASCII: Maven's reader replaces it too
			}
			return rune(b), true
		}}, nil
	}
	return &pomByteReader{in: in, label: label, decode: func(b byte) (rune, bool) { return rune(b), b < 0x80 }}, nil
}

// pomWindows1252 are the characters of bytes 0x80 to 0x9F in Windows-1252; 0
// where the encoding defines none.
var pomWindows1252 = [32]rune{
	0x20AC, 0, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0, 0x017D, 0,
	0, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014, 0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0, 0x017E, 0x0178,
}

// pomByteReader turns a stream in a single-byte encoding into UTF-8.
type pomByteReader struct {
	in      io.Reader
	label   string
	decode  func(byte) (rune, bool)
	pending []byte
	err     error
}

func (r *pomByteReader) Read(p []byte) (int, error) {
	for len(r.pending) == 0 && r.err == nil {
		raw := make([]byte, 4096)
		n, err := r.in.Read(raw)
		for _, b := range raw[:n] {
			c, ok := r.decode(b)
			if !ok {
				r.err = fmt.Errorf("the pom declares the encoding %q, which this reader does not have, and holds a byte that is not ASCII", r.label)
				break
			}
			r.pending = utf8.AppendRune(r.pending, c)
		}
		if err != nil && r.err == nil {
			r.err = err
		}
	}
	if len(r.pending) == 0 {
		return 0, r.err
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

// decodePom reads one pom document into what it says, as written.
func decodePom(content, path string) (*pomModel, error) {
	var x xmlPom
	dec := xml.NewDecoder(strings.NewReader(pomXML10(content)))
	dec.CharsetReader = pomCharsetReader
	// The entities Maven's pom reader defines (mvn_entities.go).
	dec.Entity = mavenXMLEntities
	if err := dec.Decode(&x); err != nil {
		return nil, err
	}
	m := &pomModel{path: path, group: mvnTrim(x.GroupID), artifact: mvnTrim(x.ArtifactID),
		version: mvnTrim(x.Version), props: map[string]string{}}
	field := func(name string, v *string) {
		if v != nil {
			if m.fields == nil {
				m.fields = map[string]string{}
			}
			m.fields[name] = mvnTrim(*v)
		}
	}
	for name, v := range map[string]*string{"name": x.Name, "packaging": x.Packaging, "description": x.Description,
		"inceptionYear": x.InceptionYear, "modelVersion": x.ModelVersion, "prerequisites.maven": x.Prerequisite,
		"build.finalName": x.FinalName} {
		field(name, v)
	}
	// An element inherited whole is marked written (the empty text under
	// its own name), beside the fields it writes.
	written := ""
	if o := x.Organization; o != nil {
		field("organization", &written)
		field("organization.name", o.Name)
		field("organization.url", o.URL)
	}
	if o := x.Scm; o != nil {
		field("scm", &written)
		field("scm.tag", o.Tag)
	}
	if o := x.IssueManagement; o != nil {
		field("issueManagement", &written)
		field("issueManagement.system", o.System)
	}
	if o := x.CIManagement; o != nil {
		field("ciManagement", &written)
		field("ciManagement.system", o.System)
	}
	if len(x.Licenses) > 0 {
		field("licenses", &written)
	}
	for i, l := range x.Licenses {
		field(fmt.Sprintf("licenses[%d].name", i), l.Name)
	}
	if p := x.Parent; p != nil {
		ref := &pomParentRef{group: mvnTrim(p.GroupID), artifact: mvnTrim(p.ArtifactID),
			version: mvnTrim(p.Version), relativePath: "../pom.xml", inTree: true}
		if p.RelativePath != nil {
			ref.relativePath = mvnTrim(*p.RelativePath)
			ref.inTree = ref.relativePath != ""
		}
		m.parent = ref
	}
	for _, e := range x.Properties.Entries {
		m.props[e.XMLName.Local] = mvnTrim(e.Value)
	}
	for _, d := range x.Managed {
		m.managed = append(m.managed, d.managed())
	}
	for _, r := range x.Repositories {
		if d, ok := classifyDeclaredRepository(r.URL, RepositoryForDependencies); ok {
			m.repositories = append(m.repositories, d)
		}
	}
	for _, r := range x.PluginRepositories {
		if d, ok := classifyDeclaredRepository(r.URL, RepositoryForPlugins); ok {
			m.repositories = append(m.repositories, d)
		}
	}
	m.fetchable = fetchableDeclared([]*pomModel{m})
	for _, d := range m.repositories {
		if repositoryUnasked(d) {
			m.unasked = true
		}
	}
	for _, mod := range x.Modules {
		if mod = mvnTrim(mod); mod != "" {
			m.modules = append(m.modules, mod)
		}
	}
	// Which profiles are part of the build is decided where the pom is
	// used, with the build's context (profileStates: mvn_stages.go): a
	// <file> activation of a parent's profile is decided in the directory
	// of the pom that inherits from it. What each profile holds is kept
	// here as written. (Round 9: 0.29.215 withheld every version a pom manages when
	// ANY profile of it, active or not, managed the artifact, imported a
	// BOM or wrote a coordinate as a property: one row in nine of a corpus,
	// where the default build gives what was stored before. Until 0.29.277
	// a profile was on exactly when it was active by default.)
	for _, pr := range x.Profiles {
		if len(pr.Managed) > 0 {
			m.profileManagement = true
		}
		p := pomProfile{id: mvnTrim(pr.ID)}
		for _, e := range pr.Properties.Entries {
			p.props = append(p.props, pomProperty{name: e.XMLName.Local, value: mvnTrim(e.Value)})
		}
		for _, d := range pr.Managed {
			p.managed = append(p.managed, d.managed())
		}
		p.deps = len(pr.Dependencies)
		for _, d := range pr.Dependencies {
			if mvnTrim(d.Version) != "" {
				p.declared = append(p.declared, pomKindOf(d.Type, d.Classifier).key(mvnTrim(d.GroupID), mvnTrim(d.ArtifactID)))
			}
		}
		for _, mod := range pr.Modules {
			if mod = mvnTrim(mod); mod != "" {
				p.modules = append(p.modules, mod)
			}
		}
		act := pr.Activation.activation()
		m.fileActivated = m.fileActivated || act.hasFile
		m.profiles, m.activations = append(m.profiles, p), append(m.activations, act)
	}
	return m, nil
}

func (t *pomTree) debugf(msg, path string, err error) {
	if t.logger != nil {
		t.logger.Debug(msg, "path", path, "error", err)
	}
}

func (t *pomTree) warn(msg, path string, err error) {
	if t.logger != nil {
		t.logger.Warn(msg, "path", path, "error", err)
	}
}

// pomChainLimit bounds a parent chain and a chain of BOM imports. Real
// chains are a handful long; the bound is what ends a cycle.
const pomChainLimit = 32

// chainWhole is chain that also says whether the chain was followed to its
// end: a pom with no parent. It is not when a parent could not be obtained
// (in the tree or from a repository), the chain loops, or it is too long.
//
// unknown is remotePom's for the parent that could not be obtained: why
// what the far end of the chain says is not known, "" when the chain is
// whole or its missing parent is known to exist nowhere.
func (t *pomTree) chainWhole(m *pomModel) (chain []*pomModel, gap, unknown string, whole bool) {
	out := []*pomModel{m}
	// A cycle of parents ends at pomChainLimit and nowhere sooner (round 7).
	// Two guards used to end one at the first pom met twice, each covered
	// by the other and by the limit, so that no test could tell either was
	// there; and the first of them stopped at a relativePath that led back
	// to a pom already in the chain BEFORE its coordinates were compared,
	// where Maven, finding the coordinates do not match, asks a repository.
	// The chain of a cycle is the cycle repeated, which answers every
	// question as its first turn does, and is never whole.
	cur := m
	for cur.parent != nil && len(out) < pomChainLimit {
		p, unread := t.parentAtItsPlace(cur)
		if unread {
			// The file the child points at is there and could not be read.
			// It is the parent for all that is known, and what it says is
			// not (treated as absent, the repositories answer "not found"
			// and a later BOM's version is stored).
			return out, model.VersionReasonInheritedLookupFailed, model.VersionReasonInheritedLookupFailed, false
		}
		if p == nil {
			// Not at the place the child names (or the child names none):
			// among the poms of the clone by its coordinates, as Maven finds
			// a parent that is part of the build, and otherwise on a
			// repository (obtain).
			found, reason, unknown := t.obtainParent(cur.parent.group, cur.parent.artifact, cur.parent.version, chainAsker(out))
			if found == nil {
				return out, reason, unknown, false
			}
			p = found
		}
		out = append(out, p)
		cur = p
	}
	if cur.parent != nil {
		// The bound was reached with a parent still to follow: the chain is
		// longer than is read, or it is a cycle (which Maven refuses to
		// build). Its far end was never asked for, and what it says is not
		// known (round 8: nothing was said, and a BOM's version was taken
		// from behind it).
		return out, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound, false
	}
	// The loop ended at a pom with no parent: whole. (Until 0.29.214 a chain
	// of exactly pomChainLimit poms that ended was called not whole: the
	// count was compared and not the end.)
	return out, "", "", true
}

// parentAtItsPlace is the parent of child where the child says it is: the
// pom at its relativePath (a directory means the pom.xml in it), when that
// pom has the coordinates the child names. unread: the file there is a pom
// that could not be read. Neither: the parent is not at that place, or the
// child names no place (an empty <relativePath/>) or no parent. Nothing is
// asked of a repository.
func (t *pomTree) parentAtItsPlace(child *pomModel) (p *pomModel, unread bool) {
	if child.parent == nil || !child.parent.inTree {
		return nil, false
	}
	at := filepath.Join(filepath.Dir(child.path), filepath.FromSlash(child.parent.relativePath))
	if info, err := os.Lstat(at); err == nil && info.IsDir() {
		at = filepath.Join(at, "pom.xml")
	}
	at = filepath.Clean(at)
	// Verified by coordinates. The parent's own group and version may be
	// inherited from ITS parent; what it states must agree.
	c := t.model(at)
	switch {
	case c != nil && c.artifact == child.parent.artifact &&
		(c.group == "" || c.group == child.parent.group) &&
		(c.version == "" || strings.Contains(c.version, "${") || c.version == child.parent.version):
		return c, false
	case c == nil && t.unreadAt(at):
		return nil, true
	}
	return nil, false
}

// obtain is the pom with these coordinates that is not at a place a pom
// names: the ONE pom of the asker's own build that has them (Maven resolves
// a parent or an imported BOM that is part of the build from the build:
// byCoordinates says what a build is), and otherwise the one a repository
// has. It is the one way a pom is found by its
// coordinates, for a parent, an import and a Gradle platform (which no pom
// names, and which is therefore only ever a repository's).
//
// reason is why there is none; unknown is not "" when what the pom says is
// NOT KNOWN (remotePom): no repository answered for it, or it was not asked
// for, or
//
//   - the asker's build holds two poms with the coordinates: neither is
//     chosen (SR-6), and a repository's would be a third candidate, so none
//     is asked;
//   - every repository answered "not found", and the clone holds a pom that
//     could not be read and that, by what can be made out of it, may be this
//     one (couldBeUnread);
//   - every repository ASKED answered "not found", and the build that asks
//     declares a repository that is never asked (repositoryUnasked).
func (t *pomTree) obtain(group, artifact, version string, from pomAsker) (m *pomModel, reason, unknown string) {
	if !t.pathOnly {
		in, ambiguous := t.byCoordinates(group, artifact, version, from.from, from.reading)
		if ambiguous {
			return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
		}
		if in != nil {
			return in, "", ""
		}
	}
	m, reason, unknown = t.remotePom(group, artifact, version, from.declared)
	if m != nil || unknown != "" || t.pathOnly {
		return m, reason, unknown
	}
	// A Gradle platform (no pom asks) is never a pom of the clone, so one
	// that could not be read cannot be it.
	if from.from != "" && t.couldBeUnread(group, artifact, version) {
		return nil, model.VersionReasonInheritedLookupFailed, model.VersionReasonInheritedLookupFailed
	}
	if t.remote != nil && from.unasked != nil && from.unasked() {
		return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
	}
	return m, reason, unknown
}

// mvnParentNotOnARepositoryIsTakenFromTheBuild is the decision (PROVISIONAL)
// for a parent that is not at the place its child names and that no
// repository gave: Maven refuses such a build (probes PR1 to PR3: it asks
// its repositories and never the build), so the tool has no answer; the
// reader takes the one pom of the build with the coordinates, which is what
// it took before the stages.
const mvnParentNotOnARepositoryIsTakenFromTheBuild = true

// obtainUnasked is obtain for a question that may ask no repository (the
// question for a scope, mvnAsk.forScope): the ONE pom of the asker's build
// that has the coordinates, when it is read from files alone
// (readFromFilesAlone). Any other is not known to that question, and both
// reasons say so: a pom of a repository, coordinates no pom has or two
// have, and a pom of the clone whose model needs a repository. Nothing is
// asked, and nothing the walk remembers of a repository's answers is read.
func (t *pomTree) obtainUnasked(group, artifact, version string, from pomAsker) (m *pomModel, reason, unknown string) {
	in, _ := t.byCoordinates(group, artifact, version, from.from, from.reading)
	if in == nil || !t.readFromFilesAlone(in) {
		return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
	}
	return in, "", ""
}

// readFromFilesAlone reports that working out the parents of the pom m
// (chainWhole) asks no repository: each parent is at the place its child
// names, up to a pom with no parent, a parent file that cannot be read
// (which ends the chain there, unasked) or the length a chain is followed
// to. A parent that is not at its place is asked of the repositories
// before the build's own pom is taken (obtainParent). Worked out once for
// each pom asked about: one entry a pom, and a climb of pomChainLimit
// steps at most.
func (t *pomTree) readFromFilesAlone(m *pomModel) bool {
	if answer, done := t.filesAlone[m]; done {
		return answer
	}
	answer := true
	cur := m
	for n := 1; cur.parent != nil && n < pomChainLimit; n++ {
		p, unread := t.parentAtItsPlace(cur)
		if unread {
			break
		}
		if p == nil {
			answer = false
			break
		}
		cur = p
	}
	if t.filesAlone == nil {
		t.filesAlone = map[*pomModel]bool{}
	}
	t.filesAlone[m] = answer
	return answer
}

// obtainParent is the parent pom with these coordinates that is NOT at the
// place its child names. Maven resolves it from a repository and does not
// look among the poms of the build (probes PR1 to PR4, I8): so a
// repository's is taken when one has it, and the build's only by the
// decision above.
func (t *pomTree) obtainParent(group, artifact, version string, from pomAsker) (m *pomModel, reason, unknown string) {
	m, reason, unknown = t.remotePom(group, artifact, version, from.declared)
	if m != nil || t.pathOnly {
		return m, reason, unknown
	}
	// Only when no repository HAS it: a lookup that failed, a repository that
	// may not be fetched from and the walk's limit on requests leave the
	// parent not obtained, with that reason. (A coordinate no request can be
	// made for, a snapshot or a range, and a walk with no source, are "on no
	// repository that is read".)
	if reason == model.VersionReasonInheritedLookupFailed || reason == model.VersionReasonInheritedRepositoryRefused {
		return nil, reason, unknown
	}
	if mvnParentNotOnARepositoryIsTakenFromTheBuild {
		in, ambiguous := t.byCoordinates(group, artifact, version, from.from, from.reading)
		if ambiguous {
			return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
		}
		if in != nil {
			return in, "", ""
		}
	}
	if unknown != "" {
		return nil, reason, unknown
	}
	if from.from != "" && t.couldBeUnread(group, artifact, version) {
		return nil, model.VersionReasonInheritedLookupFailed, model.VersionReasonInheritedLookupFailed
	}
	if t.remote != nil && from.unasked != nil && from.unasked() {
		return nil, model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound
	}
	return nil, reason, unknown
}

// pomInterpolatedLimit bounds what an interpolation may produce. Every
// value interpolated here is a coordinate, a version or a repository
// address, and none longer than pkgid.MaxNameBytes can be stored or keyed
// (the figure is the database's own index-entry bound). The passes are
// bounded too, but passes do not bound size: a property that is another
// one twenty times over, five levels deep, is 3.2 MB after five passes (a
// 1,290-byte pom with forty repetitions allocated 3.7 GB; review round 1).
const pomInterpolatedLimit = pkgid.MaxNameBytes

// pomSubstitutePasses bounds how deep a chain of properties is followed:
// a property whose value names another, ten times over.
const pomSubstitutePasses = 10

// pomSubstitute is THE substitution of ${name} references in a pom, for
// the reader of a pom's text (pomProps.resolve) and the stages'
// (mvnEffective.value). resolve answers for a name; a reference it does
// not know is left as written.
//
// What it builds is bounded WHILE it is built (0.29.209): the moment the
// output would pass pomInterpolatedLimit, s is returned as it was given,
// still holding its references, which every caller reads as unresolved.
// Before, the tree's reader looked at the bound after each whole pass (one
// pass over 4,000 references to a 50 KB property is 200 MB), and the file's
// reader had none (a 78 KB pom built an 80 MB version). A string already
// longer than the bound is not a coordinate or a version and is returned
// untouched. The cost of a call is at most the passes times the bound.
func pomSubstitute(s string, resolve func(name string) (string, bool)) string {
	if len(s) > pomInterpolatedLimit || !strings.Contains(s, "${") {
		return s
	}
	// Each name is resolved once for this call: resolving walks a chain of
	// up to pomChainLimit poms, and a value that names one property five
	// hundred times, through ten passes, walked it for each (review round
	// 6: 9 microseconds for each byte of pom read). The first answer is
	// held in place and a map is made only for a second name, so the usual
	// string, with one reference, allocates nothing for it. Nothing is kept
	// beyond the call: an effective model holds its chain, never a copy of
	// what the chain says.
	var (
		firstName, firstValue string
		firstOK, haveFirst    bool
		others                map[string]pomSubstituted
	)
	inner := resolve
	resolve = func(name string) (string, bool) {
		if haveFirst && name == firstName {
			return firstValue, firstOK
		}
		if a, ok := others[name]; ok {
			return a.value, a.ok
		}
		v, ok := inner(name)
		if !haveFirst {
			firstName, firstValue, firstOK, haveFirst = name, v, ok, true
			return v, ok
		}
		if others == nil {
			others = map[string]pomSubstituted{}
		}
		others[name] = pomSubstituted{v, ok}
		return v, ok
	}
	original := s
	for pass := 0; pass < pomSubstitutePasses && strings.Contains(s, "${"); pass++ {
		var sb strings.Builder
		changed, over := false, false
		write := func(piece string) {
			if sb.Len()+len(piece) > pomInterpolatedLimit {
				over = true
				return
			}
			sb.WriteString(piece)
		}
		for i := 0; i < len(s) && !over; {
			at := strings.Index(s[i:], "${")
			if at < 0 {
				write(s[i:])
				break
			}
			write(s[i : i+at])
			start := i + at
			end := strings.IndexByte(s[start:], '}')
			if end < 0 {
				write(s[start:])
				break
			}
			name := s[start+2 : start+end]
			if name == "" || strings.ContainsAny(name, "${") {
				// Not a reference ("${a${b}}": the inner one is, and is
				// found next).
				write("${")
				i = start + 2
				continue
			}
			ref := s[start : start+end+1]
			if v, ok := resolve(name); ok && v != ref {
				write(v)
				changed = true
			} else {
				write(ref)
			}
			i = start + end + 1
		}
		if over {
			return original
		}
		if !changed {
			break
		}
		s = sb.String()
	}
	return s
}

// pomSubstituted is one name's answer within one substitution.
type pomSubstituted struct {
	value string
	ok    bool
}

// byCoordinates returns the one pom with these coordinates in the build of
// the pom at from, the pom that names them; nil when there is none or more
// than one (SR-6: neither is chosen). ambiguous says which: more than one.
//
// A build is the poms joined by <modules> entries (buildOf). That is what
// Maven resolves by coordinates without a repository: the projects of the
// build being run. A pom of the clone that is no part of the asker's build
// is not a candidate, whatever coordinates it gives itself (round 9: a test
// fixture that called itself spring-boot-starter-parent:3.2.4 was taken for
// the published one, and its versions stored). So a pom FETCHED from a
// repository (from is "remote:...", which is the path of no pom of the
// clone and so in no build of it) finds nothing in the clone.
//
// from is "" for a Gradle platform or mavenBom, which no pom names. Gradle
// asks its repositories for those coordinates and reads no pom.xml of the
// checkout for them, so there is no build of the clone to look in and
// nothing of the clone is taken (until 0.29.216 any one pom of the clone
// with the coordinates was: a fixture's, like a parent's before rule A).
//
// reading is the pom whose model is being built (the first of the chain the
// naming pom is in), "" when there is none. When the naming pom is a pom of
// the clone, the build of the pom being read is looked in too (0.29.217,
// review round 10): a parent reached by relativePath that no pom lists as a
// module is a build of its own by the rule above, and the BOM it imports
// from the reactor its child is built in was not found (0.29.214 and
// 0.29.215 found it). A fetched pom still finds nothing in the clone.
func (t *pomTree) byCoordinates(group, artifact, version, from, reading string) (m *pomModel, ambiguous bool) {
	if from == "" || group == "" || artifact == "" || version == "" || strings.Contains(group+artifact+version, "${") {
		return nil, false
	}
	t.indexTree()
	own, isOwn := t.buildOf[filepath.Clean(from)]
	if !isOwn {
		return nil, false
	}
	read, isRead := "", false
	if reading != "" {
		read, isRead = t.buildOf[filepath.Clean(reading)]
	}
	var one string
	n := 0
	for _, path := range t.byCoord[group+":"+artifact+":"+version] {
		if b := t.buildOf[path]; b == own || (isRead && b == read) {
			one = path
			n++
		}
	}
	if n != 1 {
		return nil, n > 1
	}
	return t.model(one), false
}

// pomActiveByDefault reads an <activeByDefault> value as Maven does a
// boolean: "true" in any case, with space around it (0.29.217: both of the
// pom readers ask here; "TRUE" was read as not active).
func pomActiveByDefault(v string) bool { return strings.EqualFold(mvnTrim(v), "true") }

// inClone reports whether any pom of the clone gives itself these
// coordinates, in whatever build.
func (t *pomTree) inClone(group, artifact, version string) bool {
	t.indexTree()
	return len(t.byCoord[group+":"+artifact+":"+version]) > 0
}

// modulePom is the pom a <module> entry of the pom at path names: the file
// itself, or the pom.xml of the directory.
func modulePom(path, mod string) string {
	target := filepath.Join(filepath.Dir(path), filepath.FromSlash(mod))
	if info, err := os.Lstat(target); (err == nil && info.IsDir()) || !strings.HasSuffix(strings.ToLower(mod), ".xml") {
		target = filepath.Join(target, "pom.xml")
	}
	return filepath.Clean(target)
}

// modulesOf are the modules of the build m is the pom of: its own <modules>
// entries and those of its profiles that are on in its own directory
// (0.29.277: a default profile's modules are modules of the default build).
// A profile whose state is not determined adds none.
func (t *pomTree) modulesOf(m *pomModel) []string {
	if strings.HasPrefix(m.path, "remote:") {
		return m.modules
	}
	return t.stagedModules(m)
}

// indexBuilds fills buildOf from the <modules> entries of the poms read.
// The name of a build is the first of its poms' paths in byte order, so it
// does not depend on the order the poms were read in.
func (t *pomTree) indexBuilds() {
	t.buildOf = map[string]string{}
	var find func(string) string
	find = func(p string) string {
		up, ok := t.buildOf[p]
		if !ok || up == p {
			t.buildOf[p] = p
			return p
		}
		root := find(up)
		t.buildOf[p] = root
		return root
	}
	for _, p := range t.pomFiles {
		find(p)
		m := t.model(p)
		if m == nil {
			continue
		}
		for _, mod := range t.modulesOf(m) {
			if t.moduleListed == nil {
				t.moduleListed = map[string]bool{}
			}
			t.moduleListed[modulePom(p, mod)] = true
			a, b := find(p), find(modulePom(p, mod))
			if a > b {
				a, b = b, a
			}
			t.buildOf[b] = a
		}
	}
	for p := range t.buildOf {
		find(p)
	}
}

// indexTree reads every pom.xml of the clone once: pomFiles lists them (the
// ones that do not parse too) and byCoord maps coordinates to those that do.
func (t *pomTree) indexTree() {
	if t.byCoord == nil {
		t.byCoord = map[string][]string{}
		_ = filepath.Walk(t.root, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.Mode()&os.ModeSymlink != 0 {
				return nil
			}
			if info.IsDir() {
				switch filepath.Base(path) {
				case "vendor", "node_modules", ".git":
					return filepath.SkipDir
				case ".mvn":
					// A directory with a .mvn is one a build may be started
					// in with a command line of its own.
					t.mvnDirs = append(t.mvnDirs, filepath.Dir(filepath.Clean(path)))
					return filepath.SkipDir
				}
				return nil
			}
			if filepath.Base(path) != "pom.xml" {
				return nil
			}
			t.pomFiles = append(t.pomFiles, filepath.Clean(path))
			t.model(path)
			return nil
		})
		// And the poms that are not named pom.xml: a <module> entry may
		// name the module's pom file itself (0.29.277; modulePom), and
		// such a pom is a pom of the build, found by its coordinates as
		// any other is. Each is listed once, so the list grows by no more
		// than the module entries written; a file that is not there, or is
		// not a pom that can be read, is not listed (a module that could
		// not be read is SettleMavenManaged's to report).
		listed := make(map[string]bool, len(t.pomFiles))
		for _, path := range t.pomFiles {
			listed[path] = true
		}
		for i := 0; i < len(t.pomFiles); i++ {
			m := t.model(t.pomFiles[i])
			if m == nil {
				continue
			}
			for _, mod := range t.modulesOf(m) {
				target := modulePom(m.path, mod)
				if listed[target] || filepath.Base(target) == "pom.xml" || t.model(target) == nil {
					continue
				}
				listed[target] = true
				t.pomFiles = append(t.pomFiles, target)
			}
		}
		t.indexBuilds()
		// Each pom's own coordinates, from the tree alone: indexing must not
		// send a request per pom of the tree. A coordinate written as a
		// property is what the pom's own chain makes of it, the chain as far
		// as it is found by relativePath (pathOnly: finding a parent by its
		// coordinates needs the index being built). A pom whose coordinates
		// are still not worked out, because the property is set by a parent
		// that is found only by ITS coordinates, is tried again with the
		// index as it then stands, until a pass works out none (round 9: two
		// passes, the second adding as it went, gave three such levels an
		// answer that depended on the order the directories were walked in).
		// What a pass works out is added when the pass is over, so the order
		// within it decides nothing. A pom's coordinates come from its chain,
		// which is pomChainLimit poms at most, and so are the passes.
		var list []*pomModel
		for _, path := range t.pomFiles {
			if m := t.model(path); m != nil {
				list = append(list, m)
			}
		}
		for pass := 0; pass <= pomChainLimit && len(list) > 0; pass++ {
			only := &pomTree{root: t.root, logger: t.logger, models: t.models, unread: t.unread, unreadList: t.unreadList, byCoord: t.byCoord, pomFiles: t.pomFiles, buildOf: t.buildOf, pathOnly: pass == 0}
			var again []*pomModel
			found := map[string][]string{}
			for _, m := range list {
				only.builds = t.builds
				key, known := only.stagedCoordinates(m)
				if !known {
					// A coordinate of its own that a profile whose state is
					// not determined decides: it is found under none.
					continue
				}
				if strings.Contains(key, "${") {
					again = append(again, m)
					continue
				}
				found[key] = append(found[key], m.path)
			}
			for key, paths := range found {
				t.byCoord[key] = append(t.byCoord[key], paths...)
			}
			if len(again) == len(list) && pass > 0 {
				break
			}
			list = again
		}
	}
}

// read is the roster's reader of a pom of the clone: the pom's own
// declarations, read with the profiles the default build has in this
// directory, and then what the tree knows (settle). A row that names a
// module of the pom's own build is marked so (0.30.4, markReactorModules),
// over the rows as valued.
func (t *pomTree) read(path, content string) []model.LibyearDep {
	deps, asks := t.readStaged(path, content)
	// pomNoReferenceStored changes rows in place, one for one, so asks
	// still says what each row asks the reactor for.
	return t.markReactorModules(path, pomNoReferenceStored(deps), asks)
}

// mvnNeverStoreAReference is the decision (the coordinator's, 2026-11-30;
// the owner may veto it) that a version that still holds a ${reference}
// once it has been interpolated is never stored as a version, on any path
// of the Maven reader (the stages, the reader of a pom by its text, an
// extract stored before the stages): the row is withheld with
// value_not_read. Maven refuses such a build, or the reference is to a
// value this reader does not read (a field of the model it does not model,
// a cycle of properties).
const mvnNeverStoreAReference = true

// pomNoReferenceStored applies mvnNeverStoreAReference to the rows of a pom.
func pomNoReferenceStored(deps []model.LibyearDep) []model.LibyearDep {
	if !mvnNeverStoreAReference {
		return deps
	}
	for i := range deps {
		if strings.Contains(deps[i].Version, "${") {
			deps[i].Version, deps[i].Requirement, deps[i].VersionSource, deps[i].VersionHosts = "", deps[i].Name+":", "", nil
			deps[i].VersionReason = model.VersionReasonValueNotRead
		}
	}
	return deps
}

// Which of a build's uses a declared repository serves.
const (
	RepositoryForDependencies = "dependencies"
	RepositoryForPlugins      = "plugins"
)

// Why a declared repository is recorded and never fetched from.
const (
	// NotFetchedNotHTTPS: the address is not an https URL (http, file, a
	// local path).
	NotFetchedNotHTTPS = "not_https"
	// NotFetchedCredentials: the address carries a user name or password.
	// They are not stored.
	NotFetchedCredentials = "credentials_in_url"
	// NotFetchedUnreadable: the address is built from a variable that could
	// not be read, or is not a URL.
	NotFetchedUnreadable = "unreadable"
	// NotFetchedPluginsOnly: a plugin repository; recorded, and not used
	// for dependencies.
	NotFetchedPluginsOnly = "plugins_only"
	// The Gradle kinds that name no repository to fetch from (0.29.195):
	// the machine's own Maven cache, a directory of files, an Ivy
	// repository (another layout), and JCenter, which was shut down.
	NotFetchedLocal    = "local"
	NotFetchedFlatDir  = "flat_dir"
	NotFetchedIvy      = "ivy"
	NotFetchedShutDown = "shut_down"
)

// DeclaredRepository is one repository a build file names (v0.29.184;
// repo_declared_repositories).
type DeclaredRepository struct {
	ManifestPath string // relative to the clone; set when listed
	// URL is the address with no trailing slash and NO credentials; for an
	// address that could not be read, the text as written.
	URL  string
	Kind string // RepositoryForDependencies or RepositoryForPlugins
	// NotFetched is why it is never fetched from; "" for one that may be.
	NotFetched string
}

// classifyDeclaredRepository reads one declared address. ok is false for an
// empty one.
func classifyDeclaredRepository(raw, kind string) (DeclaredRepository, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return DeclaredRepository{}, false
	}
	d := DeclaredRepository{URL: raw, Kind: kind}
	if strings.Contains(raw, "${") {
		d.NotFetched = NotFetchedUnreadable
		return d, true
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		d.NotFetched = NotFetchedUnreadable
		return d, true
	}
	hadCredentials := u.User != nil
	u.User, u.RawQuery, u.Fragment = nil, "", ""
	d.URL = strings.TrimRight(u.String(), "/")
	switch {
	case hadCredentials:
		d.NotFetched = NotFetchedCredentials
	case u.Scheme != "https" || u.Hostname() == "":
		d.NotFetched = NotFetchedNotHTTPS
	case kind == RepositoryForPlugins:
		d.NotFetched = NotFetchedPluginsOnly
	}
	return d, true
}

// repositoryUnasked reports a repository a build declares for its
// dependencies that is never asked and that may hold a pom: its address is
// not https, carries credentials, could not be read, or it is the machine's
// own Maven cache. While a build names such a repository, "not found" from
// the repositories that WERE asked is not the answer of every repository the
// build would ask (round 8: it was taken for one, and a later BOM's version
// was stored behind a BOM that lives only there). A plugin repository serves
// no parent or BOM; a directory of files and an Ivy repository hold no pom;
// JCenter answers nothing any more.
func repositoryUnasked(d DeclaredRepository) bool {
	if d.Kind != RepositoryForDependencies {
		return false
	}
	switch d.NotFetched {
	case NotFetchedNotHTTPS, NotFetchedCredentials, NotFetchedUnreadable, NotFetchedLocal:
		return true
	}
	return false
}

// pomAsker is who asks for a pom by its coordinates: the repositories its
// build declares that may be fetched from, and whether it declares one that
// is never asked.
type pomAsker struct {
	// from is the path of the pom that names the coordinates ("remote:..."
	// for a fetched one); "" when no pom does (a Gradle platform).
	from string
	// reading is the path of the pom whose model is being built (the first
	// pom of the chain): byCoordinates.
	reading  string
	declared func() []string
	unasked  func() bool
}

// chainAsker is the asker for a chain of poms as far as it has been built.
func chainAsker(chain []*pomModel) pomAsker {
	return pomAsker{
		from:     chain[len(chain)-1].path,
		reading:  chain[0].path,
		declared: func() []string { return fetchableDeclared(chain) },
		unasked: func() bool {
			for _, m := range chain {
				if m.unasked && !strings.HasPrefix(m.path, "remote:") {
					return true
				}
			}
			return false
		},
	}
}

// fetchableDeclared are the repositories the tree poms of a chain declare
// and that may be fetched from, the nearest pom's first, each once. A
// fetched pom's own declarations are not followed.
func fetchableDeclared(chain []*pomModel) []string {
	var out []string
	seen := map[string]bool{}
	for _, m := range chain {
		if strings.HasPrefix(m.path, "remote:") {
			continue
		}
		for _, d := range m.repositories {
			if d.NotFetched == "" && !seen[d.URL] {
				seen[d.URL] = true
				out = append(out, d.URL)
			}
		}
	}
	return out
}

// declaredRepositories lists what every pom of the clone that was read
// declares, once per manifest and address.
func (t *pomTree) declaredRepositories() []DeclaredRepository {
	var out []DeclaredRepository
	seen := map[string]bool{}
	for path, m := range t.models {
		if m == nil || strings.HasPrefix(path, "remote:") {
			continue
		}
		rel, err := filepath.Rel(t.root, path)
		if err != nil {
			continue
		}
		rel = filepath.ToSlash(rel)
		for _, d := range m.repositories {
			key := rel + "\x00" + d.Kind + "\x00" + d.URL
			if seen[key] {
				continue
			}
			seen[key] = true
			d.ManifestPath = rel
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ManifestPath != out[j].ManifestPath {
			return out[i].ManifestPath < out[j].ManifestPath
		}
		return out[i].URL < out[j].URL
	})
	return out
}

// chainHosts are the repository hosts the fetched poms of a chain came from,
// sorted, each once. A chain of the clone's own poms has none.
func chainHosts(chain []*pomModel) []string {
	return mergeHosts(nil, func() []string {
		var out []string
		for _, m := range chain {
			if m.servedBy != "" {
				out = append(out, m.servedBy)
			}
		}
		return out
	}())
}

// mergeHosts is the sorted union of two host lists; nil when it is empty.
func mergeHosts(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, h := range append(append([]string(nil), a...), b...) {
		if h != "" && !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	sort.Strings(out)
	return out
}
