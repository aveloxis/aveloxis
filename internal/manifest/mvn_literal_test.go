// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The stages, written LITERALLY: the second implementation the staged
// reader is compared with. Where the reader keeps views, indexes and what
// it has already worked out, this one does what Maven's steps say and
// nothing else: it COPIES the parents into the pom (inheritance assembly),
// writes out the whole list of managed versions with every import expanded
// in its place (dependency management import), and interpolates each text
// when it is asked for, scanning the list from the front for each question.
// It shares with the reader the build context and profile activation
// (stage 1), and how a pom is found (stage 4, and the repository half of
// import). Profile injection (stage 3), inheritance (5), interpolation's
// sources (7) and the order of managed versions (phase 2) are its own.

type literalProperty struct {
	value   string
	unknown bool // a profile whose state is not known would set it otherwise
	far     bool // a parent's
}

// literalItem is one place in the written-out order of managed versions.
type literalItem struct {
	// model is the literal model the item is read in.
	model *literalModel
	entry pomManaged
	// maybe: only a profile whose state is not known holds the entry; alts
	// what such profiles would put in its place.
	maybe bool
	alts  []pomManaged
	// A place where something could not be read: reason is why, unknown why
	// what it says is not known ("" when it is known to say nothing).
	gapOnly         bool
	reason, unknown string
	// mayImport: a profile whose state is not known would make this entry
	// an import, here in the order of the imports.
	mayImport bool
	// place and ways: an uncertain import, which may be asked each way.
	place string
	ways  []*pomManaged
	// hosts are the hosts the item's pom came through.
	hosts []string
	// fetched: the entry is a fetched pom's, whose scope is not kept.
	fetched bool
	// end: an import a question for a scope cannot follow. The question is
	// over there: the list has no more for it.
	end bool
}

type literalModel struct {
	t     *pomTree
	b     *mvnBuild
	role  mvnRole
	chain []*pomModel
	// states are the profile states of each pom of the chain; entriesOf how
	// many entries of own each pom gave.
	states                   [][]mvnTri
	entriesOf                []int
	tailGap, tailUnknown     string
	group, artifact, version string
	parentGroup, parentVer   string
	parentArtifact           string
	basedir                  string
	props                    map[string]literalProperty
	own                      []literalItem // the entries of the chain, copied, the nearest pom first
	imports                  []literalItem // its imports, in order
}

// literalInject is profile injection, written out: the pom's own properties
// and managed entries, then each profile in the order written. A profile
// that is on writes over a property and takes the place of the entry
// written with the same group, artifact, type, classifier (and import or
// not), or is added at the end. A profile whose state is not known does
// neither: what it would write is noted beside what is there.
func literalInject(raw *pomModel, states []mvnTri) (map[string]literalProperty, []literalItem) {
	type prop struct {
		value string
		set   bool
		other []string // what profiles of unknown state would set it to
	}
	props := map[string]*prop{}
	for name, value := range raw.props {
		props[name] = &prop{value: value, set: true}
	}
	var entries []literalItem
	for _, e := range raw.managed {
		entries = append(entries, literalItem{entry: e})
	}
	same := func(a, b pomManaged) bool {
		norm := func(t string) string {
			if t = strings.TrimSpace(t); t == "jar" {
				return ""
			}
			return t
		}
		return a.group == b.group && a.artifact == b.artifact && norm(a.typ) == norm(b.typ) &&
			strings.TrimSpace(a.classifier) == strings.TrimSpace(b.classifier)
	}
	place := func(e pomManaged) int {
		for i := range entries {
			if same(entries[i].entry, e) {
				return i
			}
		}
		return -1
	}
	for pi, profile := range raw.profiles {
		for _, pp := range profile.props {
			p := props[pp.name]
			if p == nil {
				p = &prop{}
				props[pp.name] = p
			}
			switch states[pi] {
			case mvnOn:
				p.value, p.set, p.other = pp.value, true, nil
			case mvnUnknown:
				p.other = append(p.other, pp.value)
			}
		}
		for _, e := range profile.managed {
			at := place(e)
			switch states[pi] {
			case mvnOn:
				if at >= 0 {
					entries[at] = literalItem{entry: e}
				} else {
					entries = append(entries, literalItem{entry: e})
				}
			case mvnUnknown:
				if at >= 0 {
					entries[at].alts = append(entries[at].alts, e)
				} else {
					entries = append(entries, literalItem{entry: e, maybe: true})
				}
			}
		}
	}
	out := map[string]literalProperty{}
	for name, p := range props {
		unknown := false
		for _, o := range p.other {
			if !p.set || o != p.value {
				unknown = true
			}
		}
		if p.set || unknown {
			out[name] = literalProperty{value: p.value, unknown: unknown}
		}
	}
	return out, entries
}

func literalOf(t *pomTree, m *pomModel, role mvnRole, b *mvnBuild) *literalModel {
	chain, gap, unknown := t.stagedChain(m)
	lm := &literalModel{t: t, b: b, role: role, chain: chain, tailGap: gap, tailUnknown: unknown, artifact: m.artifact, props: map[string]literalProperty{}}
	basedir := ""
	if role == mvnRoleBuild && m.path != "" && !strings.HasPrefix(m.path, "remote:") {
		basedir = filepath.Dir(m.path)
	}
	lm.basedir = basedir
	// The profiles of an imported pom that is a file of the clone are
	// decided with its directory given: a <file> activator of such a pom
	// is not decided, and one of a pom from a package repository, which
	// has no directory, does not hold.
	profileDir := basedir
	if role == mvnRoleImport && m.path != "" && !strings.HasPrefix(m.path, "remote:") {
		profileDir = filepath.Dir(m.path)
	}
	var layers [][]literalItem
	for i, cm := range chain {
		states := t.profileStates(b, cm, role, profileDir)
		lm.states = append(lm.states, states)
		props, entries := literalInject(cm, states)
		layers = append(layers, entries)
		lm.entriesOf = append(lm.entriesOf, 0)
		for name, p := range props {
			if _, nearer := lm.props[name]; nearer {
				continue // the child's stands
			}
			p.far = i > 0
			lm.props[name] = p
		}
		for _, item := range entries {
			item.model = lm
			item.fetched = strings.HasPrefix(cm.path, "remote:")
			if item.entry.isImport {
				// An entry of the same key in a nearer pom takes its place
				// (Maven merges the lists before it imports); one only a
				// profile of unknown state holds may.
				shadow := ""
				for _, near := range layers[:i] {
					for _, ne := range near {
						if ne.entry.mergeKey() == item.entry.mergeKey() {
							if !ne.maybe {
								shadow = "gone"
							} else if shadow == "" {
								shadow = "maybe"
							}
						}
					}
				}
				if shadow == "gone" {
					continue
				}
				if shadow == "maybe" {
					item.maybe = true
				}
				item.reason = cm.path // the pom that declares the import
				lm.imports = append(lm.imports, item)
			} else {
				for _, alt := range item.alts {
					if alt.isImport {
						lm.imports = append(lm.imports, literalItem{mayImport: true})
						break
					}
				}
				lm.own = append(lm.own, item)
				lm.entriesOf[i]++
			}
		}
	}
	lm.group, lm.version = m.group, m.version
	if m.parent != nil {
		lm.parentGroup, lm.parentVer, lm.parentArtifact = m.parent.group, m.parent.version, m.parent.artifact
		if lm.group == "" {
			lm.group = m.parent.group
		}
		if lm.version == "" {
			lm.version = m.parent.version
		}
	}
	return lm
}

func (lm *literalModel) value(s string, overlay map[string]string) (mvnValue, bool) {
	if !strings.Contains(s, "${") {
		return mvnValue{text: s}, false
	}
	why, far := "", false
	unknown := func(reason string) (string, bool) {
		why = worseReason(why, reason)
		return "", true
	}
	build := lm.role == mvnRoleBuild
	text := pomSubstitute(s, func(name string) (string, bool) {
		coordinate := map[string]string{
			"project.version": lm.version, "pom.version": lm.version, "version": lm.version,
			"project.groupId": lm.group, "pom.groupId": lm.group, "groupId": lm.group,
			"project.artifactId": lm.artifact, "pom.artifactId": lm.artifact, "artifactId": lm.artifact,
			"project.parent.version": lm.parentVer, "pom.parent.version": lm.parentVer, "parent.version": lm.parentVer,
			"project.parent.groupId": lm.parentGroup, "pom.parent.groupId": lm.parentGroup, "parent.groupId": lm.parentGroup,
			"project.parent.artifactId": lm.parentArtifact, "pom.parent.artifactId": lm.parentArtifact, "parent.artifactId": lm.parentArtifact,
		}
		if lm.role == mvnRoleGradle {
			for _, n := range []string{"pom.parent.version", "pom.parent.groupId", "project.parent.artifactId", "pom.parent.artifactId", "parent.artifactId"} {
				delete(coordinate, n)
			}
		}
		user := mvnProperty{}
		if build {
			user = lm.b.userProperty(name)
		}
		bare := !strings.HasPrefix(name, "project.") && !strings.HasPrefix(name, "pom.")
		// The model's own answer: a coordinate, or a field of the nearest
		// pom that writes it (where Maven inherits it; the element whole
		// for organization, scm, issueManagement, ciManagement, licenses).
		fromModel := func() (string, bool) {
			if v, is := coordinate[name]; is && v != "" {
				return v, true
			}
			if lm.role == mvnRoleGradle {
				return "", false
			}
			f := strings.TrimPrefix(strings.TrimPrefix(name, "project."), "pom.")
			if !regexp.MustCompile(`^licenses\[[0-9]+\]\.name$`).MatchString(f) {
				if _, is := mvnModelFields[f]; !is {
					return "", false
				}
			}
			inherited := mvnModelFields[f] || strings.HasPrefix(f, "licenses[")
			whole := ""
			for _, o := range []string{"organization.", "scm.", "issueManagement.", "ciManagement.", "licenses["} {
				if strings.HasPrefix(f, o) {
					whole = strings.TrimRight(o, ".[")
				}
			}
			for i, cm := range lm.chain {
				if i > 0 && !inherited {
					break
				}
				if cm.fields == nil && strings.HasPrefix(cm.path, "remote:") {
					return unknown(model.VersionReasonValueNotRead)
				}
				if whole != "" {
					if _, writes := cm.fields[whole]; !writes {
						continue
					}
					if v, ok := cm.fields[f]; ok {
						return v, true
					}
					if f == "scm.tag" {
						return "HEAD", true
					}
					return "", false
				}
				if v, ok := cm.fields[f]; ok {
					if f == "build.finalName" && strings.Contains(v, "${") {
						return unknown(model.VersionReasonValueNotRead)
					}
					return v, true
				}
			}
			if f == "packaging" {
				return "jar", true
			}
			if f == "build.finalName" && lm.artifact != "" && lm.version != "" {
				return lm.artifact + "-" + lm.version, true
			}
			return "", false
		}
		_, isCoordinate := coordinate[name]
		_, isField := mvnModelFields[name]
		isField = isField || regexp.MustCompile(`^licenses\[[0-9]+\]\.name$`).MatchString(name)
		unprefixed := lm.role != mvnRoleGradle && bare && (isCoordinate || isField)
		if !unprefixed {
			if v, ok := fromModel(); ok {
				return v, true
			}
		} else if name == "packaging" && user.set == mvnOff {
			// The model's packaging stands over a property, not over -D
			// (the user property's answer, set or not known, is below).
			return fromModel()
		}
		if lm.role == mvnRoleImport && mvnCIFriendlyNames[name] && lm.b != nil {
			if lm.b.unread != "" {
				return unknown(lm.b.unread)
			}
			if lm.b.userUnsure[name] {
				return unknown(model.VersionReasonValueNotRead)
			}
			if v, ok := lm.b.user[name]; ok {
				far = true
				return v, true
			}
		}
		if build && mvnMachineValues[name] {
			return unknown(model.VersionReasonValueNotRead)
		}
		switch {
		case user.set == mvnUnknown && lm.b != nil && lm.b.unread != "":
			return unknown(lm.b.unread)
		case user.set == mvnUnknown && user.notRead:
			return unknown(model.VersionReasonValueNotRead)
		case user.set == mvnUnknown:
			return unknown(model.VersionReasonProfileNotDetermined)
		case user.set == mvnOn:
			far = true
			return user.value, true
		}
		if v, ok := overlay[name]; ok {
			return v, true
		}
		if p, ok := lm.props[name]; ok {
			if p.unknown {
				return unknown(model.VersionReasonProfileNotDetermined)
			}
			far = far || p.far
			return p.value, true
		}
		if build {
			switch p := lm.b.systemProperty(name); {
			case p.set == mvnUnknown, p.set == mvnOn && !p.known:
				return unknown(model.VersionReasonValueNotRead)
			case p.set == mvnOn:
				far = true
				return p.value, true
			}
		}
		if unprefixed {
			return fromModel()
		}
		return "", false
	})
	if why != "" {
		return mvnValue{why: why}, far
	}
	return mvnValue{text: text}, far
}

func (lm *literalModel) unasked() bool {
	return chainAsker(lm.chain).unasked()
}

func (lm *literalModel) declared() []string {
	return fetchableDeclared(lm.chain)
}

// literalChoice is the way each uncertain import is taken, by its place
// (literalPlace); branched: one is being asked each way, and every other is
// not known.
type literalChoice struct {
	ways     map[string]*pomManaged
	branched bool
	// forScope: the list is written out for a question that asks no
	// repository (managedScope): an import is expanded only where its pom
	// is one of the clone read from files alone, and is otherwise where
	// the list ends for the question (literalItem.end).
	forScope bool
}

// literalPlace names import ii of the pom lm is read for.
func (lm *literalModel) literalPlace(ii int) string {
	return fmt.Sprintf("%s#%d", lm.chain[0].path, ii)
}

// written is the whole order of managed versions of the model, written out:
// its own entries, the place of its chain's missing end, and each import
// expanded where it stands. open are the models being expanded now, seen
// those expanded already for this question.
func (lm *literalModel) written(seen, open map[*pomModel]bool, depth int, ch *literalChoice) []literalItem {
	var out []literalItem
	out = append(out, lm.own...)
	if lm.tailUnknown != "" || lm.tailGap != "" {
		out = append(out, literalItem{gapOnly: true, reason: "", unknown: lm.tailUnknown})
	}
	if depth >= pomChainLimit {
		if len(lm.imports) > 0 {
			out = append(out, literalItem{gapOnly: true, reason: model.VersionReasonInheritedNotFound, unknown: model.VersionReasonInheritedNotFound})
		}
		return out
	}
	for ii, imp := range lm.imports {
		gap := func(reason, unknown string, withVerdict bool) {
			if withVerdict && unknown == "" && reason != "" && lm.t.remote != nil && lm.unasked() {
				unknown = model.VersionReasonInheritedNotFound
			}
			out = append(out, literalItem{gapOnly: true, reason: reason, unknown: unknown})
		}
		if imp.mayImport {
			gap(model.VersionReasonProfileNotDetermined, model.VersionReasonProfileNotDetermined, false)
			continue
		}
		if c, chosen := ch.ways[lm.literalPlace(ii)]; chosen {
			switch {
			case c == &literalNotKnown:
				gap(model.VersionReasonProfileNotDetermined, model.VersionReasonProfileNotDetermined, false)
				continue
			case c == nil:
				continue // no import this way
			}
			imp.entry = *c
		} else if imp.maybe || len(imp.alts) > 0 {
			item := literalItem{gapOnly: true, reason: model.VersionReasonProfileNotDetermined, unknown: model.VersionReasonProfileNotDetermined}
			if !ch.branched {
				// It may be asked each way (eachWay).
				item.place = lm.literalPlace(ii)
				if imp.maybe {
					item.ways = append(item.ways, nil)
				}
				own := imp.entry
				item.ways = append(item.ways, &own)
				for _, alt := range imp.alts {
					if alt.isImport {
						a := alt
						item.ways = append(item.ways, &a)
					} else {
						item.ways = append(item.ways, nil)
					}
				}
			}
			out = append(out, item)
			continue
		}
		g, _ := lm.value(imp.entry.group, nil)
		a, _ := lm.value(imp.entry.artifact, nil)
		v, _ := lm.value(imp.entry.version, nil)
		if why := worseReason(worseReason(g.why, a.why), v.why); why != "" {
			gap(why, why, false)
			continue
		}
		var bom *pomModel
		var reason, unknown string
		if ch.forScope {
			bom, reason, unknown = lm.t.obtainUnasked(g.text, a.text, v.text, pomAsker{from: imp.reason, reading: lm.chain[0].path})
		} else {
			bom, reason, unknown = lm.t.obtain(g.text, a.text, v.text, pomAsker{from: imp.reason, reading: lm.chain[0].path, declared: lm.declared})
		}
		if bom == nil {
			gap(reason, unknown, true)
			out[len(out)-1].end = ch.forScope
			continue
		}
		if seen[bom] {
			if open[bom] {
				gap(model.VersionReasonInheritedNotFound, model.VersionReasonInheritedNotFound, false)
			}
			continue
		}
		seen[bom] = true
		role := mvnRoleImport
		if lm.role == mvnRoleGradle {
			role = mvnRoleGradle
		}
		bm := literalOf(lm.t, bom, role, lm.b)
		open[bom] = true
		inner := bm.written(seen, open, depth+1, ch)
		delete(open, bom)
		out = append(out, literalItem{gapOnly: true, reason: bm.tailGap})
		hosts := chainHosts(bm.chain)
		for _, it := range inner {
			it.hosts = mergeHosts(hosts, it.hosts)
			out = append(out, it)
		}
	}
	return out
}

// literalNotKnown chooses, for an uncertain import, no way: not known.
var literalNotKnown pomManaged

// managedEntry asks the written-out list; an import a profile of unknown
// state adds or puts another in the place of is asked each way, the first
// such import first, and the answer every way gives is the answer; when
// the ways differ it is not known, and the next such import is tried.
//
// It is the answer of the written-out list with the scope of the
// entry that gave it: one entry manages a dependency, its scope with its
// version.
func (lm *literalModel) managedEntry(_ *mvnReading, group, artifact string, kind pomDepKind) mvnManagedAnswer {
	return lm.eachWay(group, artifact, kind, &literalChoice{ways: map[string]*pomManaged{}}, 0)
}

// managedScope is the same list asked for the scope alone, written out
// with no pom asked of a repository.
func (lm *literalModel) managedScope(_ *mvnReading, group, artifact string, kind pomDepKind) mvnManagedAnswer {
	return lm.eachWay(group, artifact, kind, &literalChoice{ways: map[string]*pomManaged{}, forScope: true}, 0)
}

func (lm *literalModel) eachWay(group, artifact string, kind pomDepKind, ch *literalChoice, branchings int) mvnManagedAnswer {
	items := lm.written(map[*pomModel]bool{}, map[*pomModel]bool{}, 0, ch)
	var at *literalItem
	for i := range items {
		if items[i].place != "" {
			at = &items[i]
			break
		}
	}
	if at == nil || branchings >= mvnBranchings {
		return lm.answer(group, artifact, kind, items)
	}
	var first *mvnManagedAnswer
	// same: every way gives one answer; scopeSame: and one scope. Ways that
	// give one version and two scopes give that version, its scope not
	// decided.
	same, scopeSame := true, true
	for _, way := range at.ways {
		c := &literalChoice{ways: map[string]*pomManaged{}, branched: true, forScope: ch.forScope}
		for k, v := range ch.ways {
			c.ways[k] = v
		}
		c.ways[at.place] = way
		got := lm.answer(group, artifact, kind, lm.written(map[*pomModel]bool{}, map[*pomModel]bool{}, 0, c))
		if first == nil {
			first = &got
		} else if got.version != first.version || got.found != first.found || got.stop != first.stop || got.gap != first.gap || got.before != first.before {
			same = false
		} else if got.scope != first.scope || got.scopeIs != first.scopeIs {
			scopeSame = false
		}
	}
	if same {
		if !scopeSame {
			first.scope, first.scopeIs = "", mvnScopeUndecided
		}
		return *first
	}
	c := &literalChoice{ways: map[string]*pomManaged{}, forScope: ch.forScope}
	for k, v := range ch.ways {
		c.ways[k] = v
	}
	c.ways[at.place] = &literalNotKnown
	return lm.eachWay(group, artifact, kind, c, branchings+1)
}

func (lm *literalModel) answer(group, artifact string, kind pomDepKind, items []literalItem) mvnManagedAnswer {
	key := kind.key(group, artifact)
	gap, before := lm.tailGap, ""
	notKnown := func(why string) mvnManagedAnswer {
		return mvnManagedAnswer{stop: true, gap: worseReason(gap, why), before: worseReason(before, why)}
	}
	// The entries of one pom are asked together: an entry of it keyed by a
	// value that is not known may be the one, wherever in the pom it stands.
	for i := 0; i < len(items); i++ {
		it := items[i]
		if it.gapOnly {
			gap, before = worseReason(gap, it.reason), worseReason(before, it.unknown)
			if it.end {
				return mvnManagedAnswer{gap: gap, before: before}
			}
			continue
		}
		// The run of entries of the same pom-as-read (same model).
		j := i
		for j < len(items) && !items[j].gapOnly && items[j].model == it.model {
			j++
		}
		// Within one model the entries are asked pom by pom of its chain;
		// literally: the first that means the key, unless one before the
		// end of ITS OWN pom is keyed by something not known.
		answer, unknownKey := -1, ""
		for k := i; k < j; k++ {
			en := items[k]
			var why string
			part := func(s string) string {
				v, _ := en.model.value(s, nil)
				why = worseReason(why, v.why)
				return v.text
			}
			meant := pomKindOf(part(en.entry.typ), part(en.entry.classifier)).key(part(en.entry.group), part(en.entry.artifact))
			if why != "" {
				unknownKey = worseReason(unknownKey, why)
				continue
			}
			if meant == key && answer < 0 {
				answer = k
			}
		}
		if answer < 0 && unknownKey == "" {
			i = j - 1
			continue
		}
		// Which pom of the chain the answer is in, and whether an entry of
		// that pom or of a nearer one is keyed by something not known.
		if stopAt, why := literalUnknownBefore(items[i:j], answer-i); stopAt {
			return notKnown(why)
		}
		en := items[answer]
		if en.maybe {
			return notKnown(model.VersionReasonProfileNotDetermined)
		}
		v, _ := en.model.value(en.entry.version, nil)
		if v.why != "" {
			return notKnown(v.why)
		}
		for _, alt := range en.alts {
			if av, _ := en.model.value(alt.version, nil); av.why != "" || av.text != v.text || alt.isImport != en.entry.isImport {
				return notKnown(model.VersionReasonProfileNotDetermined)
			}
		}
		// The entry's scope with its version, and without one: an entry
		// that cannot say at what version still gives its scope.
		scope, scopeIs := literalScope(en)
		if v.resolved() {
			return mvnManagedAnswer{version: v.text, found: true, hosts: en.hosts, gap: gap, before: before, scope: scope, scopeIs: scopeIs}
		}
		return mvnManagedAnswer{version: v.text, stop: true, gap: gap, before: before, scope: scope, scopeIs: scopeIs}
	}
	return mvnManagedAnswer{gap: gap, before: before}
}

// literalScope is the scope the entry of an item gives, in the model the
// item is read in: a value that is known and holds no reference, and the
// same whatever a profile of unknown state would put in the entry's place.
func literalScope(en literalItem) (string, mvnScopeState) {
	if en.fetched {
		// The stored copy of a fetched pom does not keep the scope.
		return "", mvnScopeUndecided
	}
	v, _ := en.model.value(en.entry.scope, nil)
	if v.why != "" || strings.Contains(v.text, "${") {
		return "", mvnScopeUndecided
	}
	for _, alt := range en.alts {
		if av, _ := en.model.value(alt.scope, nil); av.why != "" || av.text != v.text {
			return "", mvnScopeUndecided
		}
	}
	return v.text, mvnScopeKnown
}

// literalUnknownBefore reports whether, among the entries of one model, one
// keyed by a value that is not known stands in the pom of the answer or in a
// nearer pom of the chain (answer < 0: in any pom), and why.
func literalUnknownBefore(run []literalItem, answer int) (bool, string) {
	lm := run[0].model
	// The entries are in the order of the chain: which pom each is of.
	pomOf := make([]int, 0, len(run))
	for layer, n := range lm.entriesOf {
		for k := 0; k < n; k++ {
			pomOf = append(pomOf, layer)
		}
	}
	last := len(lm.entriesOf)
	if answer >= 0 {
		last = pomOf[answer]
	}
	why := ""
	for k, en := range run {
		if pomOf[k] > last {
			break
		}
		var w string
		for _, s := range []string{en.entry.typ, en.entry.classifier, en.entry.group, en.entry.artifact} {
			v, _ := en.model.value(s, nil)
			w = worseReason(w, v.why)
		}
		why = worseReason(why, w)
	}
	return why != "", why
}

// literalRead is readStaged with the literal model in the place of the
// effective one.
func literalRead(t *pomTree, path, content string) []model.LibyearDep {
	m := t.model(path)
	if m == nil {
		deps, _ := parsePomVersions(content, pomProfileEnv{root: t.root, dir: filepath.Dir(filepath.Clean(path))})
		return deps
	}
	stripped := stripXMLComments(content)
	rows := pomScanRows(stripped)
	spans, ok := pomProfileSpansOf(stripped)
	if !ok || len(spans) != len(m.profiles) {
		spans = nil
	}
	valueWith := func(b *mvnBuild) []stagedRow {
		lm := literalOf(t, m, mvnRoleBuild, b)
		return valueRowsWith(lm, lm.states[0], m, lm.tailGap, chainHosts(lm.chain), rows, spans, nil)
	}
	b := t.buildOfPom(m)
	valued := valueWith(b)
	// A merge that is not read is read root by root too, as the staged
	// reader reads it (review 37, N5; met in the corpus at r10-40's k04).
	if len(b.parts) >= 2 && t.readsByRoot() {
		// Each root's build, written out; a row they all give is the row.
		for i := range valued {
			// As mvnRootsFold compares: the kind decides no field of the
			// row (0.30.4). The literal stages never mark a row, so they
			// carry no kind of their own.
			// Nor does the managed scope (stagedRow.managedType): builds
			// that give one row and two managed scopes give the row, with
			// the scope it writes.
			// Nor does the scope the row writes (dep.Type): builds that
			// give one row and two written scopes give the row, with the
			// scope of the text as written.
			first := valueWith(b.parts[0])[i]
			managed, managedSame := first.managedType, true
			written, writtenSame := first.dep.Type, true
			first.ask, first.managedType, first.dep.Type = 0, "", ""
			same := true
			for _, part := range b.parts[1:] {
				row := valueWith(part)[i]
				managedSame = managedSame && row.managedType == managed
				writtenSame = writtenSame && row.dep.Type == written
				row.ask, row.managedType, row.dep.Type = 0, "", ""
				if !reflect.DeepEqual(row, first) {
					same = false
				}
			}
			switch {
			case same:
				valued[i] = first
				valued[i].dep.Type = written
				if !writtenSame {
					valued[i].dep.Type = first.writtenType
				}
				if managedSame {
					valued[i].managedType = managed
				}
			case valued[i].dep.Version != "":
				valued[i].dep.Version, valued[i].dep.VersionSource, valued[i].dep.VersionHosts = "", "", nil
				valued[i].dep.Requirement = valued[i].dep.Name + ":"
				valued[i].dep.VersionReason = model.VersionReasonValueNotRead
			}
		}
	}
	var deps []model.LibyearDep
	for _, r := range valued {
		if r.none || r.dropped {
			continue
		}
		// The scope a managed entry gives is the row's, for a pom no pom
		// may inherit from (which pom that is, is told by its packaging:
		// it is no step of the stages).
		if r.managedType != "" && !literalMayBeAParent(m) {
			r.dep.Type = r.managedType
		}
		deps = append(deps, r.dep)
	}
	return deps
}

func literalJSON(deps []model.LibyearDep) string {
	type row struct {
		Name, Version, Requirement, Type, Source, Reason string
		Managed, Import                                  bool
		Hosts                                            []string
	}
	out := make([]row, 0, len(deps))
	for _, d := range deps {
		out = append(out, row{d.Name, d.Version, d.Requirement, d.Type, d.VersionSource, d.VersionReason, d.ManagedEntry, d.BOMImport, d.VersionHosts})
	}
	raw, _ := json.Marshal(out)
	return string(raw)
}

// literalCompare reads every pom of the tree at root with the staged reader
// (in the order given) and with the literal one, each on a tree of its own,
// and reports the first pom they answer differently for.
func literalCompare(t *testing.T, root string, rels []string, src PomSource, what string) (rows int) {
	t.Helper()
	w, lw := NewWalk(root, nil), NewWalk(root, nil)
	if src != nil {
		w.SetPomSource(src)
		lw.SetPomSource(src)
	}
	for _, rel := range rels {
		path := filepath.Join(root, filepath.FromSlash(rel))
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		got := w.pom.read(path, string(content))
		want := pomNoReferenceStored(literalRead(lw.pom, path, string(content)))
		rows += len(got)
		if g, l := literalJSON(got), literalJSON(want); g != l {
			t.Fatalf("%s: %s\n the staged reader gives %s\n the literal stages give %s", what, rel, g, l)
		}
	}
	return rows
}

// The staged reader answers as the literal stages do, for every pom of every
// case of the corpus.
func TestTheStagesAnswerAsTheLiteralStagesDoOnTheCorpus(t *testing.T) {
	cases, rows := 0, 0
	for _, c := range loadCorpus(t, filepath.Join("testdata", "maven_corpus")) {
		if c.Remote != "" && c.Remote != "tree" {
			continue
		}
		root := writeCorpusTree(t, c)
		var rels []string
		for rel := range c.Files {
			if strings.HasSuffix(rel, "pom.xml") && !strings.HasPrefix(rel, "repo/") {
				rels = append(rels, rel)
			}
		}
		sort.Strings(rels)
		var src PomSource
		if c.Remote == "tree" {
			src = corpusSource{repo: filepath.Join(root, "repo"), form: "tree"}
		}
		rows += literalCompare(t, root, rels, src, c.Source+" "+c.Name)
		cases++
	}
	if cases < 300 || rows < 300 {
		t.Fatalf("compared %d cases and %d rows: the corpus was not read", cases, rows)
	}
}

// And for random trees, in the order written and in a shuffled one. (One of
// the package's full-form tests: under the race detector it reads fewer
// trees, oraclePomTrees.)
func TestTheStagesAnswerAsTheLiteralStagesDoOnRandomTrees(t *testing.T) {
	// The scopes of a tree are drawn from a seed of their own
	// (oraclePomTree): the trees are the ones this seed always made, with
	// scopes written into them.
	rng, scopes := rand.New(rand.NewSource(20261129)), rand.New(rand.NewSource(20261222))
	root := t.TempDir()
	rows := 0
	for it := 0; it < oraclePomTrees; it++ {
		files, src := oraclePomTree(rng, scopes)
		oracleWrite(t, root, files)
		var rels []string
		for rel := range files {
			if strings.HasSuffix(rel, ".xml") {
				rels = append(rels, rel)
			}
		}
		sort.Strings(rels)
		for order := 0; order < 2; order++ {
			seq := append([]string(nil), rels...)
			if order > 0 {
				rng.Shuffle(len(seq), func(i, j int) { seq[i], seq[j] = seq[j], seq[i] })
			}
			var s PomSource
			if src != nil {
				s = src
			}
			rows += literalCompare(t, root, seq, s, "random tree "+oracleDump(files))
		}
	}
	if rows < oraclePomTrees {
		t.Fatalf("%d rows compared over %d trees", rows, oraclePomTrees)
	}
}

// literalMayBeAParent is the literal stages' own statement of which poms
// keep the scope their dependencies write (the reader's is
// pomMayBeAParent, and the two are compared row by row): Maven takes for a
// parent only a pom that WRITES <packaging>pom</packaging>, and a
// packaging written with a reference is not decided here. Every other
// writing, and none at all, is a pom no pom inherits from.
func literalMayBeAParent(m *pomModel) bool {
	packaging := m.fields["packaging"]
	if packaging == "pom" {
		return true
	}
	for i := 0; i+1 < len(packaging); i++ {
		if packaging[i] == '$' && packaging[i+1] == '{' {
			return true
		}
	}
	return false
}
