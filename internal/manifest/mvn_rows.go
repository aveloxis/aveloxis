// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/xml"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The rows of one pom (0.29.29x): WHICH declarations of a pom are recorded
// is the inventory's rule and no step of Maven; WHAT each is valued at is
// the stages' (mvn_stages.go).
//
// The inventory's rule, unchanged: every <dependency> element of the
// document is a row. One inside a <plugin> is that plugin's own (build
// scope); one inside dependencyManagement is an entry, marked so; one inside
// a profile is a row whether or not the profile is part of the build. A
// declaration of the pom itself, written with a version, that a profile
// which is ON declares too is no row: Maven puts the profile's element in
// its place whole (probes A11a to A11e).

// pomRow is one <dependency> element of a pom, as written.
type pomRow struct {
	// at is where the element starts in the document.
	at                       int
	group, artifact, version string
	typ, classifier          string
	// scope is the row's scope by the scope written (mvnRowScope), and
	// writtenScope that scope as written: a scope written with a
	// reference is the one it interpolates to (valueRowsWith).
	scope, writtenScope string
	inPlugin, managed   bool
	bomImport           bool
}

// mvnRowScope is a row's scope by the scope a declaration has: test is
// test, provided is build tooling, every other is runtime; a plugin's own
// dependency is build tooling whatever it writes.
func mvnRowScope(scope string, inPlugin bool) string {
	switch {
	case inPlugin, scope == "provided":
		return model.ScopeBuild
	case scope == "test":
		return model.ScopeTest
	}
	return "runtime"
}

// pomScanRows lists the <dependency> elements of a pom whose comments were
// taken out, in the order written.
func pomScanRows(content string) []pomRow {
	plugins := pomPluginSpans(content)
	managed := pomElementSpans(content, "dependencyManagement")
	var rows []pomRow
	rest, consumed := content, 0
	for {
		// <dependency>, or with white space before its > (case c36 of
		// testdata/maven_corpus/r4-15a: Maven reads it, and it is a row).
		open := pomDependencyOpen.FindStringIndex(rest)
		if open == nil {
			break
		}
		start := open[0]
		end := strings.Index(rest[start:], "</dependency>")
		if end < 0 {
			break
		}
		block := "<dependency>" + rest[open[1]:start+end+len("</dependency>")]
		at := consumed + start
		consumed += start + end + len("</dependency>")
		rest = rest[start+end+len("</dependency>"):]
		// The dependency's own elements, its DIRECT children: an
		// <exclusion> written before the coordinates holds a groupId and an
		// artifactId of its own, and the first of the block's was the
		// excluded package's (SR-6: a row for a package the pom excludes).
		children := pomChildTexts(block)
		value := func(tag string) string { return pomCharData(children[tag]) }
		r := pomRow{at: at, group: value("groupId"), artifact: value("artifactId"),
			version: value("version"), typ: value("type"), classifier: value("classifier"),
			inPlugin: plugins.contains(at), managed: managed.contains(at)}
		r.writtenScope = value("scope")
		r.scope = mvnRowScope(r.writtenScope, r.inPlugin)
		r.bomImport = r.managed && r.writtenScope == "import" && r.typ == "pom"
		rows = append(rows, r)
	}
	return rows
}

// pomDependencyOpen is a <dependency> opening tag, white space before its >
// allowed.
var pomDependencyOpen = regexp.MustCompile(`<dependency\s*>`)

// mvnTrim is Java's String.trim, which Maven's reader of a pom applies to
// every text it reads: it removes the characters
// at or below U+0020 from both ends, and no other space (cases e26 to e29
// of review 16: a version ending in a no-break space keeps it). Go's
// strings.TrimSpace removes the Unicode spaces too, and keeps the other
// control characters, so every value of the Maven reader is trimmed here.
func mvnTrim(s string) string {
	return strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
}

// pomChildTexts are the texts of the DIRECT children of the one element a
// block is (a <dependency>, its comments taken out), by name, each as
// written between its tags: of a name written twice, the first (Maven
// refuses such a pom). A child written <name/> is "". An element inside a
// child is no child of the block: an <exclusion>'s groupId and artifactId
// are the excluded package's, and Maven reads the dependency's own
// whatever order they are written in (probe W1 of the whole-program review:
// exclusions first made a row of the excluded package). A tag is read as
// Maven's parser reads one, with white space or attributes after its name
// (probe W4: <groupId > is the groupId), and a > inside a quoted attribute
// value does not end it (pomTagEnd). A CDATA section is text, never a tag.
func pomChildTexts(block string) map[string]string {
	out := map[string]string{}
	depth := 0
	child, childAt := "", 0
	for i := 0; i < len(block); {
		lt := strings.IndexByte(block[i:], '<')
		if lt < 0 {
			break
		}
		at := i + lt
		rest := block[at:]
		skip := ""
		switch {
		case strings.HasPrefix(rest, "<![CDATA["):
			skip = "]]>"
		case strings.HasPrefix(rest, "<!--"):
			skip = "-->"
		case strings.HasPrefix(rest, "<?"):
			skip = "?>"
		}
		if skip != "" {
			end := strings.Index(rest, skip)
			if end < 0 {
				break
			}
			i = at + end + len(skip)
			continue
		}
		gt := pomTagEnd(rest)
		if gt < 0 {
			break
		}
		tag := rest[1:gt]
		i = at + gt + 1
		if closing, ok := strings.CutPrefix(tag, "/"); ok {
			depth--
			if depth == 1 && child != "" && mvnTrim(closing) == child {
				if _, seen := out[child]; !seen {
					out[child] = block[childAt:at]
				}
				child = ""
			}
			continue
		}
		empty := strings.HasSuffix(tag, "/")
		name := strings.TrimSuffix(tag, "/")
		if k := strings.IndexFunc(name, func(r rune) bool { return r <= ' ' }); k >= 0 {
			name = name[:k]
		}
		switch {
		case empty && depth == 1:
			if _, seen := out[name]; !seen {
				out[name] = ""
			}
		case !empty:
			depth++
			if depth == 2 {
				child, childAt = name, i
			}
		}
	}
	return out
}

// pomTagEnd is the index of the > that ends the tag tag starts with (its
// "<"), as XML reads one: a > inside an attribute value, quoted with " or
// ', is the value's (whole-chunk review 2, M2-3: <version note="a>b">1.0
// was the version b">1.0 in all three readers). -1: the tag, or a value in
// it, is not closed.
func pomTagEnd(tag string) int {
	for i := 1; i < len(tag); i++ {
		switch tag[i] {
		case '>':
			return i
		case '"', '\'':
			end := strings.IndexByte(tag[i+1:], tag[i])
			if end < 0 {
				return -1
			}
			i += end + 1
		}
	}
	return -1
}

// pomCharData is the text of an element as the pom's reader gives it: a
// CDATA section is its content (case b14 of r4-15a), and a character or
// entity reference is the character, of XML's own entities and of the ones
// Maven's reader defines (mavenXMLEntities). A text that is not character
// data XML reads is left as written.
func pomCharData(s string) string {
	if !strings.ContainsAny(s, "&<") {
		return mvnTrim(s)
	}
	dec := xml.NewDecoder(strings.NewReader("<v>" + s + "</v>"))
	dec.Entity = mavenXMLEntities
	var out strings.Builder
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return mvnTrim(out.String())
		}
		if err != nil {
			return mvnTrim(s)
		}
		switch tok := tok.(type) {
		case xml.CharData:
			out.Write(tok)
		case xml.StartElement:
			if tok.Name.Local != "v" {
				return s // markup inside a value: not a value
			}
		}
	}
}

// pomProfileSpansOf are the spans of the profiles of a pom, one for one with
// the profiles its decoding gives (project > profiles > profile), found by
// reading the document as XML: a <profile> element inside a plugin's
// configuration is no profile of the pom. ok is false when the document
// does not read.
func pomProfileSpansOf(content string) (spans pomSpans, ok bool) {
	text := pomXML10(content)
	shift := len(content) - len(text)
	dec := xml.NewDecoder(strings.NewReader(text))
	dec.CharsetReader = pomCharsetReader
	dec.Entity = mavenXMLEntities
	var stack []string
	open := -1
	for {
		tok, err := dec.Token()
		if err != nil {
			return spans, errors.Is(err, io.EOF)
		}
		switch el := tok.(type) {
		case xml.StartElement:
			stack = append(stack, el.Name.Local)
			if len(stack) == 3 && stack[0] == "project" && stack[1] == "profiles" && stack[2] == "profile" {
				open = int(dec.InputOffset()) + shift
			}
		case xml.EndElement:
			if len(stack) == 3 && stack[2] == "profile" && open >= 0 {
				spans = append(spans, [2]int{open, int(dec.InputOffset()) + shift})
				open = -1
			}
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
		}
	}
}

// stagedRow is one row as one build context values it.
type stagedRow struct {
	dep model.LibyearDep
	// none: the row's own name could not be made out; dropped: a profile
	// that is on declares it in the pom's place.
	none, dropped bool
	// ask: what the entry asks the reactor for (mvnReactorAsk, 0.30.4,
	// Copilot's review of PR #273). Only a row that asks for a kind the
	// module serves may be marked as a module of the build
	// (markReactorModules). Not part of the row a root's reading is compared
	// by (mvnRootsFold): it decides no field of the row.
	ask mvnReactorAsk
}

// readStaged is the roster's reader of a pom of the clone, by the stages.
//
// The build that is read is the one started at the root pom of the pom's
// build (mvn_context.go; pomTree.buildOfPom says which .mvn that is).
//
// asks says, row by row, what the row asks the reactor for
// (stagedRow.ask); it is nil for a pom the tree could not read.
func (t *pomTree) readStaged(path, content string) (deps []model.LibyearDep, asks []mvnReactorAsk) {
	m := t.model(path)
	if m == nil {
		// What the tree could not read is read by its text alone, as it was.
		deps, _ := parsePomVersions(content, pomProfileEnv{root: t.root, dir: filepath.Dir(filepath.Clean(path))})
		return deps, nil
	}
	stripped := stripXMLComments(content)
	rows := pomScanRows(stripped)
	var spans pomSpans
	if len(m.profiles) > 0 {
		// Only a pom with profiles is read a second time for where they are.
		var ok bool
		if spans, ok = pomProfileSpansOf(stripped); !ok || len(spans) != len(m.profiles) {
			spans = nil
		}
	}
	valued := t.valueRowsByRoot(m, rows, spans)
	unnamed := 0
	for _, r := range valued {
		if r.none {
			unnamed++
		}
		if !r.none && !r.dropped {
			deps = append(deps, r.dep)
			asks = append(asks, r.ask)
		}
	}
	if unnamed > 0 && t.logger != nil {
		// Never in silence: such a declaration names no package (Maven
		// refuses the build), and it is no row.
		t.logger.Info("maven: declarations of a pom whose group or artifact is written with a value that is not set or not known are not recorded",
			"path", path, "declarations", unnamed)
	}
	return deps, asks
}

// mvnValuer is what values rows: the effective model of the stages, or the
// literal one the tests compare it with.
type mvnValuer interface {
	value(s string, overlay map[string]string) (mvnValue, bool)
	managedVersion(rd *mvnReading, group, artifact string, kind pomDepKind) (version string, found, stop bool, hosts []string, gap, before string)
}

// readsByRoot reports that every context that may read a pom of this walk,
// the merged ones and their roots' together, fits under mvnImportContexts
// (each reads the poms a pom imports in a context of its own, and a walk
// reads one imported pom in mvnImportContexts contexts at most; review 24,
// F3: at 32 roots a reading did not fit, and which one did depended on the
// order poms were read in):
// then a pom several roots build is read by root, whatever the order its
// poms are read in; otherwise every such pom is read in its merged context
// alone. Worked out once.
func (t *pomTree) readsByRoot() bool {
	if t.byRoot == 0 {
		t.indexTree()
		sigs := map[string]bool{}
		for _, path := range t.pomFiles {
			m := t.model(path)
			if m == nil {
				continue
			}
			b := t.buildOfPom(m)
			// A merged context is one reading of its fields, as it was
			// before its parts were part of its identity (review 35, M1).
			// An unread context reads every import in one context of its
			// own (importSignature: "\x00" and the reason), whatever else it
			// says: unread merges are one reading here (review 37, N5: 12
			// pairs of roots, each naming a settings file of its own, were
			// read merged; such a root is unread since review 41).
			switch {
			case b.unread != "":
				sigs["\x00"+b.unread] = true
			default:
				sigs[b.readingSignature()] = true
			}
			for _, part := range b.parts {
				sigs[part.readingSignature()] = true
			}
		}
		t.byRoot = 1
		if len(sigs) < mvnImportContexts {
			t.byRoot = 2
		}
	}
	return t.byRoot == 2
}

// valueRowsByRoot is the rows of the pom m. A pom that builds started at
// different roots build, with contexts that differ, is read with each of
// those builds whole (once for builds whose whole contexts are the same:
// review 26, F-1, a key naming the inputs of Maven's evaluation missed one),
// and a row is the one every build gives (mvnRootsFold; review 23, M4 and
// M5).
//
// What is held while that is decided is the merged context's rows, the
// first build's and the one being read, whatever the number of builds
// (whole-chunk review 5, R5-M2: every build's rows were held at once, up to
// mvnRootContexts of them, 14.3 GB for 1,024 tops over a pom of 32,000
// dependencies): each build's reading is folded into the decision as it is
// made, and the pom's effective model in that build is not kept past it.
// The work stays the builds times the rows.
func (t *pomTree) valueRowsByRoot(m *pomModel, rows []pomRow, spans pomSpans) []stagedRow {
	b := t.buildOfPom(m)
	merged := t.valueRows(m, b, rows, spans, &mvnReading{})
	// A merge whose parts differ in what it does not split by name (other
	// -P lists, a part that is unread) is not read (b.unread), and is read
	// root by root as any other (review 37, N5: m09).
	if len(b.parts) < 2 || !t.readsByRoot() {
		return merged
	}
	var fold mvnRootsFold
	read := map[string]bool{}
	for _, part := range b.parts {
		// Builds whose whole contexts are the same give the same rows.
		if read[part.sig] {
			continue
		}
		read[part.sig] = true
		key := mvnEffectiveKey{m: m, role: mvnRoleBuild, build: part.id}
		_, kept := t.effs[key]
		fold.add(t.valueRows(m, part, rows, spans, &mvnReading{}))
		if !kept {
			// Made for this reading alone; another reading makes it again.
			delete(t.effs, key)
		}
	}
	if mvnRootsTakenInHook != nil {
		mvnRootsTakenInHook()
	}
	return fold.rows(merged)
}

// mvnRootsTakenInHook, when set, is called once every root's reading of a
// pom has been taken in, before its rows are decided: a test measures what
// is held then.
var mvnRootsTakenInHook func()

// mvnRootsFold decides, row by row, the row every root's reading gives,
// taking the readings one at a time: it keeps the first reading and the
// rows a later one gave otherwise.
type mvnRootsFold struct {
	first   []stagedRow
	differ  []bool
	started bool
	// ask, row by row: the requests of every reading taken in, joined
	// (mvnReactorAsk). Kept apart from differ, which compares the rows
	// without it: a kind that one root's reading values otherwise decides
	// no field of the row (0.30.4), so it withholds no version, and the row
	// is taken from the reactor only where every reading's request is
	// served.
	ask []mvnReactorAsk
}

// add takes in one root's reading.
func (f *mvnRootsFold) add(rows []stagedRow) {
	if !f.started {
		f.first, f.differ, f.started = rows, make([]bool, len(rows)), true
		f.ask = make([]mvnReactorAsk, len(rows))
		for i := range rows {
			f.ask[i] = rows[i].ask
		}
		return
	}
	for i := range rows {
		// A row one reading cannot name (none) is compared with the
		// readings that name it, and differs: it leaves with no version
		// (rows), so its request decides nothing.
		f.ask[i] |= rows[i].ask
		row, first := rows[i], f.first[i]
		row.ask, first.ask = 0, 0
		if !f.differ[i] && !reflect.DeepEqual(row, first) {
			f.differ[i] = true
		}
	}
}

// rows is, row by row, the row every root's reading gives; where they
// differ, the merged context's row, withheld when it has a version (the
// merged context cannot give a version the builds do not all give).
func (f *mvnRootsFold) rows(merged []stagedRow) []stagedRow {
	out := make([]stagedRow, len(merged))
	for i := range merged {
		switch {
		case f.started && !f.differ[i]:
			out[i] = f.first[i]
			// Every root's reading gives this row: it asks for what the
			// readings ask for, whatever the merged context (which is no
			// build Maven runs) makes of its kind.
			out[i].ask = f.ask[i]
			continue
		case merged[i].dep.Version != "":
			out[i] = merged[i]
			out[i].dep.Version, out[i].dep.VersionSource, out[i].dep.VersionHosts = "", "", nil
			out[i].dep.Requirement = out[i].dep.Name + ":"
			out[i].dep.VersionReason = model.VersionReasonValueNotRead
		default:
			out[i] = merged[i]
		}
		// A row the readings do not all give leaves here with no version
		// (withheld above, or none), so it is never marked, whatever it
		// asks for: its request is not joined.
	}
	return out
}

// valueRows values the rows of the pom m in the build b.
func (t *pomTree) valueRows(m *pomModel, b *mvnBuild, rows []pomRow, spans pomSpans, rd *mvnReading) []stagedRow {
	e := t.effective(m, mvnRoleBuild, b)
	return valueRowsWith(e, e.layers[0].states, m, e.tailGap, chainHosts(e.chain), rows, spans, rd)
}

func valueRowsWith(e mvnValuer, states []mvnTri, m *pomModel, tailGap string, chainHostList []string, rows []pomRow, spans pomSpans, rd *mvnReading) []stagedRow {
	out := make([]stagedRow, len(rows))
	type parts struct {
		key      string
		kind     pomDepKind
		profile  int
		version  mvnValue
		far      bool
		group    string
		artifact string
		// kindWhy is why the type or the classifier is not known.
		kindWhy string
		// written is the key as written, which a profile's declaration is
		// merged with the pom's by.
		written string
		// build: the declaration is one of the build's (the pom's own, or a
		// profile's that is on).
		build bool
	}
	made := make([]parts, len(rows))
	overlays := map[int]map[string]string{}
	overlayOf := func(pi int) map[string]string {
		if pi < 0 || pi >= len(states) || states[pi] == mvnOn {
			return nil
		}
		if o, ok := overlays[pi]; ok {
			return o
		}
		o := make(map[string]string, len(m.profiles[pi].props))
		for _, p := range m.profiles[pi].props {
			o[p.name] = p.value
		}
		overlays[pi] = o
		return o
	}
	// replaced are the keys a profile that is on declares; withVersion those
	// it declares with a version; maybe what the profiles whose state is not
	// known declare a key at.
	replaced, withVersion := map[string]bool{}, map[string]bool{}
	maybe := map[string][]mvnValue{}
	for i, r := range rows {
		pi := spans.at(r.at)
		overlay := overlayOf(pi)
		g, _ := e.value(r.group, overlay)
		a, _ := e.value(r.artifact, overlay)
		if g.why != "" || a.why != "" || g.text == "" || a.text == "" || strings.Contains(g.text+a.text, "${") {
			// A coordinate that is not known, or that nothing resolves,
			// names nothing.
			out[i].none = true
			continue
		}
		typ, _ := e.value(r.typ, overlay)
		classifier, _ := e.value(r.classifier, overlay)
		p := parts{profile: pi, kind: pomKindOf(typ.text, classifier.text), group: g.text, artifact: a.text,
			kindWhy: worseReason(typ.why, classifier.why)}
		p.key = p.kind.key(g.text, a.text)
		// Maven merges a profile's dependencies into the pom's BEFORE it
		// interpolates, by the coordinates as written (probes N9, I9): a
		// type written as a property that is jar is not the plain jar's
		// declaration there.
		p.written = pomKindOf(r.typ, r.classifier).key(mvnTrim(r.group), mvnTrim(r.artifact))
		p.version, p.far = e.value(r.version, overlay)
		made[i] = p
		name := g.text + ":" + a.text
		scope, bomImport := r.scope, r.bomImport
		// The <scope> as Maven reads it, and whether that is decided.
		readScope, scopeDecided := r.writtenScope, true
		if strings.Contains(r.typ+r.writtenScope, "${") {
			// Maven decides on the model as interpolated: a scope or a type
			// written with a reference is what it interpolates to (probes O
			// to O3 of the whole-program review: ${bt} that is pom, with
			// scope import, IS an import). One that is not known decides
			// nothing here: the tree is then not whole (SettleMavenManaged).
			sv, _ := e.value(r.writtenScope, overlay)
			if sv.why == "" {
				scope = mvnRowScope(sv.text, r.inPlugin)
			}
			// A reference left in it (a property no context sets) is not a
			// scope: Maven refuses such a build.
			readScope, scopeDecided = sv.text, sv.why == "" && !strings.Contains(sv.text, "${")
			bomImport = r.managed && typ.why == "" && sv.why == "" && typ.text == "pom" && sv.text == "import"
		}
		out[i].dep = model.LibyearDep{Name: name, Requirement: name + ":", Type: scope, Manager: "maven", ManagedEntry: r.managed, BOMImport: bomImport}
		// A system dependency is read from its systemPath, never from the
		// reactor (round 1 of the review, F2-4).
		out[i].ask = mvnAskOf(p.kind, p.kindWhy == "", scopeDecided, readScope)
		if r.managed || r.inPlugin || pi < 0 || pi >= len(states) {
			continue
		}
		switch states[pi] {
		case mvnOn:
			replaced[p.written] = true
			if r.version != "" {
				withVersion[p.written] = true
			}
		case mvnUnknown:
			if r.version != "" {
				maybe[p.written] = append(maybe[p.written], p.version)
			}
		}
	}
	// The declarations of the build, and for each key they mean (once
	// interpolated) the last of them: Maven gives a managed version to ONE
	// declaration of a key, the last (its injector files the declarations by
	// key; case s1 088, where it then refuses the build for the other). Two
	// declarations WRITTEN alike are refused earlier, as duplicates, and are
	// each given the managed version as they were before the stages.
	last := map[string]int{}
	for i, r := range rows {
		if out[i].none || r.managed || r.inPlugin {
			continue
		}
		p := &made[i]
		pi := p.profile
		own := pi < 0 || pi >= len(states)
		if (own && !replaced[p.written]) || (!own && states[pi] == mvnOn) {
			p.build = true
			last[p.key] = i
		}
	}
	gap := tailGap
	for i, r := range rows {
		if out[i].none {
			continue
		}
		p := made[i]
		dep := &out[i].dep
		own := p.profile < 0 && !r.managed && !r.inPlugin
		withhold := func(why string) {
			dep.Version, dep.Requirement, dep.VersionSource, dep.VersionHosts = "", dep.Name+":", "", nil
			dep.VersionReason = why
		}
		switch {
		case own && r.version != "" && replaced[p.written]:
			out[i].dropped = true
		case p.version.why != "":
			withhold(p.version.why)
		case p.version.text != "":
			dep.Version, dep.Requirement = p.version.text, dep.Name+":"+p.version.text
			if p.far && !strings.Contains(p.version.text, "${") {
				dep.VersionHosts = chainHostList
			}
			if own {
				for _, other := range maybe[p.written] {
					// A profile whose state is not known declares it too: the
					// same version either way is a version.
					if other.why != "" || other.text != p.version.text {
						withhold(model.VersionReasonProfileNotDetermined)
						break
					}
				}
			}
		case p.kindWhy != "":
			// Which entry manages it is told by its type and classifier.
			withhold(p.kindWhy)
		default:
			v, found, stop, via, g, before := e.managedVersion(rd, p.group, p.artifact, p.kind)
			if p.build && last[p.key] != i && made[last[p.key]].written != p.written {
				// Another declaration of the build means the same key and
				// comes after it: the managed version is that one's.
				break
			}
			if withVersion[p.written] {
				// A profile that is on declares it with a version: that
				// declaration is the build's, and no managed version is
				// given to this one.
				g, before = worseReason(g, model.VersionReasonProfileManaged), worseReason(before, model.VersionReasonProfileManaged)
			}
			if len(maybe[p.written]) > 0 {
				g, before = worseReason(g, model.VersionReasonProfileNotDetermined), worseReason(before, model.VersionReasonProfileNotDetermined)
			}
			gap = worseReason(gap, g)
			switch {
			case found && before == "":
				dep.Version, dep.VersionSource = v, SourceManaged
				dep.VersionHosts = mergeHosts(chainHostList, via)
			case found:
				dep.VersionReason = before
			case gap != "":
				dep.VersionReason = gap
			case stop:
				// An entry manages it and cannot say at what version: its
				// version is empty, or holds a reference nothing sets or
				// that names a value this reader does not read. Withheld
				// with the reason (review 16, L3: case r05, a version
				// ${project.url}, had none).
				dep.VersionReason = model.VersionReasonValueNotRead
			}
		}
	}
	return out
}

// readPomAlone reads one pom with no clone around it: by the stages, as a
// build of that one pom with no command line, no parent that can be found
// and no file to look for; and a text that is not a pom Maven can read, by
// its text alone (parsers.go: parsePomVersions).
//
// A dependency that writes no version is given none: what manages it is the
// tree's to say (pomTree.read), and a pom alone has no tree.
func readPomAlone(content string) []model.LibyearDep {
	m, err := decodePom(content, "")
	if err != nil {
		deps, _ := parsePomVersions(content, pomProfileEnv{})
		return deps
	}
	t := newPomTree("", nil)
	e := &mvnEffective{tree: t, role: mvnRoleBuild, chain: []*pomModel{m}, artifact: m.artifact, group: m.group, version: m.version}
	e.layers = []*mvnInjected{injectProfiles(m, t.profileStates(nil, m, mvnRoleBuild, ""))}
	if m.parent != nil {
		e.parentGroup, e.parentVer = m.parent.group, m.parent.version
		if e.group == "" {
			e.group = m.parent.group
		}
		if e.version == "" {
			e.version = m.parent.version
		}
	}
	stripped := stripXMLComments(content)
	var spans pomSpans
	if len(m.profiles) > 0 {
		var ok bool
		if spans, ok = pomProfileSpansOf(stripped); !ok || len(spans) != len(m.profiles) {
			spans = nil
		}
	}
	var deps []model.LibyearDep
	for _, r := range valueRowsWith(mvnUnmanaged{e}, e.layers[0].states, m, "", nil, pomScanRows(stripped), spans, nil) {
		if !r.none && !r.dropped {
			deps = append(deps, r.dep)
		}
	}
	return deps
}

// mvnUnmanaged is an effective model that gives no managed version.
type mvnUnmanaged struct{ *mvnEffective }

func (mvnUnmanaged) managedVersion(*mvnReading, string, string, pomDepKind) (string, bool, bool, []string, string, string) {
	return "", false, false, nil, "", ""
}
