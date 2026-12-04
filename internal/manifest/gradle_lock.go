// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"math/bits"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Stage H: lock state decides (summary/76, proposal 3; the plan's section 6,
// decisions D6 and D7). Ported from Gradle 9.9.1:
//
//   - where the lock state is: <projectDir>/gradle.lockfile, prefixed
//     "buildscript-" for the script classpath, unless dependencyLocking's
//     lockFile moves it; and, for a lock id the unique file has no state
//     for, the legacy <projectDir>/gradle/dependency-locks/<id>.lockfile
//     (dependency-management org/gradle/internal/locking/
//     LockFileReaderWriter.java 55-121, DefaultDependencyLockingProvider
//     findLockedModules 157-172);
//   - when it is used: only for a configuration whose locking is activated
//     (loadLockState is called for those alone); DEFAULT mode validates
//     strictly (a resolution that leaves the lock state fails the build),
//     LENIENT does not, STRICT also refuses a locked configuration with no
//     state (DefaultDependencyLockingProvider 114-140);
//   - the file's format (LockFileReaderWriter.readUniqueLockFile 143-167,
//     parseLine 183-197, collectEmptyLockIds 169-174) and a module line's
//     (DependencyLockingNotationConverter.convertFromLockNotation: exactly
//     three parts by ':').

// GradleLockEntry is one module line of a gradle.lockfile: the module and
// the lock ids (configurations) it is locked for.
type GradleLockEntry struct {
	Group, Name, Version string
	IDs                  []string
}

// GradleLockState is a gradle.lockfile as Gradle reads it.
type GradleLockState struct {
	Entries []GradleLockEntry
	// ByID is each lock id's modules, "group:name" -> version; an id listed
	// on the empty= line has a state with no module.
	ByID map[string]map[string]string
	// Malformed: a line Gradle refuses as it reads the file (parseLine: not
	// exactly two parts by '='). Gradle then fails
	// every resolution of a locked configuration of the project.
	Malformed bool
	// BadIDs are the lock ids a module that is not group:name:version is
	// listed for: Gradle parses a module when it loads that id's state
	// (DefaultDependencyLockingProvider.loadLockState 123-126,
	// parseLockNotation 200-208), so only a resolution of those ids fails
	// (review 47, M-1).
	BadIDs map[string]bool
	// unreadable: the file is there and the reader may not read it (a
	// link out of the clone, too large): Gradle reads it; its state is
	// not known (stage H only).
	unreadable bool
}

// ParseGradleLockfile reads a gradle.lockfile: the ONE reading of the
// format, used by the lockfile inventory (collector) and by the reader's
// stage H.
func ParseGradleLockfile(data []byte) GradleLockState {
	st := GradleLockState{ByID: map[string]map[string]string{}}
	// Files.lines: a line ends at \n, \r\n or \r; the line is not trimmed;
	// a byte-order mark is a character of the first line.
	text := strings.ReplaceAll(strings.ReplaceAll(string(data), "\r\n", "\n"), "\r", "\n")
	var empty []string
	for _, line := range strings.Split(text, "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "empty=") {
			if len(line) > len("empty=") {
				empty = append(empty, javaSplit(line[len("empty="):], ',')...)
			}
			continue
		}
		parts := javaSplit(line, '=')
		if len(parts) != 2 {
			st.Malformed = true
			continue
		}
		coords := javaSplit(parts[0], ':')
		if len(coords) != 3 {
			for _, id := range javaSplit(parts[1], ',') {
				if st.BadIDs == nil {
					st.BadIDs = map[string]bool{}
				}
				st.BadIDs[id] = true
			}
			continue
		}
		e := GradleLockEntry{Group: coords[0], Name: coords[1], Version: coords[2], IDs: javaSplit(parts[1], ',')}
		st.Entries = append(st.Entries, e)
		for _, id := range e.IDs {
			if st.ByID[id] == nil {
				st.ByID[id] = map[string]string{}
			}
			st.ByID[id][e.Group+":"+e.Name] = e.Version
		}
	}
	for _, id := range empty {
		if st.ByID[id] == nil {
			st.ByID[id] = map[string]string{}
		}
	}
	return st
}

// javaSplit is String.split with a one-character separator: the parts in
// order, trailing empty parts removed, the string itself when the
// separator is not in it ("" gives one empty part).
func javaSplit(s string, sep byte) []string {
	parts := strings.Split(s, string(sep))
	if len(parts) == 1 {
		return parts
	}
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	return parts
}

// gLockClasspath is the classpath whose lock state answers for a
// declaration: the declaring configuration's compile classpath, its runtime
// one for runtimeOnly (DefaultJvmFeature 196-200, 271-279: compileClasspath
// extends implementation and compileOnly, which extend api and
// compileOnlyApi; runtimeClasspath implementation and runtimeOnly; the test
// classpaths implementation and the test configurations). A configuration
// of another plugin has no answer here.
var gLockClasspath = map[string]string{
	"implementation": "compileClasspath", "api": "compileClasspath", "compileOnly": "compileClasspath", "compileOnlyApi": "compileClasspath",
	"runtimeOnly": "runtimeClasspath", "testImplementation": "testCompileClasspath", "testCompileOnly": "testCompileClasspath",
	"testRuntimeOnly": "testRuntimeClasspath", "annotationProcessor": "annotationProcessor",
}

// gLockAnswer is what lock state says of one declaration on one project.
type gLockAnswer struct {
	applies         bool // false: the declaration's own version stands
	version, source string
	reason          string // withheld
}

// lockState reads a project's lock state for one lock id (nil: none).
func (e *gEval) lockState(p *gProject, id string) (mods map[string]string, malformed bool) {
	file := p.lockFile
	if file == "" {
		file = filepath.Join(p.dir, "gradle.lockfile")
	}
	if st, ok := e.lockFileState(file); ok {
		if st.Malformed || st.BadIDs[id] || st.unreadable {
			return nil, true
		}
		if m, has := st.ByID[id]; has {
			return m, false
		}
	}
	legacy := filepath.Join(p.dir, "gradle", "dependency-locks", id+".lockfile")
	if l, done := e.legacy[legacy]; done {
		return l.mods, l.malformed
	}
	mods, malformed = e.legacyState(legacy)
	if e.legacy == nil {
		e.legacy = map[string]gLegacyLock{}
	}
	e.legacy[legacy] = gLegacyLock{mods, malformed}
	return mods, malformed
}

// gLegacyLock is a legacy lock file's state, read once per path (review
// 49: it was resolved again for every declaration on every project).
type gLegacyLock struct {
	mods      map[string]string
	malformed bool
}

// legacyState reads one legacy per-configuration lock file.
func (e *gEval) legacyState(legacy string) (map[string]string, bool) {
	content, ok := e.readLock(legacy)
	if !ok && e.t.gradleExists(legacy) {
		return nil, true // there, and not readable here: not known
	}
	if ok {
		if !utf8.ValidString(content) {
			return nil, true
		}
		m := map[string]string{}
		for _, line := range strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
			// readLegacyLockFile: comment and blank lines dropped (trimmed).
			v := strings.TrimSpace(line)
			if v == "" || strings.HasPrefix(v, "#") {
				continue
			}
			c := javaSplit(line, ':')
			if len(c) != 3 {
				return nil, true
			}
			m[c[0]+":"+c[1]] = c[2]
		}
		return m, false
	}
	return nil, false
}

func (e *gEval) lockFileState(path string) (GradleLockState, bool) {
	if st, ok := e.locks[path]; ok {
		return st, st.ByID != nil
	}
	content, ok := e.readLock(path)
	if !ok {
		st := GradleLockState{}
		if e.t.gradleExists(path) {
			// There (inside, or through a link out of the clone) and not
			// read here: Gradle reads it.
			st = GradleLockState{ByID: map[string]map[string]string{}, unreadable: true}
		}
		e.locks[path] = st
		return st, st.unreadable
	}
	st := ParseGradleLockfile([]byte(content))
	if !utf8.ValidString(content) {
		// Gradle reads the file with Files.lines(UTF-8), which throws on a
		// malformed byte: the file is refused (the inventory of lock files
		// keeps what it can read of it; this is Gradle's reading).
		st.Malformed = true
	}
	e.locks[path] = st
	return st, true
}

// readLock reads a lock file inside the clone as its bytes (Gradle decodes
// them itself: a byte-order mark is part of the first line, review 47
// L-1), following a link that stays inside the clone as a build file's is
// followed (O5).
func (e *gEval) readLock(path string) (string, bool) {
	data, ok := e.readRaw(path)
	if !ok {
		return "", false
	}
	return string(data), true
}

// lockFor answers for a declaration of "group:name".
func (e *gEval) lockFor(p *gProject, config, name, declared string) gLockAnswer {
	cp, ok := gLockClasspath[config]
	if !ok || p == nil {
		return gLockAnswer{}
	}
	// The configuration's locking as the statements left it, in the order
	// they ran: lockAllConfigurations and unlockAllConfigurations are
	// configureEach actions on every configuration
	// (DefaultDependencyLockingHandler 49-60), so a later one, or a later
	// (de)activation of the configuration itself, wins (review 47, O5).
	activated := p.lockDefault == 1
	if on, set := p.lockConf[cp]; set {
		activated = on
	}
	unknown := p.lockUnknown || p.wild || p.lockMode == "?"
	if !activated && !unknown {
		return gLockAnswer{}
	}
	withhold := gLockAnswer{applies: true, reason: model.VersionReasonValueNotRead}
	if p.lockIgnoredBad || p.lockFileUnknown {
		// An ignoredDependencies pattern Gradle refuses
		// (LockEntryFilterFactory.validateNotation), or lock state in a file
		// the reader cannot name: not known.
		return withhold
	}
	if gradleLockIgnored(p.lockIgnored, name) {
		// Ignored entries leave the lock state and its validation
		// (loadLockState 125, DefaultDependencyLockingState): the
		// declaration stands.
		return gLockAnswer{}
	}
	mods, malformed := e.lockState(p, cp)
	if malformed {
		if activated {
			return withhold // Gradle refuses the lock file
		}
		return gLockAnswer{}
	}
	locked, has := mods[name]
	if !activated || unknown {
		// Whether locking is on is not known (D6), also after an
		// activation, when a later statement the reader could not read
		// (a deactivation, a mode, an ignore list) may have changed it
		// (review 48, H-L): the lock decides where it and the declaration
		// agree, and nothing is said where they do not.
		switch {
		case mods == nil && activated && p.lockMode == "?":
			return withhold // a mode not read may be STRICT, which refuses no state
		case mods == nil:
			return gLockAnswer{}
		case has && locked == declared:
			return gLockAnswer{applies: true, version: locked, source: model.VersionSourceLocked}
		}
		return withhold
	}
	if mods == nil {
		if p.lockMode == "STRICT" {
			return withhold // MissingLockStateException
		}
		return gLockAnswer{} // no state: nothing constrains the resolution
	}
	if p.lockMode == "LENIENT" {
		// The state is a constraint, not validated: a static declaration
		// above it wins (measured); anything else is resolution.
		switch {
		case has && declared == locked:
			return gLockAnswer{applies: true, version: locked, source: model.VersionSourceLocked}
		case has && gradleIsVersion(declared) && gradleCompareVersions(declared, locked) > 0:
			return gLockAnswer{}
		case !has:
			return gLockAnswer{}
		}
		return withhold
	}
	if !has {
		return withhold // a resolution that leaves the lock state fails
	}
	return gLockAnswer{applies: true, version: locked, source: model.VersionSourceLocked}
}

// applyLocks is stage H over the rows of one manifest: each declaration is
// answered on every project it was declared for; projects that answer
// differently withhold it.
func (e *gEval) applyLocks(decls []gradleDecl) {
	for k := range decls {
		d := &decls[k]
		if d.managed || d.config == "classpath" {
			continue
		}
		var targets []*gProject
		for w, word := range d.evTargets {
			for word != 0 {
				bit := bits.TrailingZeros64(word)
				word &^= 1 << uint(bit)
				if k := w*64 + bit; k < len(e.order) {
					targets = append(targets, e.order[k])
				}
			}
		}
		if len(targets) == 0 {
			targets = []*gProject{e.projects[d.evTarget]}
		}
		var first gLockAnswer
		agree := true
		for i, t := range targets {
			a := e.lockFor(t, d.config, d.group+":"+d.artifact, d.version)
			if i == 0 {
				first = a
			} else if a != first {
				agree = false
				break
			}
		}
		switch {
		case !agree:
			d.version, d.source, d.reason = "", "", model.VersionReasonValueNotRead
		case first.applies && first.reason != "":
			d.version, d.source, d.reason = "", "", first.reason
		case first.applies:
			d.version, d.source, d.reason = first.version, first.source, ""
		}
	}
}

// gradleLockIgnored: name (group:module) matches one of the
// ignoredDependencies patterns: "group:module", either part ending in "*"
// for a prefix (LockEntryFilterFactory 63-69, 137-142).
func gradleLockIgnored(patterns []string, name string) bool {
	group, module, _ := strings.Cut(name, ":")
	match := func(test, candidate string) bool {
		if p, wild := strings.CutSuffix(test, "*"); wild {
			return strings.HasPrefix(candidate, p)
		}
		return test == candidate
	}
	for _, pat := range patterns {
		g, m, _ := strings.Cut(pat, ":")
		if match(g, group) && match(m, module) {
			return true
		}
	}
	return false
}

// gradleLockPatternValid is LockEntryFilterFactory.validateNotation for
// ignoredDependencies: two parts by ':', a '*' only at the end of a part,
// and not both parts "*".
func gradleLockPatternValid(pat string) bool {
	parts := javaSplit(pat, ':')
	if len(parts) != 2 {
		return false
	}
	for _, part := range parts {
		if strings.Contains(part, "*") && !strings.HasSuffix(part, "*") {
			return false
		}
	}
	return !(parts[0] == "*" && parts[1] == "*")
}

// gradleLockChain reads a statement of the lock state's DSL as one dotted
// chain, a configuration named by getByName('x'), named('x') or ['x'] as
// .x, a project by project(':x') as "project(:x)": the chain, and the
// tokens after it (the call's or the assignment's arguments). ok is false
// for any other shape.
func gradleLockChain(stmt []gradleTok) (chain string, rest []gradleTok, ok bool) {
	var sb strings.Builder
	k := 0
	for k < len(stmt) {
		t := stmt[k]
		switch {
		case t.kind == 'i':
			text := t.text
			for _, m := range []string{"getByName", "named", "getAt", "project"} {
				if (text == m || strings.HasSuffix(text, "."+m)) && k+3 < len(stmt) && stmt[k+1].text == "(" && stmt[k+2].kind == 's' && stmt[k+3].text == ")" {
					base := strings.TrimSuffix(text, m)
					if m == "project" {
						text = base + "project(" + stmt[k+2].text + ")"
					} else {
						text = base + stmt[k+2].text
					}
					k += 3
					break
				}
			}
			sb.WriteString(text)
			k++
		case t.kind == 'p' && t.text == "." && k+1 < len(stmt) && stmt[k+1].kind == 'i':
			sb.WriteString(".")
			k++
		case t.kind == 'p' && t.text == "?" && k+2 < len(stmt) && stmt[k+1].text == "." && stmt[k+2].kind == 'i':
			sb.WriteString(".")
			k += 2
		case t.kind == 'p' && t.text == "[" && k+2 < len(stmt) && stmt[k+1].kind == 's' && stmt[k+2].text == "]":
			sb.WriteString("." + stmt[k+1].text)
			k += 3
		case t.kind == 'p' && (t.text == "(" || t.text == "="):
			return sb.String(), stmt[k:], sb.Len() > 0
		case t.kind == 's' || t.kind == 'i':
			return sb.String(), stmt[k:], sb.Len() > 0 // command syntax: lockMode 'STRICT'
		default:
			return sb.String(), stmt[k:], false
		}
	}
	return sb.String(), nil, sb.Len() > 0
}

// gradleLockMethods are the configuration-container methods that name no
// configuration (a block under them is not the configuration's).
var gradleLockMethods = map[string]bool{"matching": true, "withType": true, "findAll": true, "filter": true, "each": true, "forEach": true,
	"findByName": true, "create": true, "register": true, "maybeCreate": true, "configure": true, "named": true, "getByName": true,
	"getAt": true, "get": true}

// lockContext reads the blocks the walk is in, from the innermost
// dependencyLocking or configurations block out: inLocking (a
// dependencyLocking block, of the project or the root), conf (the
// configuration: "*" for configurations.all and configureEach, "" for
// none), and whether the blocks are ones the reader knows.
func gradleLockContext(stack []string) (inLocking, root bool, conf string, known bool) {
	start := -1
	for k := len(stack) - 1; k >= 0; k-- {
		s := strings.TrimPrefix(stack[k], "project.")
		if s == "buildscript" {
			return false, false, "", false // the script classpath's: no row's
		}
		if s == "dependencyLocking" || s == "rootProject.dependencyLocking" || s == "configurations" || strings.HasPrefix(s, "configurations.") {
			if start < 0 {
				start = k
			}
		}
	}
	if start < 0 {
		return false, false, "", true
	}
	// the outermost block of the run that begins at start
	for start > 0 {
		s := strings.TrimPrefix(stack[start-1], "project.")
		if s == "configurations" || strings.HasPrefix(s, "configurations.") {
			start--
			continue
		}
		break
	}
	rest := stack[start:]
	first := strings.TrimPrefix(rest[0], "project.")
	switch {
	case first == "dependencyLocking" || first == "rootProject.dependencyLocking":
		return len(rest) == 1, first != "dependencyLocking", "", len(rest) == 1
	case first == "configurations":
		if len(rest) < 2 {
			return false, false, "", false
		}
		conf = rest[1]
		rest = rest[2:]
	default:
		c := strings.TrimPrefix(first, "configurations.")
		c = strings.TrimSuffix(c, ".resolutionStrategy")
		if strings.HasSuffix(first, ".resolutionStrategy") {
			rest = append([]string{"resolutionStrategy"}, rest[1:]...)
		} else {
			rest = rest[1:]
		}
		conf = c
	}
	if conf == "all" || conf == "configureEach" {
		conf = "*"
	} else if conf == "" || strings.ContainsAny(conf, "()[]") || gradleLockMethods[conf] || strings.Contains(conf, ".") {
		return false, false, "", false
	}
	for _, s := range rest {
		if s != "resolutionStrategy" {
			return false, false, "", false
		}
	}
	return false, false, conf, true
}

// evLocking reads a statement of the lock state's DSL on the target
// (stage H), or, a shape the reader does not know, makes the lock state of
// every project it may reach unknown (review 47, I2: the rule replaces the
// spellings).
func (b *gradleBuild) evLocking(toks []gradleTok, i int, stack []string) {
	ev := b.ev
	e := ev.e
	stmt, end := b.statement(toks, i)
	e.lockRead(ev.file, i, end)
	targets := []*gProject{ev.target}
	unknown := func() {
		for _, p := range targets {
			p.lockUnknown = true
		}
	}
	if end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" {
		return // a block's opening: its statements are read one by one
	}
	chain, rest, ok := gradleLockChain(stmt)
	for {
		if c, cut := strings.CutPrefix(chain, "project."); cut {
			chain = c
			continue
		}
		break
	}
	switch {
	case strings.HasPrefix(chain, "rootProject."):
		targets, chain = []*gProject{e.projects[":"]}, strings.TrimPrefix(chain, "rootProject.")
	case strings.HasPrefix(chain, "project("):
		close := strings.Index(chain, ").")
		if close < 0 {
			ok = false
			break
		}
		if p := e.relativeProject(ev.target, chain[len("project("):close]); p != nil {
			targets = []*gProject{p}
		} else {
			ok = false
		}
		chain = chain[close+2:]
	}
	inLocking, rootCtx, conf, known := gradleLockContext(stack)
	if rootCtx {
		targets = []*gProject{e.projects[":"]}
	}
	if !ok || !known {
		unknown()
		return
	}
	if ev.poison > 0 || ev.task > 0 || ev.deferred > 0 {
		// Under a condition the reader cannot decide, in a task's closure,
		// or in a closure that runs later or never (review 47, O5).
		unknown()
		return
	}
	if dl, cut := strings.CutPrefix(chain, "dependencyLocking."); cut {
		if inLocking || conf != "" {
			unknown()
			return
		}
		chain, inLocking = dl, true
	}
	// (de)activateDependencyLocking on a configuration
	if base, on := strings.CutSuffix(chain, "activateDependencyLocking"); on {
		on = !strings.HasSuffix(base, "de")
		base = strings.TrimSuffix(base, "de")
		base = strings.TrimSuffix(strings.TrimSuffix(base, "."), "resolutionStrategy")
		base = strings.TrimSuffix(base, ".")
		c := conf
		if base != "" {
			cc, isConf := strings.CutPrefix(base, "configurations.")
			if !isConf || c != "" || inLocking {
				unknown()
				return
			}
			c = cc
			if c == "all" || c == "configureEach" {
				c = "*"
			}
			if strings.ContainsAny(c, ".()") || gradleLockMethods[c] {
				unknown()
				return
			}
		}
		if c == "" || inLocking || len(rest) < 2 || rest[0].text != "(" || rest[1].text != ")" {
			unknown()
			return
		}
		for _, p := range targets {
			p.lockSet(c, on)
		}
		return
	}
	if !inLocking || conf != "" {
		unknown()
		return
	}
	switch chain {
	case "lockAllConfigurations", "unlockAllConfigurations":
		for _, p := range targets {
			p.lockSet("*", chain == "lockAllConfigurations")
		}
	case "lockMode", "lockMode.set":
		mode := "?"
		for _, t := range rest {
			for _, m := range []string{"LENIENT", "STRICT", "DEFAULT"} {
				if (t.kind == 'i' && (t.text == "LockMode."+m || t.text == m)) || (t.kind == 's' && t.text == m) {
					mode = m
				}
			}
		}
		if mode == "DEFAULT" {
			mode = ""
		}
		for _, p := range targets {
			p.lockMode = mode
		}
	case "lockFile", "lockFile.set":
		args := rest
		if len(args) > 0 && args[0].kind == 'p' && args[0].text == "=" {
			args = args[1:]
		}
		args = gradleUnparen(args)
		path, found := "", false
		if len(args) == 4 && args[0].kind == 'i' && args[1].text == "(" && args[2].kind == 's' && args[3].text == ")" {
			// layout.projectDirectory.file('x'): the project's directory;
			// rootProject.layout..: the root's.
			switch strings.TrimPrefix(args[0].text, "project.") {
			case "layout.projectDirectory.file":
				path, found = filepath.Join(ev.target.dir, filepath.FromSlash(args[2].text)), true
			case "rootProject.layout.projectDirectory.file":
				path, found = filepath.Join(e.projects[":"].dir, filepath.FromSlash(args[2].text)), true
			}
		}
		if !found {
			path, found = b.evFile(args)
		}
		for _, p := range targets {
			if found && e.t.within(path) {
				p.lockFile, p.lockFileUnknown = path, false
			} else {
				p.lockFileUnknown = true // a value the reader cannot work out, or a file outside the clone
			}
		}
	case "ignoredDependencies", "ignoredDependencies.add", "ignoredDependencies.addAll", "ignoredDependencies.set":
		args := rest
		if len(args) > 0 && args[0].kind == 'p' && args[0].text == "=" {
			args = args[1:]
		}
		args = gradleUnparen(args)
		if len(args) >= 2 && args[0].text == "[" && args[len(args)-1].text == "]" {
			args = args[1 : len(args)-1]
		}
		var pats []string
		for _, part := range gradleSplit(args) {
			if len(part) != 1 || part[0].kind != 's' {
				unknown()
				return
			}
			// LockEntryFilterFactory.forParameter 41: String.split, which
			// drops trailing empty parts (review 48, L1).
			pats = append(pats, javaSplit(part[0].text, ',')...)
		}
		for _, p := range targets {
			if chain == "ignoredDependencies" || chain == "ignoredDependencies.set" {
				p.lockIgnored = nil
			}
			for _, pat := range pats {
				if !gradleLockPatternValid(pat) {
					p.lockIgnoredBad = true
				}
				p.lockIgnored = append(p.lockIgnored, pat)
			}
		}
	default:
		unknown()
	}
}

// lockSet records a (de)activation: of one configuration, or of every one
// ("*", which replaces what each was set to).
func (p *gProject) lockSet(conf string, on bool) {
	if conf == "*" {
		p.lockConf = nil
		p.lockDefault = -1
		if on {
			p.lockDefault = 1
		}
		return
	}
	if p.lockConf == nil {
		p.lockConf = map[string]bool{}
	}
	p.lockConf[conf] = on
}
