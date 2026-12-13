// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
)

// The writes the evaluator does not model (review 47, O1 and O2: the
// safety net of review 46 caught spellings of a write's TARGET, not the
// FORMS a write takes). A Groovy or Kotlin build script can change a name
// with any assignment operator in any position of an expression, through
// control flow written without braces, through a map's methods or an
// alias of the map, and through a binding: the evaluator models the common
// sure forms (a plain "=" that begins a statement, onto a plain name, a
// dotted name or ext[".."]; the setters it reads), and this scan, of the
// file's text and independent of the shape of the statement, finds every
// other assignment operator and mutating call and the names its left side
// or receiver can reach. Those names are not known from then on in the
// build (gEval.suspect): a read of one is unknown, never the value before
// the write.

// gwTok is a token of the scan: 'i' an identifier (without dots), 'n' a
// number, 's' a string literal, 'o' an operator or punctuation, 'l' the end
// of a line or a ';'.
type gwTok struct {
	kind byte
	text string
}

// gwOps are the operators of more than one character, longest first.
var gwOps = []string{">>>=", "<<=", ">>=", "**=", "===", "!==", "==~", "..<", "?.", "?:", "*.", "..", "->", "==", "!=", "<=", ">=", "=~",
	"+=", "-=", "*=", "/=", "%=", "&=", "|=", "^=", "?=", "++", "--", "<<", "&&", "||", "::"}

// gwCompound are the assignment operators other than "=".
var gwCompound = map[string]bool{"+=": true, "-=": true, "*=": true, "/=": true, "%=": true, "&=": true, "|=": true, "^=": true,
	"<<=": true, ">>=": true, ">>>=": true, "**=": true, "?=": true}

// gwReceiverWords name the project, its extra properties or the closure's
// own objects: not a name a write sets.
var gwReceiverWords = map[string]bool{"project": true, "rootProject": true, "ext": true, "extra": true, "this": true, "it": true,
	"owner": true, "delegate": true, "getExt": true, "getExtensions": true, "extensions": true, "extraProperties": true,
	"getExtraProperties": true, "getRootProject": true, "getProject": true, "def": true, "val": true, "var": true, "final": true}

// gwMutators are the methods that change their receiver (a map, a list,
// a property) or set a name given as their first argument.
var gwMutators = map[string]bool{"put": true, "putAll": true, "putIfAbsent": true, "putAt": true, "remove": true, "clear": true,
	"leftShift": true, "compute": true, "computeIfAbsent": true, "computeIfPresent": true, "merge": true,
	"replace": true, "replaceAll": true, "add": true, "addAll": true, "removeAll": true, "retainAll": true, "set": true, "setProperty": true,
	"setVariable": true, "with": true, "tap": true, "also": true, "apply": true, "run": true, "let": true, "setVersion": true,
	"setGroup": true, "setAt": true}

// gwNamedFirst are the mutators whose first argument, a literal, is the
// name they set.
var gwNamedFirst = map[string]bool{"put": true, "putAt": true, "putIfAbsent": true, "set": true, "setProperty": true, "setVariable": true}

// gwControl are the words after which a statement is the body of a
// control-flow construct written without braces.
var gwControl = map[string]bool{"if": true, "while": true, "for": true, "catch": true, "switch": true, "when": true}

// gwContinues are the words after which the next line goes on the same
// statement, or is a body of the construct.
var gwContinues = map[string]bool{"else": true, "do": true, "try": true, "return": true, "assert": true, "case": true, "in": true,
	"is": true, "throw": true, "new": true, "as": true, "instanceof": true}

// gwDeclWords may begin a declaration of a local.
var gwDeclWords = map[string]bool{"def": true, "val": true, "var": true, "final": true, "static": true, "private": true, "public": true,
	"protected": true, "const": true, "lateinit": true}

// gradleWriteScan lexes a script for the scan, in lang (a block comment
// ends as gradleTokens ends it: gradleCommentEnd).
func gradleWriteScan(src string, lang gradleLang) []gwTok {
	var out []gwTok
	n := len(src)
	for i := 0; i < n; {
		c := src[i]
		switch {
		case c == '\n' || c == ';':
			out = append(out, gwTok{kind: 'l'})
			i++
		case c == ' ' || c == '\t' || c == '\r' || c == '\f':
			i++
		case c == '\\' && i+1 < n && src[i+1] == '\n':
			i += 2 // a continued line
		case c == '/' && i+1 < n && src[i+1] == '/':
			for i < n && src[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && src[i+1] == '*':
			i = gradleCommentEnd(src, i, lang)
		case c == '\'' || c == '"':
			text, next := gradleString(src, i)
			out = append(out, gwTok{kind: 's', text: text})
			i = next
		case gradleIdentStart(c) || c == '$':
			j := i + 1
			for j < n && (gradleIdentPart(src[j]) || src[j] == '$') {
				j++
			}
			out = append(out, gwTok{kind: 'i', text: src[i:j]})
			i = j
		case c >= '0' && c <= '9':
			j := i + 1
			for j < n && (gradleIdentPart(src[j]) || (src[j] == '.' && j+1 < n && src[j+1] >= '0' && src[j+1] <= '9')) {
				j++
			}
			out = append(out, gwTok{kind: 'n', text: src[i:j]})
			i = j
		default:
			op := src[i : i+1]
			for _, o := range gwOps {
				if strings.HasPrefix(src[i:], o) {
					op = o
					break
				}
			}
			out = append(out, gwTok{kind: 'o', text: op})
			i += len(op)
		}
	}
	return out
}

// gwScan is one file's scan.
type gwScan struct {
	toks    []gwTok
	partner []int
	kotlin  bool
	names   map[string]bool
	aliases map[string][]string
	// locals: the names the file declares (def, val, var): a local named
	// version is no project's version (review 50: a map named version).
	locals map[string]bool
	// aliasDone: the alias's names were added (once: review 48, B2).
	aliasDone map[string]bool
	// all: a write whose name is computed (ext["${..}"] = ..): any name.
	all bool
	// steps counts the tokens the scan's walks visit, charged to the
	// build's work bound (review 48, B1).
	steps int
	// enclosing is, for each token, the index of the bracket it is
	// directly inside (-1 at the top).
	enclosing []int
}

// gradleUnmodelledWrites gives the names a script may write by a form
// the evaluator does not model.
//
// all is true when a write's name is computed (any name may be written);
// steps is the work the scan did, which the caller charges.
func gradleUnmodelledWrites(src string, kotlin bool) (names map[string]bool, all bool, steps int) {
	lang := gradleGroovy
	if kotlin {
		lang = gradleKotlin
	}
	s := &gwScan{toks: gradleWriteScan(src, lang), kotlin: kotlin, names: map[string]bool{}, aliases: map[string][]string{}, aliasDone: map[string]bool{},
		locals: map[string]bool{}}
	s.match()
	for k, t := range s.toks {
		if t.kind == 'i' && (t.text == "def" || t.text == "val" || t.text == "var") && k+1 < len(s.toks) && s.toks[k+1].kind == 'i' {
			s.locals[s.toks[k+1].text] = true
		}
	}
	s.steps = len(s.toks)
	for k, t := range s.toks {
		switch {
		case s.kotlin && t.kind == 'i' && t.text == "var":
			s.delegatedVar(k)
		case t.kind == 'o' && gwCompound[t.text], t.kind == 'o' && t.text == "<<":
			s.addLHS(k)
		case t.kind == 'o' && (t.text == "++" || t.text == "--"):
			if k > 0 && (s.toks[k-1].kind == 'i' || s.is(k-1, "]") || s.is(k-1, ")")) {
				s.addLHS(k)
			} else {
				s.addChainFrom(k + 1)
			}
		case t.kind == 'o' && t.text == "=":
			s.assignment(k)
		case t.kind == 'i' && gwMutators[t.text] && k+1 < len(s.toks) && (s.is(k+1, "(") || s.is(k+1, "{")):
			s.mutator(k)
		}
	}
	return s.names, s.all, s.steps
}

// delegatedVar: Kotlin "var x: T by extra" (or by any delegate): a write
// to x is the delegate's setter, which the evaluator does not model
// (review 48, U).
func (s *gwScan) delegatedVar(k int) {
	if k+1 >= len(s.toks) || s.toks[k+1].kind != 'i' {
		return
	}
	// var NAME [: Type] by ..: the declaration's own tokens only (a type
	// is identifiers, dots, "?", and generics' "<", ">" and ","), so a
	// line of many declarations is not read again for each (review 49).
	for j := k + 2; j < len(s.toks); j++ {
		s.steps++
		t := s.toks[j]
		switch {
		case t.kind == 'i' && t.text == "by":
			s.names[s.toks[k+1].text] = true
			return
		case t.kind == 'i' && (t.text == "var" || t.text == "val"):
			return
		case t.kind == 'i', s.is(j, ":"), s.is(j, "."), s.is(j, "?"), s.is(j, "<"), s.is(j, ">"), s.is(j, ","):
			continue
		}
		return
	}
}

func (s *gwScan) is(k int, text string) bool {
	return k >= 0 && k < len(s.toks) && s.toks[k].kind == 'o' && s.toks[k].text == text
}

// match pairs the brackets.
func (s *gwScan) match() {
	s.partner = make([]int, len(s.toks))
	s.enclosing = make([]int, len(s.toks))
	var open []int
	for k, t := range s.toks {
		s.partner[k] = -1
		s.enclosing[k] = -1
		if len(open) > 0 {
			s.enclosing[k] = open[len(open)-1]
		}
		if t.kind != 'o' {
			continue
		}
		switch t.text {
		case "(", "[", "{":
			open = append(open, k)
		case ")", "]", "}":
			if len(open) > 0 {
				o := open[len(open)-1]
				open = open[:len(open)-1]
				s.partner[o], s.partner[k] = k, o
				s.enclosing[k] = s.enclosing[o]
			}
		}
	}
}

// lhs is the operand that ends just before k: its first token, and
// whether it is a plain chain (identifiers and dots), ext[".."] or another
// shape.
func (s *gwScan) lhs(k int) (start int, plain, quoted bool) {
	j := k - 1
	plain, quoted = true, false
	start = k
	for j >= 0 {
		s.steps++
		t := s.toks[j]
		switch {
		case t.kind == 'i':
			start = j
			j--
		case s.is(j, "]") && s.partner[j] >= 0:
			o := s.partner[j]
			if o+2 == j && s.toks[o+1].kind == 's' && o > 0 && s.toks[o-1].kind == 'i' && !quoted && start == k {
				quoted = true // ext['x'] =
			} else {
				plain = false
			}
			start = o
			j = o - 1
			if j < 0 || !(s.toks[j].kind == 'i' || s.is(j, "]") || s.is(j, ")")) {
				return start, false, false // a list literal
			}
			continue
		case s.is(j, ")") && s.partner[j] >= 0:
			o := s.partner[j]
			plain = false
			start = o
			j = o - 1
			if j < 0 || s.toks[j].kind != 'i' || gwDeclWords[s.toks[j].text] {
				// A parenthesised group, or def (v, w) = ..: the names
				// in it (review 48, U: def( was read as a call).
				return start, false, false
			}
			continue
		default:
			return start, plain, quoted
		}
		// after an operand: a dot continues the chain
		if j >= 0 && (s.is(j, ".") || s.is(j, "?.") || s.is(j, "*.")) {
			if !s.is(j, ".") {
				plain = false
			}
			j--
			continue
		}
		return start, plain, quoted
	}
	return start, plain, quoted
}

// namesIn adds the identifiers and subscript literals of toks[lo:hi],
// leaving out the arguments of a call and the receiver words; an alias's
// target names too.
func (s *gwScan) namesIn(lo, hi int) {
	first := true
	for j := lo; j < hi && j < len(s.toks); j++ {
		s.steps++
		t := s.toks[j]
		switch {
		case s.is(j, "(") && s.partner[j] > j && j > lo && s.toks[j-1].kind == 'i':
			j = s.partner[j] // a call's arguments are no name of the chain
		case t.kind == 'i':
			if first && !s.aliasDone[t.text] && len(s.aliases[t.text]) > 0 {
				for _, a := range s.aliases[t.text] {
					s.steps++
					s.names[a] = true
				}
				s.aliasDone[t.text] = true
			}
			first = false
			if !gwReceiverWords[t.text] {
				s.names[t.text] = true
			}
		case t.kind == 's' && j > lo && s.is(j-1, "["):
			if strings.Contains(t.text, "$") {
				s.all = true // a computed key: any name
			}
			s.names[t.text] = true
		}
	}
}

func (s *gwScan) addLHS(k int) {
	start, _, _ := s.lhs(k)
	if start == k && k > 0 && s.is(k-1, ")") {
		start = s.partner[k-1]
	}
	s.namesIn(start, k)
}

// addChainFrom adds the operand that begins at k (++v).
func (s *gwScan) addChainFrom(k int) {
	j := k
	for j < len(s.toks) && (s.toks[j].kind == 'i' || s.is(j, ".") || s.is(j, "?.")) {
		j++
	}
	s.namesIn(k, j)
}

// boundaryBefore: the token before b ends a statement, so a statement
// begins at b.
func (s *gwScan) boundaryBefore(b int) bool {
	j := s.typeBefore(b - 1)
	for j >= 0 && gwDeclWords[s.toks[j].text] && s.toks[j].kind == 'i' {
		j--
	}
	if j < 0 {
		return true
	}
	t := s.toks[j]
	switch {
	case t.kind == 'l':
		// a new line: unless the line before goes on into this one
		p := j
		for p >= 0 && s.toks[p].kind == 'l' {
			p--
		}
		if p < 0 {
			return true
		}
		return !s.continues(p)
	case s.is(j, "{"), s.is(j, "}"):
		return true
	case s.is(j, "->"):
		return s.closureArrow(j)
	}
	return false
}

// typeBefore: in a Groovy script, the tokens that end at j are a type
// written before a declared name (Map libs = .., List<String> v = ..,
// String[] a = .., java.util.Map m = ..; gradleTypedName): the index
// before the type, or j when they are not one. The evaluator declares
// such a name a local (whole-chunk review round 4, G4-6), as it does a
// def's, so the write is one it models.
func (s *gwScan) typeBefore(j int) int {
	if s.kotlin {
		return j
	}
	k := j
	for k >= 1 && s.is(k, "]") && s.is(k-1, "[") {
		k -= 2
	}
	if s.is(k, ">") {
		depth := 0
	args:
		for n := 0; ; k, n = k-1, n+1 {
			s.steps++
			if k < 0 || n > gradleParamTokens {
				return j
			}
			t := s.toks[k]
			switch {
			case s.is(k, ">"):
				depth++
			case s.is(k, "<"):
				depth--
				if depth == 0 {
					break args
				}
			case t.kind == 'i', s.is(k, ","), s.is(k, "?"), s.is(k, "."), s.is(k, "["), s.is(k, "]"):
			default:
				return j
			}
		}
		k-- // the token before "<"
	}
	if k < 0 || s.toks[k].kind != 'i' || !gradleTypeWord(s.toks[k].text) {
		return j
	}
	k--
	for k >= 1 && s.is(k, ".") && s.toks[k-1].kind == 'i' {
		k -= 2
	}
	return k
}

// continues: the statement whose last token is p goes on past its line,
// or p ends the head of a control construct.
func (s *gwScan) continues(p int) bool {
	t := s.toks[p]
	switch t.kind {
	case 'i':
		return gwContinues[t.text]
	case 's', 'n':
		return false
	}
	switch t.text {
	case "{", "}", "]":
		return false
	case ")":
		o := s.partner[p]
		return o > 0 && s.toks[o-1].kind == 'i' && gwControl[s.toks[o-1].text]
	case "->":
		return !s.closureArrow(p)
	}
	return true // an operator, a comma, an open bracket
}

// closureArrow: the arrow at j ends a closure's parameters ({ a, b -> ).
func (s *gwScan) closureArrow(j int) bool {
	for k := j - 1; k >= 0; k-- {
		s.steps++
		t := s.toks[k]
		switch {
		case t.kind == 'i', s.is(k, ","), s.is(k, ":"), s.is(k, "<"), s.is(k, ">"), s.is(k, "?"):
			continue
		case s.is(k, "{"):
			if k > 0 && s.toks[k-1].kind == 'i' && s.toks[k-1].text == "when" {
				return false
			}
			if k > 0 && s.is(k-1, ")") {
				if o := s.partner[k-1]; o > 0 && s.toks[o-1].kind == 'i' && s.toks[o-1].text == "when" {
					return false
				}
			}
			return true
		}
		return false
	}
	return false
}

// rhsAssigns: the value after the "=" at k holds another assignment
// (w = v = .., w = (v = ..)), outside the closures it holds.
func (s *gwScan) rhsAssigns(k int) bool {
	top := s.enclosing[k]
	for j := k + 1; j < len(s.toks); j++ {
		s.steps++
		t := s.toks[j]
		if (s.enclosing[j] == top && t.kind == 'l') || (top >= 0 && j == s.partner[top]) {
			return false // the statement ends, or the bracket it is in closes
		}
		if s.is(j, "{") && s.partner[j] > j {
			j = s.partner[j]
			continue
		}
		if t.kind == 'o' && (t.text == "=" || gwCompound[t.text] || t.text == "++" || t.text == "--") {
			if t.text == "=" && s.kotlinNamedArgument(j) {
				continue
			}
			return true
		}
	}
	return false
}

// kotlinNamedArgument: the "=" at k names an argument of a Kotlin call
// (implementation(group = "g", ..)), not an assignment.
func (s *gwScan) kotlinNamedArgument(k int) bool {
	if !s.kotlin || k < 2 || s.toks[k-1].kind != 'i' {
		return false
	}
	o := s.enclosing[k]
	if o < 0 || !s.is(o, "(") {
		return false
	}
	p := k - 2
	for p > o && s.toks[p].kind == 'l' {
		p-- // one argument a line (review 48, M1)
	}
	return s.is(p, "(") || s.is(p, ",")
}

// assignment judges the "=" at k.
func (s *gwScan) assignment(k int) {
	if s.kotlinNamedArgument(k) {
		return
	}
	start, plain, quoted := s.lhs(k)
	if start == k {
		// The left side is not an operand the scan reads: a Kotlin type
		// (val m: Map<K, V> = ..) or a destructuring; the names before it.
		if k > 0 && s.is(k-1, ")") && s.partner[k-1] >= 0 {
			s.namesIn(s.partner[k-1], k)
		}
		return
	}
	// val name: Type = ..: the local name, declared.
	if start > 1 && s.is(start-1, ":") && s.toks[start-2].kind == 'i' && start > 2 && s.toks[start-3].kind == 'i' &&
		(s.toks[start-3].text == "val" || s.toks[start-3].text == "var") {
		return
	}
	head := s.toks[start]
	sure := (plain || quoted) && s.boundaryBefore(start) && !s.rhsAssigns(k) && !(head.kind == 'i' && head.text == "this")
	if quoted {
		if !s.trustedPrefix(start, k-3, true) {
			sure = false // m['k'] = .., it['v'] = ..: not a form the evaluator writes
		}
		if strings.Contains(s.toks[k-2].text, "$") {
			s.all = true // ext["${..}"] = ..: a computed name; any name
			return
		}
	} else if plain && !s.trustedPrefix(start, k, false) {
		sure = false // project.extensions.extraProperties.v = ..: no receiver word is trusted but the evaluator's forms (review 48, U)
	}
	if sure && head.kind == 'i' && len(s.aliases[head.text]) > 0 && k-start > 1 {
		sure = false // a write through an alias of another object (def m = versions; m.k = ..)
	}
	if sure && s.copyOfProperties(start, k) {
		return // ext.properties.v = ..: a copy; nothing is set (review 47, I3)
	}
	if sure {
		s.alias(start, k)
		return
	}
	if s.copyOfProperties(start, k) {
		return
	}
	s.namesIn(start, k)
}

// trustedPrefix: the receiver of a write whose chain spans toks[lo:hi] is
// one of the forms the evaluator reads (review 48, U: a receiver word is
// trusted only there). For a plain chain the last identifier is the name
// and the rest the receiver; quoted, the whole chain is the receiver
// (ext['v']). The forms: none, project, rootProject, ext, extra and those
// two after project or rootProject or a closure's parameter (p.ext.x),
// it.ext, it.extra; a receiver of no receiver word at all (versions.m, a
// map or an object the evaluator decides on) is read too, unquoted.
func (s *gwScan) trustedPrefix(lo, hi int, quoted bool) bool {
	var parts []string
	for j := lo; j < hi; j++ {
		if s.toks[j].kind == 'i' {
			parts = append(parts, s.toks[j].text)
		}
	}
	if !quoted && len(parts) > 0 {
		parts = parts[:len(parts)-1]
	}
	// The receiver's leading part the evaluator reads: project or
	// rootProject, then ext or extra; or a closure's parameter (it, p)
	// then ext or extra. What follows it is a path of names (a map's
	// entries: ext.versions.m), with no receiver word.
	k := 0
	switch {
	case len(parts) >= 2 && (parts[1] == "ext" || parts[1] == "extra") && (parts[0] == "project" || parts[0] == "rootProject" || parts[0] == "it" || !gwReceiverWords[parts[0]]):
		k = 2
	case len(parts) >= 1 && (parts[0] == "ext" || parts[0] == "extra" || parts[0] == "project" || parts[0] == "rootProject"):
		k = 1
	}
	rest := parts[k:]
	for _, p := range rest {
		if gwReceiverWords[p] {
			return false
		}
	}
	if len(rest) > 0 && len(parts) > 0 && parts[0] == "rootProject" {
		// rootProject.ext.versions.m = ..: an entry of another project's
		// map, which the evaluator does not write there (review 50, W03).
		return false
	}
	if quoted {
		// ext['v'], project['v']: the receiver itself, no path after it.
		return len(rest) == 0
	}
	return true
}

// copyOfProperties: the chain toks[lo:hi] goes through the properties map
// a project or its extra properties return, which is a copy
// (DefaultExtraPropertiesExtension.getProperties, DefaultProject
// .getProperties: a new map).
func (s *gwScan) copyOfProperties(lo, hi int) bool {
	for j := lo; j < hi-1; j++ {
		if t := s.toks[j]; t.kind == 'i' && (t.text == "properties" || t.text == "getProperties") {
			return true
		}
	}
	return false
}

// alias records def x = a.b (a plain chain as the whole value): a write
// through x writes a.b.
func (s *gwScan) alias(start, k int) {
	declared := start > 0 && ((s.toks[start-1].kind == 'i' && gwDeclWords[s.toks[start-1].text]) || s.typeBefore(start-1) != start-1)
	if k-start != 1 || s.toks[start].kind != 'i' || !declared {
		return
	}
	var chain []string
	j := k + 1
	for ; j < len(s.toks); j++ {
		s.steps++
		t := s.toks[j]
		if t.kind == 'i' {
			if !gwReceiverWords[t.text] {
				chain = append(chain, t.text)
			}
			continue
		}
		if s.is(j, ".") || s.is(j, "?.") {
			continue
		}
		break
	}
	if j < len(s.toks) && s.toks[j].kind != 'l' && !s.is(j, "}") {
		return // more than a chain
	}
	if len(chain) > 0 {
		s.aliases[s.toks[start].text] = chain
		s.aliasDone[s.toks[start].text] = false
	}
}

// mutator judges a call of a method that changes its receiver at k.
func (s *gwScan) mutator(k int) {
	name := s.toks[k].text
	recvStart := k
	if (name == "replace" || name == "replaceAll") && k > 1 && (s.is(k-1, ".") || s.is(k-1, "?.")) && s.stringReceiver(k-2) {
		return // a string's replace makes a new string (review 49: only a receiver known to be a string)
	}
	if k > 0 && (s.is(k-1, ".") || s.is(k-1, "?.")) {
		if k > 1 && s.is(k-2, ")") && s.partner[k-2] > 0 && s.toks[s.partner[k-2]-1].kind == 'i' &&
			(s.toks[s.partner[k-2]-1].text == "getProperties" || s.toks[s.partner[k-2]-1].text == "properties") {
			return // project.getProperties().put(..): a copy; nothing is set
		}
		if k > 1 && (s.is(k-2, ")") || s.is(k-2, "]")) {
			// The receiver is the result of a call or an index: never a
			// chain to name (review 48, M2: version.toString().let { }),
			// and never walked again for each call of a chain (B1: each
			// m.put(..).put(..) walked the whole chain). What a mutator
			// names as its argument still counts.
			if lit := s.firstLiteral(k); gwNamedFirst[name] && lit != "" {
				s.names[lit] = true
			}
			return
		}
		recvStart = s.receiverStart(k - 1)
	}
	if recvStart == k {
		// A bare call: setProperty('v', ..), setVersion(..) at the start of
		// a statement are read by the evaluator; anywhere else, and a bare
		// setVariable, name what they set.
		lit := s.firstLiteral(k)
		switch {
		case (name == "setProperty" || name == "setVersion" || name == "setGroup") && s.boundaryBefore(k):
		case name == "setVersion":
			s.names["version"] = true
		case name == "setGroup":
			s.names["group"] = true
		case (name == "setProperty" || name == "setVariable") && lit != "":
			s.names[lit] = true
		}
		return
	}
	if s.copyOfProperties(recvStart, k) {
		return
	}
	receiver := s.trustedReceiver(recvStart, k-1)
	lit := s.firstLiteral(k)
	switch {
	case receiver && (name == "set" || name == "setProperty") && lit != "" && s.boundaryBefore(recvStart):
		return // ext.set('v', ..), project.setProperty('v', ..): read by the evaluator
	case receiver && (name == "with" || name == "apply" || name == "run" || name == "also" || name == "let" || name == "tap"):
		return // the block's own statements are judged one by one
	case receiver && (name == "setVersion" || name == "setGroup") && s.boundaryBefore(recvStart):
		return // project.setVersion(..): read by the evaluator
	case name == "setVersion":
		s.names["version"] = true
	case name == "setGroup":
		s.names["group"] = true
	}
	if gwNamedFirst[name] && lit != "" {
		s.names[lit] = true
	}
	s.namesIn(recvStart, k)
}

// stringReceiver: the receiver ending at j is known to be a string: a
// string literal, a toString() result, or the project's version or group.
func (s *gwScan) stringReceiver(j int) bool {
	switch {
	case s.toks[j].kind == 's':
		return true
	case s.is(j, ")") && s.partner[j] > 0 && s.toks[s.partner[j]-1].kind == 'i' && s.toks[s.partner[j]-1].text == "toString":
		return true
	case s.toks[j].kind == 'i' && (s.toks[j].text == "version" || s.toks[j].text == "group"):
		start := s.receiverStart(j + 1)
		var parts []string
		for i := start; i <= j; i++ {
			if s.toks[i].kind == 'i' {
				parts = append(parts, s.toks[i].text)
			}
		}
		switch strings.Join(parts, ".") {
		case "version", "group":
			return !s.locals[parts[0]] // a local of that name is whatever it holds
		case "project.version", "project.group":
			return true
		}
	}
	return false
}

// receiverStart is the first token of the receiver chain that ends just
// before the dot at k: identifiers and dots only, stopping at a call or an
// index (linear over a chain of calls: review 48, B1).
func (s *gwScan) receiverStart(k int) int {
	start := k
	for j := k - 1; j >= 0; j-- {
		s.steps++
		switch {
		case s.toks[j].kind == 'i':
			start = j
		case s.is(j, ".") || s.is(j, "?."):
		default:
			return start
		}
	}
	return start
}

// trustedReceiver: the receiver toks[lo:hi] is exactly one of the
// receivers whose set, setProperty and scope functions the evaluator reads
// (ext, extra, project, rootProject and project.ext and the like; not it,
// not extensions.extraProperties: review 48, U).
func (s *gwScan) trustedReceiver(lo, hi int) bool {
	var parts []string
	for j := lo; j < hi; j++ {
		if s.toks[j].kind == 'i' {
			parts = append(parts, s.toks[j].text)
		}
	}
	switch strings.Join(parts, ".") {
	case "ext", "extra", "project", "rootProject", "project.ext", "project.extra", "rootProject.ext", "rootProject.extra":
		return true
	}
	return false
}

// firstLiteral is the call at k's first argument when it is a literal.
func (s *gwScan) firstLiteral(k int) string {
	if k+2 < len(s.toks) && s.is(k+1, "(") && s.toks[k+2].kind == 's' {
		return s.toks[k+2].text
	}
	return ""
}
