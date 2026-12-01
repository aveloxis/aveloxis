// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Every inline fragment the project's GitHub queries send (`... on T { ...
// }`) is checked against GitHub's GraphQL schema (review 18, M3; review
// 22, F6):
//
//   - T is a type, interface or union of the schema;
//   - every field the fragment selects at its own level is a field of T;
//   - T may be spread where it is: it is the type of the field the
//     fragment sits in, a member of that union, or an implementer of that
//     interface. When the field's parent is known (the fragment sits in a
//     field of another fragment), the field's type is read from the parent;
//     otherwise every type that has a field of that name is a parent the
//     field may belong to, and one of them must admit T.
//
// A fragment GitHub's schema does not admit makes GitHub refuse the whole
// query; one that names the wrong type is asked of nothing.
//
// The test reads testdata/github_schema_extract.graphql: the declarations
// of GitHub's published schema that these checks consult, and nothing
// else (review 22, F9). Its header names the source and the date fetched.
// A query that adds a type, a field or a spread the extract does not hold
// fails here until the extract is generated again from the full schema:
//
//	GITHUB_SCHEMA_FULL=/path/to/schema.docs.graphql GITHUB_SCHEMA_WRITE_EXTRACT=1 \
//	  go test ./internal/platform/github/ -run TestEveryGraphQLFragment
//
// With GITHUB_SCHEMA_FULL set the checks also run against the full schema.
func TestEveryGraphQLFragmentNamesASchemaTypeAndItsFields(t *testing.T) {
	files := srctest.PackageFiles(t, "internal/platform/github", 10)
	if full := os.Getenv("GITHUB_SCHEMA_FULL"); full != "" {
		fraw, err := os.ReadFile(full)
		if err != nil {
			t.Fatal(err)
		}
		schema := parseSDL(string(fraw))
		if schema["User"] == nil || schema["User"].fields["databaseId"] == "" {
			t.Fatalf("the full schema reads as %d declarations without User.databaseId: the reader no longer reads it", len(schema))
		}
		_, problems, used := checkFragments(files, schema)
		for _, p := range problems {
			t.Errorf("%s (against the full schema)", p)
		}
		if os.Getenv("GITHUB_SCHEMA_WRITE_EXTRACT") == "1" && len(problems) == 0 {
			if err := os.WriteFile(schemaExtractPath, []byte(writeSchemaSubset(schema, used)), 0o644); err != nil {
				t.Fatal(err)
			}
			t.Logf("wrote %s", schemaExtractPath)
		}
	}
	raw, err := os.ReadFile(schemaExtractPath)
	if err != nil {
		t.Fatal(err)
	}
	extract := parseSDL(string(raw))
	if len(extract) < 10 {
		t.Fatalf("the extract reads as %d declarations: the reader no longer reads it", len(extract))
	}
	examined, problems, _ := checkFragments(files, extract)
	for _, p := range problems {
		t.Errorf("%s (against the extract; if GitHub's schema has it, generate the extract again)", p)
	}
	if examined < 20 {
		t.Fatalf("%d fragments examined: this pin no longer reads the queries", examined)
	}
}

const schemaExtractPath = "testdata/github_schema_extract.graphql"

// sdlDecl is one declaration of a GraphQL SDL text.
type sdlDecl struct {
	kind       string            // type, interface, union, input, enum
	fields     map[string]string // field name -> its named type
	implements []string
	members    []string // a union's
}

// parseSDL reads the declarations of an SDL text. Descriptions, strings,
// comments, argument lists and directives are taken out first, so that
// only declarations are read.
func parseSDL(sdl string) map[string]*sdlDecl {
	for _, strip := range []*regexp.Regexp{
		regexp.MustCompile(`(?s)""".*?"""`),
		regexp.MustCompile(`"[^"\n]*"`),
		regexp.MustCompile(`#[^\n]*`),
		regexp.MustCompile(`\([^()]*\)`),
		regexp.MustCompile(`@\w+`),
	} {
		sdl = strip.ReplaceAllString(sdl, "")
	}
	out := map[string]*sdlDecl{}
	decl := regexp.MustCompile(`(?m)^(type|interface|input|enum)\s+(\w+)([^{]*)\{([^}]*)\}`)
	field := regexp.MustCompile(`(?m)^\s*(\w+)\s*:\s*[\[\s]*(\w+)`)
	word := regexp.MustCompile(`\w+`)
	for _, m := range decl.FindAllStringSubmatch(sdl, -1) {
		d := &sdlDecl{kind: m[1], fields: map[string]string{}}
		if i := strings.Index(m[3], "implements"); i >= 0 {
			d.implements = word.FindAllString(m[3][i+len("implements"):], -1)
		}
		for _, f := range field.FindAllStringSubmatch(m[4], -1) {
			d.fields[f[1]] = f[2]
		}
		out[m[2]] = d
	}
	union := regexp.MustCompile(`(?m)^union\s+(\w+)\s*=((?:\s*\|?\s*\w+)+)`)
	for _, m := range union.FindAllStringSubmatch(sdl, -1) {
		var members []string
		for _, w := range word.FindAllString(m[2], -1) {
			if w == "type" || w == "interface" || w == "union" || w == "enum" || w == "input" || w == "scalar" {
				break // the next declaration
			}
			members = append(members, w)
		}
		out[m[1]] = &sdlDecl{kind: "union", fields: map[string]string{}, members: members}
	}
	return out
}

// used records what a run of checkFragments consulted: type -> field
// names, a type's implemented interfaces, a union's members.
type used struct {
	fields     map[string]map[string]bool
	implements map[string]map[string]bool
	members    map[string]map[string]bool
}

func (u *used) field(typ, f string) {
	if u.fields[typ] == nil {
		u.fields[typ] = map[string]bool{}
	}
	u.fields[typ][f] = true
}

func (u *used) mark(m map[string]map[string]bool, a, b string) {
	if m[a] == nil {
		m[a] = map[string]bool{}
	}
	m[a][b] = true
}

var (
	// A spread is the tokens "...", "on", a name and "{", with any
	// whitespace (none, or a line break) between them (review 25, L3).
	fragmentRe = regexp.MustCompile(`\.\.\.\s*on\s+(\w+)\s*\{`)
	tailField  = regexp.MustCompile(`(\w+)\s*$`)
	tailSpread = regexp.MustCompile(`\.\.\.\s*on\s+(\w+)\s*$`)
)

// checkFragments runs the checks over the package's files against one
// schema, and returns how many fragments it examined, what it found wrong,
// and what of the schema it consulted.
func checkFragments(files map[string]string, schema map[string]*sdlDecl) (int, []string, *used) {
	u := &used{fields: map[string]map[string]bool{}, implements: map[string]map[string]bool{}, members: map[string]map[string]bool{}}
	// admits says whether a value of type a may be of type typ (a spread of
	// typ is valid where a is expected), recording what it read.
	admits := func(a, typ string) bool {
		if a == typ {
			return true
		}
		d, ok := schema[a]
		if !ok {
			return false
		}
		switch d.kind {
		case "union":
			for _, m := range d.members {
				if m == typ {
					u.mark(u.members, a, typ)
					return true
				}
			}
		case "interface":
			if td, ok := schema[typ]; ok {
				for _, i := range td.implements {
					if i == a {
						u.mark(u.implements, typ, a)
						u.mark(u.fields, a, "")
						return true
					}
				}
			}
		}
		return false
	}
	var problems []string
	examined := 0
	names := make([]string, 0, len(files))
	for f := range files {
		names = append(names, f)
	}
	sort.Strings(names)
	for _, file := range names {
		text := files[file]
		for _, m := range fragmentRe.FindAllStringSubmatchIndex(text, -1) {
			typ := text[m[2]:m[3]]
			at := fmt.Sprintf("%s:%d", file, strings.Count(text[:m[0]], "\n")+1)
			d, ok := schema[typ]
			if !ok {
				problems = append(problems, fmt.Sprintf("%s: the fragment names %q, which the schema has no type of", at, typ))
				continue
			}
			examined++
			u.mark(u.fields, typ, "")
			// The fields the fragment selects at its own level.
			body := text[m[1]:min(len(text), m[1]+matchingBrace(text[m[1]:]))]
			for _, f := range ownLevelFields(body) {
				if f == "__typename" {
					continue
				}
				if _, ok := d.fields[f]; !ok {
					problems = append(problems, fmt.Sprintf("%s: the fragment on %s asks for %q, which %s has no field of", at, typ, f, typ))
					continue
				}
				u.field(typ, f)
			}
			// Where the fragment is spread.
			open := enclosingBrace(text, m[0])
			if open < 0 {
				continue
			}
			before := text[max(0, open-200):open]
			if s := tailSpread.FindStringSubmatch(before); s != nil {
				if !admits(s[1], typ) && !admits(typ, s[1]) {
					problems = append(problems, fmt.Sprintf("%s: %s is spread inside a fragment on %s, which it is not", at, typ, s[1]))
				}
				continue
			}
			fm := tailField.FindStringSubmatch(stripParens(before))
			if fm == nil {
				continue
			}
			fieldName := fm[1]
			// The field's parent, when it is a fragment's type.
			var parents []string
			if po := enclosingBrace(text, open); po >= 0 {
				if s := tailSpread.FindStringSubmatch(text[max(0, po-200):po]); s != nil {
					parents = []string{s[1]}
				}
			}
			if len(parents) == 1 {
				pd, ok := schema[parents[0]]
				ft, has := "", false
				if ok {
					ft, has = pd.fields[fieldName]
				}
				if !has {
					problems = append(problems, fmt.Sprintf("%s: %s has no field %q to spread %s in", at, parents[0], fieldName, typ))
					continue
				}
				u.field(parents[0], fieldName)
				if !admits(ft, typ) {
					problems = append(problems, fmt.Sprintf("%s: %s is spread in %s.%s, of type %s, which does not admit it", at, typ, parents[0], fieldName, ft))
				}
				continue
			}
			// The parent is not a fragment: some type with a field of that
			// name must admit typ.
			found := false
			pnames := make([]string, 0)
			for p := range schema {
				pnames = append(pnames, p)
			}
			sort.Strings(pnames)
			for _, p := range pnames {
				if ft, ok := schema[p].fields[fieldName]; ok && admits(ft, typ) {
					u.field(p, fieldName)
					found = true
					break
				}
			}
			if !found {
				problems = append(problems, fmt.Sprintf("%s: no field named %q admits a spread of %s", at, fieldName, typ))
			}
		}
	}
	return examined, problems, u
}

// matchingBrace is the offset in s (which starts just after an opening
// brace) of its closing brace.
func matchingBrace(s string) int {
	depth := 1
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return len(s)
}

// enclosingBrace is the offset of the unmatched opening brace before at.
func enclosingBrace(text string, at int) int {
	depth := 0
	for i := at - 1; i >= 0; i-- {
		switch text[i] {
		case '}':
			depth++
		case '{':
			if depth == 0 {
				return i
			}
			depth--
		}
	}
	return -1
}

// stripParens takes argument lists out of a selection's text.
func stripParens(s string) string {
	return regexp.MustCompile(`\([^()]*\)`).ReplaceAllString(s, " ")
}

// ownLevelFields are the field names a selection body selects at its own
// level: nested selections and argument lists taken out, spreads (`... on
// X`) skipped, an alias (`a: f`) read as its field.
func ownLevelFields(body string) []string {
	var b strings.Builder
	depth := 0
	for i := 0; i < len(body); i++ {
		switch body[i] {
		case '{':
			depth++
			b.WriteByte(' ')
		case '}':
			depth--
			b.WriteByte(' ')
		default:
			if depth == 0 {
				b.WriteByte(body[i])
			}
		}
	}
	tokens := regexp.MustCompile(`\.\.\.|[A-Za-z_]\w*\s*:|[A-Za-z_]\w*`).FindAllString(stripParens(b.String()), -1)
	var out []string
	for i := 0; i < len(tokens); i++ {
		switch {
		case tokens[i] == "...":
			i += 2 // "on" and the type
		case strings.HasSuffix(tokens[i], ":"):
			// an alias: the field is the next token
		default:
			out = append(out, tokens[i])
		}
	}
	return out
}

// writeSchemaSubset writes the declarations the checks consulted, with a header
// naming the source.
func writeSchemaSubset(schema map[string]*sdlDecl, u *used) string {
	var b strings.Builder
	b.WriteString("# An extract of GitHub's published GraphQL schema: the declarations the\n")
	b.WriteString("# fragment checks of graphql_schema_fragments_test.go consult, and nothing\n")
	b.WriteString("# else. Source: https://docs.github.com/public/fpt/schema.docs.graphql,\n")
	b.WriteString("# fetched 2026-11-30. Generated by that test (GITHUB_SCHEMA_FULL and\n")
	b.WriteString("# GITHUB_SCHEMA_WRITE_EXTRACT=1); do not edit by hand.\n")
	b.WriteString("# Copyright GitHub, Inc. From the github/docs repository\n")
	b.WriteString("# (src/graphql/data/fpt/schema.docs.graphql), which is dual-licensed:\n")
	b.WriteString("# CC BY 4.0 for its content and data, MIT for its code (its LICENSE and\n")
	b.WriteString("# LICENSE-CODE files). Used here under those terms, with this attribution.\n")
	names := map[string]bool{}
	for n := range u.fields {
		names[n] = true
	}
	for n := range u.implements {
		names[n] = true
	}
	for n := range u.members {
		names[n] = true
	}
	sorted := make([]string, 0, len(names))
	for n := range names {
		sorted = append(sorted, n)
	}
	sort.Strings(sorted)
	keys := func(m map[string]bool) []string {
		var out []string
		for k := range m {
			if k != "" {
				out = append(out, k)
			}
		}
		sort.Strings(out)
		return out
	}
	for _, n := range sorted {
		d := schema[n]
		if d.kind == "union" {
			fmt.Fprintf(&b, "\nunion %s = %s\n", n, strings.Join(keys(u.members[n]), " | "))
			continue
		}
		impl := ""
		if is := keys(u.implements[n]); len(is) > 0 {
			impl = " implements " + strings.Join(is, " & ")
		}
		fmt.Fprintf(&b, "\n%s %s%s {\n", d.kind, n, impl)
		fs := keys(u.fields[n])
		if len(fs) == 0 {
			b.WriteString("  __typename: String\n")
		}
		for _, f := range fs {
			fmt.Fprintf(&b, "  %s: %s\n", f, d.fields[f])
		}
		b.WriteString("}\n")
	}
	return b.String()
}

// The checks themselves, on a small schema: each kind of wrong fragment is
// found, and a right one is not (review 22, F6: the type of a spread was
// never checked against the field it sits in).
func TestTheFragmentChecksRefuseWhatTheSchemaDoesNot(t *testing.T) {
	schema := parseSDL(`
interface Actor {
  login: String
}
type User implements Actor {
  login: String
  databaseId: Int
}
type Team {
  name: String
}
type ClosedEvent {
  actor: Actor
}
type PullRequest {
  author: Actor
}
type IssueTimelineItemsConnection {
  nodes: [IssueTimelineItems]
}
union IssueTimelineItems = ClosedEvent
`)
	for name, c := range map[string]struct {
		query string
		want  string // "" = no problem
	}{
		"right":                                 {"nodes { ... on ClosedEvent { actor { ... on User { databaseId } } } }", ""},
		"a field the type has not":              {"nodes { ... on ClosedEvent { actorX { login } } }", `asks for "actorX"`},
		"a spread the field's type refuses":     {"nodes { ... on ClosedEvent { actor { ... on Team { name } } } }", "does not admit it"},
		"a spread no field of that name admits": {"author { ... on Team { name } }", `no field named "author" admits a spread of Team`},
		"a type the schema has not":             {"author { ... on Robot { id } }", `names "Robot"`},
		"a flat field the type has not":         {"author { ... on User { email } }", `asks for "email"`},
		"no space before the brace":             {"author { ... on Robot{ id } }", `names "Robot"`},
		"the brace on the next line":            {"author { ...on Team\n { name } }", `no field named "author" admits a spread of Team`},
	} {
		_, problems, _ := checkFragments(map[string]string{"q.go": "`" + c.query + "`"}, schema)
		got := strings.Join(problems, "; ")
		if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
			t.Errorf("%s: the checks found %q, want %q", name, got, c.want)
		}
	}
}
