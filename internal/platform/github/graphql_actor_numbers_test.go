// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Every GraphQL selection of an actor that asks for a number asks for it
// for each account type whose number is a GitHub user number (review 17,
// R17-7; review 18, L2). A login is not an identity: an actor fetched
// without its number is resolved by its login alone, to whichever
// contributor holds that login.
//
//   - A selection that fetches databaseId for a Bot fetches it for an
//     Organization too: an organization's databaseId is the account number
//     its REST "owner.id" carries (users and organizations share the number
//     space; the repository owner fragments rely on it already). The
//     exception is a requested reviewer: GitHub's RequestedReviewer union
//     has no Organization.
//   - A requested-reviewer selection fetches it for Bot as well as User:
//     GitHub requests reviews from bots (REST lists them among
//     requested_reviewers with their user number).
//   - Mannequin and EnterpriseUserAccount stay login-only on purpose, said
//     at userRefFromGraphQL.
//
// The selection a fragment belongs to is read to its matching braces, so
// that every spelling of the fragment (one line or several, with its login
// inside or outside it) is read.
func TestEveryGraphQLActorSelectionFetchesTheNumberForEachAccountType(t *testing.T) {
	bot := regexp.MustCompile(`\.\.\. on Bot \{[^{}]*databaseId[^{}]*\}`)
	field := regexp.MustCompile(`(\w+)\s*(\([^()]*\))?\s*\{\s*$`)
	examined := 0
	for file, text := range srctest.PackageFiles(t, "internal/platform/github", 10) {
		for _, loc := range bot.FindAllStringIndex(text, -1) {
			examined++
			// The selection the fragment is in: back to its unmatched open
			// brace, forward to the brace that closes it.
			depth, open := 0, -1
			for i := loc[0] - 1; i >= 0; i-- {
				if text[i] == '}' {
					depth++
				} else if text[i] == '{' {
					if depth == 0 {
						open = i
						break
					}
					depth--
				}
			}
			if open < 0 {
				t.Fatalf("%s: a Bot fragment outside any selection", file)
			}
			depth, end := 0, open
			for ; end < len(text); end++ {
				if text[end] == '{' {
					depth++
				} else if text[end] == '}' {
					depth--
					if depth == 0 {
						break
					}
				}
			}
			selection := text[open:min(end+1, len(text))]
			name := ""
			if m := field.FindStringSubmatch(text[max(0, open-80) : open+1]); m != nil {
				name = m[1]
			}
			line := strings.Count(text[:loc[0]], "\n") + 1
			if name == "requestedReviewer" {
				if !strings.Contains(selection, "... on User { id databaseId login") {
					t.Errorf("%s:%d: a requested-reviewer selection fetches a Bot's number and not a User's", file, line)
				}
				continue
			}
			if !strings.Contains(selection, "... on Organization { id databaseId") {
				t.Errorf("%s:%d: the %q selection fetches databaseId for Bot and not for Organization", file, line, name)
			}
		}
		for _, loc := range regexp.MustCompile(`requestedReviewer \{`).FindAllStringIndex(text, -1) {
			examined++
			rest := text[loc[1]:]
			if end := strings.Index(rest, "}\n"); end >= 0 && !strings.Contains(rest[:end], "... on Bot {") && !strings.Contains(rest[:min(len(rest), 200)], "... on Bot {") {
				t.Errorf("%s: a requested-reviewer selection does not fetch a Bot's number", file)
			}
		}
	}
	if examined < 12 {
		t.Fatalf("%d actor selections examined: this pin no longer reads the queries", examined)
	}
}
