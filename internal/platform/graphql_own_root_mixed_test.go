// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"io"
	"log/slog"
	"testing"
)

type ownRootDest struct {
	User *struct {
		Login string `json:"login"`
	} `json:"user"`
}

// An error on a root whose error is the query's whole answer (`user`,
// rootOwnAnswer) decides only when nothing else went wrong (0.30.3, external
// review of PR #270, finding 1). Hoisted beside a pathless INTERNAL, a
// NOT_FOUND that came FIRST was the one classified: a definitive "account
// gone", and the history sweep stamped the contributor done for about 90
// days on a query that had failed. On 0.29.333 the INTERNAL decided (fatal).
func TestAnAccountAnswerDecidesOnlyAlone(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	notFound := `{"type":"NOT_FOUND","path":["user"],"message":"Could not resolve to a User with the login of 'gone'."}`
	forbidden := `{"type":"FORBIDDEN","path":["user"],"message":"Resource not accessible."}`
	internal := `{"type":"INTERNAL","message":"Something went wrong."}`
	underUser := `{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"Something went wrong."}`
	ownInternal := `{"type":"INTERNAL","path":["user"],"message":"Something went wrong."}`
	rateLimited := `{"type":"RATE_LIMITED","message":"API rate limit exceeded"}`
	body := func(errs ...string) string {
		s := `{"data":{"user":null},"errors":[`
		for i, e := range errs {
			if i > 0 {
				s += ","
			}
			s += e
		}
		return s + `]}`
	}

	notAnAnswer := map[string]string{
		"NOT_FOUND, then a pathless INTERNAL":          body(notFound, internal),
		"a pathless INTERNAL, then NOT_FOUND":          body(internal, notFound),
		"NOT_FOUND beside an error under the account":  body(notFound, underUser),
		"NOT_FOUND and an INTERNAL, both on the root":  body(notFound, ownInternal),
		"FORBIDDEN, then a pathless INTERNAL":          body(forbidden, internal),
		"an INTERNAL on the root, then NOT_FOUND root": body(ownInternal, notFound),
		// No query has both roots today; a required root left unanswered
		// beside the account's NOT_FOUND still counts against it.
		"NOT_FOUND beside an unanswered repository": `{"data":{"user":null,"repository":null},"errors":[` + notFound +
			`,{"type":"NOT_FOUND","path":["repository"],"message":"Could not resolve to a Repository."}]}`,
	}
	for name, b := range notAnAnswer {
		t.Run(name, func(t *testing.T) {
			var dest ownRootDest
			err := parseGraphQLResponse([]byte(b), &dest, quiet)
			if err == nil {
				t.Fatal("a failed query decoded with no error")
			}
			if IsDefinitiveAnswer(err) {
				t.Fatalf("%v (class %v) is read as a definitive answer about the account; another error came with it", err, ClassifyError(err))
			}
		})
	}

	// What must still hold: alone, the account's own error decides, with its
	// own class; and a rate limit beside it is still a rate limit.
	alone := map[string]struct {
		body  string
		class ErrorClass
	}{
		"NOT_FOUND alone":               {body(notFound), ClassSkip},
		"FORBIDDEN alone":               {body(forbidden), ClassifyError(classifyGraphQLErrors([]graphqlError{{Type: "FORBIDDEN", Message: "x"}}))},
		"an INTERNAL on the root alone": {body(ownInternal), ClassifyError(classifyGraphQLErrors([]graphqlError{{Type: "INTERNAL", Message: "x"}}))},
		"two NOT_FOUND on the root":     {body(notFound, notFound), ClassSkip},
		"NOT_FOUND beside a rate limit": {body(notFound, rateLimited), ClassRateLimit},
		"a rate limit, then NOT_FOUND":  {body(rateLimited, notFound), ClassRateLimit},
	}
	for name, tc := range alone {
		t.Run(name, func(t *testing.T) {
			var dest ownRootDest
			err := parseGraphQLResponse([]byte(tc.body), &dest, quiet)
			if err == nil {
				t.Fatal("no error")
			}
			if got := ClassifyError(err); got != tc.class {
				t.Fatalf("class %v, want %v (%v)", got, tc.class, err)
			}
		})
	}
}
