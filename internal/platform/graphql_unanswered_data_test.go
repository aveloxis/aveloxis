// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"errors"
	"io"
	"log/slog"
	"testing"
)

// A response that answers nothing is not an empty result (0.30.2; Copilot's
// review of PR #270). The required-root check read only data's FIRST key,
// so it passed a `data` that was null or absent, an empty object, and a
// null required root that another root came before. Each decoded into the
// caller's zero value, which a listing reads as "nothing, and no next page"
// and the activity sweep reads as "every account absent" (the class of the
// 2026-07-30 incident: 216,000 contributors stamped with no data).
func TestAResponseThatAnswersNothingIsAnError(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, body := range map[string]string{
		"data null, no error":                         `{"data":null}`,
		"no data, no error":                           `{}`,
		"no data, an empty error list":                `{"errors":[]}`,
		"data null beside per-path errors":            `{"data":null,"errors":[{"type":"INTERNAL","path":["u3","contributionsCollection"],"message":"Something went wrong."}]}`,
		"data an empty object":                        `{"data":{}}`,
		"data an empty object with space":             `{"data": { } }`,
		"a null repository after another root":        `{"data":{"rateLimit":{"remaining":4999,"nodes":[1,{"a":[2]}]},"repository":null}}`,
		"a null user after another root":              `{"data":{"rateLimit":{"cost":1},"user":null}}`,
		"a null repository after an aliased root":     `{"data":{"u0":{"login":"a"},"repository":null}}`,
		"a null repository after a string-valued key": `{"data":{"note":"x\"}{","repository":null}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var dest repositoryDest
			err := parseGraphQLResponse([]byte(body), &dest, quiet)
			if err == nil {
				t.Fatal("a response that answered nothing decoded as an empty result with no error")
			}
			if got := ClassifyError(err); got != ClassFatal || !errors.Is(err, ErrGraphQLRootUnanswered) {
				t.Errorf("class %v (%v); want ClassFatal wrapping ErrGraphQLRootUnanswered", got, err)
			}
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrTransient) || IsDefinitiveAnswer(err) {
				t.Errorf("the error reads as an absence, an answer or as retryable: %v", err)
			}
		})
	}
}

// What must stay a result: every shape a real answer takes. A query with no
// required root (the aliased activity batch, GitLab's project counts) is
// read whole and keeps its per-path tolerance; a required root that is
// present and not null is an answer wherever it stands.
func TestAResponseThatAnswersSomethingIsStillAResult(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, body := range map[string]string{
		"a repository":                         `{"data":{"repository":{"issues":{"nodes":[{"number":7}]}}}}`,
		"a repository after another root":      `{"data":{"rateLimit":{"remaining":1},"repository":{"issues":{"nodes":[]}}}}`,
		"an aliased batch, one alias null":     `{"data":{"u0":{"login":"a"},"u3":null},"errors":[{"type":"NOT_FOUND","path":["u3"],"message":"Could not resolve to a User."}]}`,
		"an aliased batch, every alias null":   `{"data":{"u0":null,"u1":null},"errors":[{"type":"NOT_FOUND","path":["u0"],"message":"x"},{"type":"NOT_FOUND","path":["u1"],"message":"y"}]}`,
		"a GitLab project that is null":        `{"data":{"project":null}}`,
		"a root that is a scalar":              `{"data":{"viewer":"x"}}`,
		"a key named like a root, inside":      `{"data":{"u0":{"repository":null}}}`,
		"a user":                               `{"data":{"user":{"createdAt":"2010-08-29T16:25:48Z"}}}`,
		"an empty connection under repository": `{"data":{"repository":{"issues":{"nodes":[]}}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var dest repositoryDest
			if err := parseGraphQLResponse([]byte(body), &dest, quiet); err != nil {
				t.Fatalf("an answered query failed: %v", err)
			}
		})
	}
}
