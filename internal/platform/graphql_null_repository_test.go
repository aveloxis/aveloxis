// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"errors"
	"io"
	"log/slog"
	"testing"
)

// repositoryDest is the shape every repository-rooted query of the GitHub
// client decodes into: a value struct, which a null repository leaves at its
// zero value.
type repositoryDest struct {
	Repository struct {
		Issues struct {
			Nodes []struct {
				Number int `json:"number"`
			} `json:"nodes"`
		} `json:"issues"`
	} `json:"repository"`
}

// A query rooted at `repository` whose repository comes back null has no
// answer at all. GitHub reports the cause as a per-path error whose path is
// exactly ["repository"], which the per-path tolerance logged and passed, so
// the caller decoded an empty connection and read it as "no issues, no next
// page": a listing that stopped there was complete (0.29.334; the same class
// as the null aliased nodes of 0.27.37, 0.27.79 and 0.29.56).
func TestANullRepositoryIsAnErrorNotAnEmptyResult(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, body := range map[string]string{
		"not found":                `{"data":{"repository":null},"errors":[{"type":"NOT_FOUND","path":["repository"],"message":"Could not resolve to a Repository with the name 'o/r'."}]}`,
		"forbidden":                `{"data":{"repository":null},"errors":[{"type":"FORBIDDEN","path":["repository"],"message":"Resource protected by organization SAML enforcement."}]}`,
		"an internal error":        `{"data":{"repository":null},"errors":[{"type":"INTERNAL","path":["repository"],"message":"Something went wrong."}]}`,
		"null with no error entry": `{"data":{"repository":null}}`,
		// No `repository` key to find null: only the error's path says it.
		"data null, the error names the root": `{"data":null,"errors":[{"type":"NOT_FOUND","path":["repository"],"message":"Could not resolve to a Repository with the name 'o/r'."}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var dest repositoryDest
			err := parseGraphQLResponse([]byte(body), &dest, quiet)
			if err == nil {
				t.Fatal("a null repository decoded as an empty result with no error")
			}
			// One class whatever the forge's stated reason, and not a
			// retryable one. As a SKIP (first cut) the PR batch dropped the
			// batches it had fetched and the job succeeded (round 1, B-1).
			// As TRANSIENT (round 1's fix) the PR batch split every batch
			// down to single items and "rescued" each through REST, whose
			// 404 is a skip: 29 requests per 10 pull requests and a green
			// job with nothing staged (round 2, C-1). It is one failed
			// request: the caller's endpoint fails.
			if got := ClassifyError(err); got != ClassFatal || !errors.Is(err, ErrGraphQLRootUnanswered) {
				t.Errorf("class %v (%v); want ClassFatal wrapping ErrGraphQLRootUnanswered", got, err)
			}
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrForbidden) || errors.Is(err, ErrTransient) {
				t.Errorf("the error reads as an absence or as retryable: %v", err)
			}
		})
	}
}

// What must stay a result. A missing item UNDER a repository that did answer
// is the aliased-batch case (one pull request deleted, the others fine), and
// a response with no repository key at all is not a repository query.
func TestAnAnsweredRepositoryKeepsItsPerPathTolerance(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, body := range map[string]string{
		"one aliased item missing": `{"data":{"repository":{"issues":{"nodes":[{"number":7}]},"pr9":null}},"errors":[{"type":"NOT_FOUND","path":["repository","pr9"],"message":"Could not resolve to a PullRequest with the number of 1985."}]}`,
		"an empty connection":      `{"data":{"repository":{"issues":{"nodes":[]}}}}`,
		"another root":             `{"data":{"u14":null,"u15":{}},"errors":[{"type":"NOT_FOUND","path":["u14"],"message":"Could not resolve to a User with the login of 'x'."}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var dest repositoryDest
			if err := parseGraphQLResponse([]byte(body), &dest, quiet); err != nil {
				t.Fatalf("an answered query failed: %v", err)
			}
		})
	}
}
