// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"errors"
	"io"
	"log/slog"
	"testing"
)

// The `user` root (0.29.339): an error on it is the whole query's answer and
// keeps its own class, so NOT_FOUND stays the definitive "account is gone"
// the history sweep acts on, and anything else fails the fetch. An ALIASED
// user (the activity batch's u3) and a field under an answered user are the
// ordinary partial answer and still return the data.
func TestGraphQLUserRootErrorIsTheQuerysAnswer(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, tc := range map[string]struct {
		body           string
		wantErr        bool
		wantNotFound   bool
		wantUnanswered bool
		wantDefinitive bool
	}{
		// FORBIDDEN is in the forge's-answer class for every caller
		// (IsDefinitiveAnswer), so the history sweep stamps on it too.
		"FORBIDDEN on user":        {`{"data":{"user":null},"errors":[{"type":"FORBIDDEN","path":["user"],"message":"no"}]}`, true, false, false, true},
		"NOT_FOUND on user":        {`{"data":{"user":null},"errors":[{"type":"NOT_FOUND","path":["user"],"message":"gone"}]}`, true, true, false, true},
		"INTERNAL on user":         {`{"data":{"user":null},"errors":[{"type":"INTERNAL","path":["user"],"message":"boom"}]}`, true, false, false, false},
		"typeless error on user":   {`{"data":{"user":null},"errors":[{"path":["user"],"message":"boom"}]}`, true, false, false, false},
		"null user, no error":      {`{"data":{"user":null}}`, true, false, true, false},
		"aliased user NOT_FOUND":   {`{"data":{"u0":{"login":"a"},"u3":null},"errors":[{"type":"NOT_FOUND","path":["u3"],"message":"gone"}]}`, false, false, false, false},
		"a field under the user":   {`{"data":{"user":{"contributionsCollection":null}},"errors":[{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"boom"}]}`, false, false, false, false},
		"an answered user":         {`{"data":{"user":{"createdAt":"2010-08-29T16:25:48Z"}}}`, false, false, false, false},
		"repository still its own": {`{"data":{"repository":null},"errors":[{"type":"NOT_FOUND","path":["repository"],"message":"gone"}]}`, true, false, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			var dest map[string]any
			err := parseGraphQLResponse([]byte(tc.body), &dest, logger)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want an error: %v", err, tc.wantErr)
			}
			if got := errors.Is(err, ErrNotFound); got != tc.wantNotFound {
				t.Errorf("errors.Is(err, ErrNotFound) = %v, want %v (%v)", got, tc.wantNotFound, err)
			}
			if got := IsDefinitiveAnswer(err); got != tc.wantDefinitive {
				t.Errorf("IsDefinitiveAnswer = %v, want %v (%v)", got, tc.wantDefinitive, err)
			}
			if got := errors.Is(err, ErrGraphQLRootUnanswered); got != tc.wantUnanswered {
				t.Errorf("errors.Is(err, ErrGraphQLRootUnanswered) = %v, want %v (%v)", got, tc.wantUnanswered, err)
			}
			if tc.wantErr && ClassifyError(err) == ClassTransient {
				t.Errorf("the error is transient (%v): the request loop would retry an answer", err)
			}
		})
	}
}
