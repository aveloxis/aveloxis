// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The three errors a Maven repository's answer can end in without a row (a
// body that is no metadata document, metadata that lists no versions, and
// an answer that is not a 2xx) name the URL asked. The configured
// repositories are validated and carry no userinfo, so the redaction at
// those sites has nothing to hide today; it is kept in case a URL with
// credentials ever reaches them, and this test is what holds it there: the
// repository is asked directly at a base that carries a user and a
// password, and no error may hold them.
func TestMavenLibyearErrorsNameTheURLWithoutItsUserinfo(t *testing.T) {
	const user, password = "deploy-user", "s3cret-token"
	for _, c := range []struct {
		name, body, want string
		status           int
	}{
		{"a body that is no metadata document", `<html xmlns="http://www.w3.org/1999/xhtml"><body>Sign in</body></html>`,
			"is not a Maven metadata document", http.StatusOK},
		{"metadata that lists no versions", `<metadata><groupId>org.example</groupId><artifactId>a</artifactId></metadata>`,
			"lists no versions", http.StatusOK},
		// The third path: the status itself is the answer (the error every
		// registry request ends in for an answer that is not a 2xx).
		{"not found", "", "HTTP 404", http.StatusNotFound},
		{"forbidden", "", "HTTP 403", http.StatusForbidden},
		{"a server error", "", "HTTP 500", http.StatusInternalServerError},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Cleanup(resetRegistryBreakers)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
			}))
			defer srv.Close()
			host := strings.TrimPrefix(srv.URL, "http://")
			base := "http://" + user + ":" + password + "@" + host
			dep := model.LibyearDep{Name: "org.example:a", Version: "1.0", Manager: "maven"}
			row, err := resolveMavenLibyearAt(context.Background(), base, "org.example", "a", dep)
			if err == nil {
				t.Fatalf("a body that is no answer gave a row: %+v", row)
			}
			msg := err.Error()
			if !strings.Contains(msg, c.want) {
				t.Fatalf("the error is not the one this case is about (%q): %v", c.want, err)
			}
			if strings.Contains(msg, password) || strings.Contains(msg, user) {
				t.Errorf("the error holds the URL's userinfo: %v", err)
			}
			// The rest of the URL is still named: which host answered.
			if !strings.Contains(msg, "***@"+host+"/org/example/a/maven-metadata.xml") {
				t.Errorf("the error does not name the URL asked, its userinfo blanked: %v", err)
			}
		})
	}
}

// A fourth error names a URL: the date of a version is read from the
// Last-Modified header of its pom, and a header that is no date fails the
// lookup with the pom address in the error.
func TestMavenPomDateErrorNamesTheURLWithoutItsUserinfo(t *testing.T) {
	const user, password = "deploy-user", "s3cret-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".pom") {
			w.Header().Set("Last-Modified", "the day before yesterday")
			return
		}
		_, _ = io.WriteString(w, `<metadata><versioning><release>1.1</release><versions><version>1.0</version><version>1.1</version></versions></versioning></metadata>`)
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	dep := model.LibyearDep{Name: "org.example:a", Version: "1.0", Manager: "maven"}
	row, err := resolveMavenLibyearAt(context.Background(), "http://"+user+":"+password+"@"+host, "org.example", "a", dep)
	if err == nil {
		t.Fatalf("a pom whose Last-Modified is no date gave a row: %+v", row)
	}
	msg := err.Error()
	if !strings.Contains(msg, "unparseable Last-Modified") {
		t.Fatalf("the error is not the one this test is about: %v", err)
	}
	if strings.Contains(msg, password) || strings.Contains(msg, user) {
		t.Errorf("the error holds the URL userinfo: %v", err)
	}
	if !strings.Contains(msg, "***@"+host+"/org/example/a/1.1/a-1.1.pom") {
		t.Errorf("the error does not name the pom asked, its userinfo blanked: %v", err)
	}
}
