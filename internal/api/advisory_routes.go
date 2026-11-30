// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

// The three uncached routes of 0.29.247 (summary/70, 5.3). They are apart
// from the cached vulnerability list on purpose: the scores move with every
// daily file, and a cached answer has no time limit; the settings are the
// operator's and change without any repository's data changing; and an
// advisory's full text is not a repository's.

import (
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/db"
)

// handleRepoVulnerabilityScores serves the exploit-probability scores of
// the CVEs behind a repository's live findings.
func (s *Server) handleRepoVulnerabilityScores(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}
	scores, truncated, err := s.store.GetRepoExploitScores(r.Context(), repoID)
	if err != nil {
		s.serverError(w, r, "handleRepoVulnerabilityScores", err)
		return
	}
	if scores == nil {
		scores = []db.RepoExploitScore{}
	}
	s.writeJSON(w, r, map[string]any{"scores": scores, "truncated": truncated})
}

// handleVulnerabilitySettings serves the band behind the "likely" label and
// each source's held-removals state.
func (s *Server) handleVulnerabilitySettings(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireUser(w, r); !ok {
		return
	}
	settings, err := s.store.GetAdvisorySettings(r.Context())
	if err != nil {
		s.serverError(w, r, "handleVulnerabilitySettings", err)
		return
	}
	s.writeJSON(w, r, settings)
}

// handleAdvisory serves one advisory's full text.
func (s *Server) handleAdvisory(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireUser(w, r); !ok {
		return
	}
	id := r.PathValue("vulnID")
	if !storableText(id) {
		// Not an identifier any advisory can have; asked of the store it
		// was a 500 and an ERROR line any signed-in user could write.
		http.Error(w, "no such advisory", http.StatusNotFound)
		return
	}
	text, err := s.store.GetAdvisoryText(r.Context(), id)
	if errors.Is(err, db.ErrAdvisoryNotStored) {
		http.Error(w, "no such advisory", http.StatusNotFound)
		return
	}
	if err != nil {
		s.serverError(w, r, "handleAdvisory", err)
		return
	}
	if text.References == nil {
		text.References = []byte("[]")
	}
	s.writeJSON(w, r, text)
}

// storableText reports whether s is text PostgreSQL can hold: valid UTF-8
// with no NUL byte.
func storableText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
