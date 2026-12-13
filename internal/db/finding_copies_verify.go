// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The proof for dropping the copies (0.29.251; summary/70, 5.9). Until
// 0.29.239 every finding carried its own copy of what its advisory says:
// summary, details, severity, score, vector, aliases, CVE, references and
// source. Readers take those from the advisory store now; the copies are
// still written and are to be dropped by a later release. Before they are,
// this check says, for every finding and each of the nine columns, that
// the copy holds nothing the store does not:
//
//	Empty      the copy is empty by the finding writer's own emptiness rule;
//	Equal      the copy equals the store's value (the details through the
//	           copy's own cut);
//	Explained  the copy equals a form the advisory had earlier, kept in
//	           advisory_history (the prefer-nonempty writer keeps such a
//	           value when the record later lost it);
//	FAIL       anything else: a value neither the advisory nor its history
//	           holds, or a finding with no advisory.
//
// Taken in that order, each finding is in exactly one per column. Time is
// not part of it. It is not vacuous: it verifies the seed (a seed that
// dropped a variant fails it) and finds values written after the seed that
// the store had already moved past.

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/aveloxis/aveloxis/internal/advisory"
)

// FindingCopyColumns are the copied columns, in the order they are
// reported.
var FindingCopyColumns = []string{"summary", "details", "severity", "cvss_score", "cvss_vector", "aliases", "cve_id", "vuln_references", "source"}

// The outcomes.
const (
	CopyEmpty     = "empty"
	CopyEqual     = "equal"
	CopyExplained = "explained"
	CopyFail      = "fail"
)

// advisoryForm is what an advisory says, now or in an earlier form.
type advisoryForm struct {
	Source     string   `json:"source"`
	CVEID      string   `json:"cve_id"`
	Severity   string   `json:"severity"`
	CVSSScore  float64  `json:"cvss_score"`
	CVSSVector string   `json:"cvss_vector"`
	Summary    string   `json:"summary"`
	Details    string   `json:"details"`
	References any      `json:"references"`
	Aliases    []string `json:"aliases"`
}

// findingCopy is a finding's copy, with the identifier the aliases are
// normalised against.
type findingCopy struct {
	VulnID string
	advisoryForm
}

// copyValueEmpty is the finding writer's emptiness rule per column: the
// values its prefer-nonempty upsert treats as "carries nothing".
func copyValueEmpty(column string, c advisoryForm) bool {
	switch column {
	case "summary":
		return c.Summary == ""
	case "details":
		return c.Details == ""
	case "severity":
		return c.Severity == "" || c.Severity == "UNKNOWN"
	case "cvss_score":
		return c.CVSSScore <= 0
	case "cvss_vector":
		return c.CVSSVector == ""
	case "aliases":
		return len(c.Aliases) == 0
	case "cve_id":
		return c.CVEID == ""
	case "vuln_references":
		return referencesEmpty(c.References)
	case "source":
		return c.Source == ""
	}
	return false
}

func referencesEmpty(v any) bool {
	if v == nil {
		return true
	}
	list, ok := v.([]any)
	return ok && len(list) == 0
}

// copyValueEquals reports whether a copy's column says what a form of the
// advisory says. The details are compared through the copy's own cut (the
// current one, or the byte cut that copies written before it carry, as the
// tracer stored it); the aliases as the store keeps them (without the
// advisory's own identifier, empty strings and repeats, in order).
func copyValueEquals(column, vulnID string, c, form advisoryForm) bool {
	switch column {
	case "summary":
		return c.Summary == form.Summary
	case "details":
		return c.Details == form.Details || c.Details == advisory.DetailsExcerpt(form.Details) ||
			c.Details == SafeUTF8(oldByteCutExcerpt(form.Details))
	case "severity":
		return c.Severity == form.Severity
	case "cvss_score":
		return c.CVSSScore == form.CVSSScore
	case "cvss_vector":
		return c.CVSSVector == form.CVSSVector
	case "aliases":
		return reflect.DeepEqual(storedAliasForm(vulnID, c.Aliases), storedAliasForm(vulnID, form.Aliases))
	case "cve_id":
		return c.CVEID == form.CVEID
	case "vuln_references":
		return reflect.DeepEqual(c.References, form.References) || (referencesEmpty(c.References) && referencesEmpty(form.References))
	case "source":
		return c.Source == form.Source
	}
	return false
}

// oldByteCutExcerpt is the details excerpt as scans wrote it before the cut
// moved to a character's start (Copilot's review of PR #264): the first
// advisory.DetailsExcerptBytes bytes and the suffix. A character that
// straddled the cut was split, and the tracer scrubbed the half to U+FFFD,
// so a copy written then equals SafeUTF8 of this, not the current excerpt.
// Only the check reads it; nothing writes it any more.
func oldByteCutExcerpt(details string) string {
	if len(details) <= advisory.DetailsExcerptBytes {
		return details
	}
	return details[:advisory.DetailsExcerptBytes] + "..."
}

func storedAliasForm(vulnID string, aliases []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, a := range aliases {
		if a == "" || a == vulnID || seen[a] {
			continue
		}
		seen[a] = true
		out = append(out, a)
	}
	return out
}

// classifyFindingCopy gives each column's outcome for one finding. now is
// the advisory as stored (nil: the finding has no advisory, which is FAIL
// for every column before anything else); history its earlier forms.
func classifyFindingCopy(c findingCopy, now *advisoryForm, history []advisoryForm) map[string]string {
	out := make(map[string]string, len(FindingCopyColumns))
	for _, col := range FindingCopyColumns {
		switch {
		case now == nil:
			out[col] = CopyFail
		case copyValueEmpty(col, c.advisoryForm):
			out[col] = CopyEmpty
		case copyValueEquals(col, c.VulnID, c.advisoryForm, *now):
			out[col] = CopyEqual
		default:
			out[col] = CopyFail
			for _, h := range history {
				if copyValueEquals(col, c.VulnID, c.advisoryForm, h) {
					out[col] = CopyExplained
					break
				}
			}
		}
	}
	return out
}

// FindingCopyReport is the check's result.
type FindingCopyReport struct {
	Findings int64
	// NoAdvisory: findings with no advisory row. The foreign key forbids
	// one; counted so that the check does not rest on that.
	NoAdvisory int64
	// Outcomes[column][outcome] counts findings.
	Outcomes map[string]map[string]int64
	// FailSamples names up to findingCopyFailSamples failing findings, as
	// "repo_id/vuln_id column".
	FailSamples []string
}

// Fails is the number of (finding, column) pairs that failed.
func (r FindingCopyReport) Fails() int64 {
	var n int64
	for _, col := range FindingCopyColumns {
		n += r.Outcomes[col][CopyFail]
	}
	return n
}

const (
	// findingCopyWindow is how many findings one read takes: the seed's
	// window, for the seed's reason (rows that carry the long texts).
	findingCopyWindow = advisorySeedWindowRows
	// findingCopyFailSamples bounds the failing findings a report names:
	// enough to look at, never the fleet.
	findingCopyFailSamples = 20
)

// findingCopiesPageSQL reads the next window of findings with their copies
// and their advisory, after finding $1, at most $2; $3 limits it to some
// repositories (NULL: every finding, which is what the check runs with;
// the limit is for the test that shares its database).
const findingCopiesPageSQL = `
	SELECT v.vuln_id_seq, v.repo_id, v.vuln_id,
	       COALESCE(v.summary, ''), COALESCE(v.details, ''), COALESCE(v.severity, ''), COALESCE(v.cvss_score, 0),
	       COALESCE(v.cvss_vector, ''), COALESCE(v.aliases, '{}'::text[]), COALESCE(v.cve_id, ''),
	       COALESCE(v.vuln_references::text, 'null'), COALESCE(v.source, ''),
	       a.vuln_id IS NOT NULL,
	       COALESCE(a.summary, ''), COALESCE(a.details, ''), COALESCE(a.severity, ''), COALESCE(a.cvss_score, 0),
	       COALESCE(a.cvss_vector, ''), COALESCE(a.cve_id, ''), COALESCE(a.vuln_references::text, 'null'), COALESCE(a.source, ''),
	       COALESCE((SELECT array_agg(al.alias ORDER BY al.ordinal, al.alias)
	                 FROM aveloxis_data.advisory_aliases al WHERE al.vuln_id = a.vuln_id), '{}'::text[])
	FROM aveloxis_data.repo_deps_vulnerabilities v
	LEFT JOIN aveloxis_data.advisories a ON a.vuln_id = v.vuln_id
	WHERE v.vuln_id_seq > $1 AND ($3::bigint[] IS NULL OR v.repo_id = ANY($3))
	ORDER BY v.vuln_id_seq
	LIMIT $2`

// VerifyFindingCopies runs the check over every finding, in windows.
func (s *PostgresStore) VerifyFindingCopies(ctx context.Context) (FindingCopyReport, error) {
	return s.verifyFindingCopies(ctx, nil)
}

func (s *PostgresStore) verifyFindingCopies(ctx context.Context, repoIDs []int64) (FindingCopyReport, error) {
	rep := FindingCopyReport{Outcomes: map[string]map[string]int64{}}
	for _, col := range FindingCopyColumns {
		rep.Outcomes[col] = map[string]int64{CopyEmpty: 0, CopyEqual: 0, CopyExplained: 0, CopyFail: 0}
	}
	type item struct {
		repoID int64
		copy   findingCopy
		now    *advisoryForm
	}
	after := int64(0)
	for {
		rows, err := s.pool.Query(ctx, findingCopiesPageSQL, after, findingCopyWindow, repoIDs)
		if err != nil {
			return rep, err
		}
		var page []item
		for rows.Next() {
			var it item
			var seq int64
			var has bool
			var copyRefs, nowRefs string
			now := advisoryForm{}
			if err := rows.Scan(&seq, &it.repoID, &it.copy.VulnID,
				&it.copy.Summary, &it.copy.Details, &it.copy.Severity, &it.copy.CVSSScore, &it.copy.CVSSVector,
				&it.copy.Aliases, &it.copy.CVEID, &copyRefs, &it.copy.Source, &has,
				&now.Summary, &now.Details, &now.Severity, &now.CVSSScore, &now.CVSSVector, &now.CVEID, &nowRefs, &now.Source,
				&now.Aliases); err != nil {
				rows.Close()
				return rep, err
			}
			if err := json.Unmarshal([]byte(copyRefs), &it.copy.References); err != nil {
				rows.Close()
				return rep, fmt.Errorf("finding %d: its references do not decode: %w", seq, err)
			}
			if has {
				if err := json.Unmarshal([]byte(nowRefs), &now.References); err != nil {
					rows.Close()
					return rep, fmt.Errorf("advisory %s: its references do not decode: %w", it.copy.VulnID, err)
				}
				it.now = &now
			}
			page = append(page, it)
			after = seq
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return rep, err
		}
		if len(page) == 0 {
			return rep, nil
		}
		// The earlier forms are read only for the advisories of findings
		// that are neither empty nor equal in some column: few.
		first := make([]map[string]string, len(page))
		need := map[string]bool{}
		for i, it := range page {
			first[i] = classifyFindingCopy(it.copy, it.now, nil)
			for _, col := range FindingCopyColumns {
				if first[i][col] == CopyFail && it.now != nil {
					need[it.copy.VulnID] = true
				}
			}
		}
		history := map[string][]advisoryForm{}
		if len(need) > 0 {
			ids := make([]string, 0, len(need))
			for id := range need {
				ids = append(ids, id)
			}
			hrows, err := s.pool.Query(ctx, `
				SELECT vuln_id, variant::text FROM aveloxis_data.advisory_history
				WHERE vuln_id = ANY($1::text[]) ORDER BY vuln_id, history_id`, ids)
			if err != nil {
				return rep, err
			}
			for hrows.Next() {
				var id, variant string
				if err := hrows.Scan(&id, &variant); err != nil {
					hrows.Close()
					return rep, err
				}
				var form advisoryForm
				if err := json.Unmarshal([]byte(variant), &form); err != nil {
					hrows.Close()
					return rep, fmt.Errorf("advisory %s: an earlier form does not decode: %w", id, err)
				}
				history[id] = append(history[id], form)
			}
			hrows.Close()
			if err := hrows.Err(); err != nil {
				return rep, err
			}
		}
		for i, it := range page {
			rep.Findings++
			if it.now == nil {
				rep.NoAdvisory++
			}
			outcome := first[i]
			if need[it.copy.VulnID] {
				outcome = classifyFindingCopy(it.copy, it.now, history[it.copy.VulnID])
			}
			for _, col := range FindingCopyColumns {
				rep.Outcomes[col][outcome[col]]++
				if outcome[col] == CopyFail && len(rep.FailSamples) < findingCopyFailSamples {
					rep.FailSamples = append(rep.FailSamples, fmt.Sprintf("%d/%s %s", it.repoID, it.copy.VulnID, col))
				}
			}
		}
	}
}
