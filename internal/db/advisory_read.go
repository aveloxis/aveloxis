// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// What the three uncached routes of 0.29.247 read (summary/70, 5.3): a
// repository's exploit-probability scores, the settings behind the
// "likely" label, and one advisory's full text. None of them is in a
// cached answer: the scores move with every daily file, the settings are
// the operator's, and the full text is per advisory, not per repository.

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// RepoExploitScore is the score of one CVE of one advisory a repository
// holds a current finding for.
type RepoExploitScore struct {
	VulnID     string     `json:"vuln_id"`
	CVE        string     `json:"cve"`
	Score      float64    `json:"score"`
	Percentile float64    `json:"percentile"`
	ScoreDate  *time.Time `json:"score_date"`
}

// RepoExploitScoresMax bounds one answer. A repository's current findings
// name a few hundred advisories at most on the fleets measured, each with
// one to three CVEs; the bound is far above that and keeps the answer's
// size fixed whatever a repository holds.
const RepoExploitScoresMax = 5000

// GetRepoExploitScores returns the scores of the CVEs of the advisories the
// repository has a live finding for, highest first, at most
// RepoExploitScoresMax, and whether there were more.
func (s *PostgresStore) GetRepoExploitScores(ctx context.Context, repoID int64) (scores []RepoExploitScore, truncated bool, err error) {
	rows, err := s.pool.Query(ctx, `
		WITH adv AS (
			SELECT DISTINCT v.vuln_id
			FROM `+findingsWithAdvisorySQL+`
			WHERE v.repo_id = $1 AND `+liveFindingSQL+`
		), ids AS (
			SELECT adv.vuln_id, adv.vuln_id AS sid FROM adv
			UNION
			SELECT al.vuln_id, al.alias FROM aveloxis_data.advisory_aliases al JOIN adv ON adv.vuln_id = al.vuln_id
		)
		SELECT i.vuln_id, sc.source_id, sc.score, sc.percentile, sc.score_date
		FROM ids i JOIN aveloxis_data.advisory_scores sc ON sc.source_id = i.sid
		ORDER BY sc.score DESC, i.vuln_id, sc.source_id
		LIMIT $2`, repoID, RepoExploitScoresMax+1)
	if err != nil {
		return nil, false, err
	}
	scores, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (RepoExploitScore, error) {
		var r RepoExploitScore
		err := row.Scan(&r.VulnID, &r.CVE, &r.Score, &r.Percentile, &r.ScoreDate)
		return r, err
	})
	if err != nil {
		return nil, false, err
	}
	if len(scores) > RepoExploitScoresMax {
		return scores[:RepoExploitScoresMax], true, nil
	}
	return scores, false, nil
}

// AdvisorySettings is what a page needs to word the "likely" label and to
// say when a source's removals are held.
type AdvisorySettings struct {
	// LikelyUpper and LikelyLower are the band as probabilities from 0 to
	// 1; nil when no serve has stored one.
	LikelyUpper *float64                `json:"likely_upper"`
	LikelyLower *float64                `json:"likely_lower"`
	Sources     []AdvisorySourceSetting `json:"sources"`
}

// AdvisorySourceSetting is one enrichment source's state, for a page.
type AdvisorySourceSetting struct {
	Source string `json:"source"`
	// RemovalsHeld: the source's last file would have cleared more facts
	// than the configured share, and its removals wait for the operator.
	// The facts it accounts for may be stale.
	RemovalsHeld bool       `json:"removals_held"`
	LoadedAt     *time.Time `json:"loaded_at"`
}

// GetAdvisorySettings reads the band and each source's state.
func (s *PostgresStore) GetAdvisorySettings(ctx context.Context) (AdvisorySettings, error) {
	var out AdvisorySettings
	err := s.pool.QueryRow(ctx, `SELECT likely_upper, likely_lower FROM aveloxis_ops.advisory_settings WHERE singleton`).
		Scan(&out.LikelyUpper, &out.LikelyLower)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	for _, source := range AdvisorySources {
		st, err := s.GetAdvisorySourceState(ctx, source)
		if err != nil {
			return out, err
		}
		out.Sources = append(out.Sources, AdvisorySourceSetting{Source: source, RemovalsHeld: st.HeldClears > 0, LoadedAt: st.LoadedAt})
	}
	return out, nil
}

// AdvisoryText is one advisory's own text, whole.
type AdvisoryText struct {
	VulnID  string `json:"vuln_id"`
	Source  string `json:"source"`
	Summary string `json:"summary"`
	Details string `json:"details"`
	// TextComplete: the text is a fetched record's. False for an advisory
	// still held as a copy from a finding (cut at 2,000 bytes) or by its
	// identifier alone, which the drain has not fetched yet. An advisory
	// the source no longer serves keeps the text it had, and answers by the
	// state it was entered from (advisoryEnteredStateSQL).
	TextComplete bool            `json:"text_complete"`
	References   json.RawMessage `json:"references"`
	Aliases      []string        `json:"aliases"`
	Published    *time.Time      `json:"published,omitempty"`
	Modified     *time.Time      `json:"modified,omitempty"`
	WithdrawnAt  *time.Time      `json:"withdrawn_at,omitempty"`
}

// advisoryEnteredStateSQL is an advisory row's (alias a) state with an
// upstream-gone row read as the state it was entered from, 'stub' when that
// was not recorded: the expression readAdvisoryForWriteSQL compares a write
// against (VA-4, round 1 of the chunk-2 review: text_complete read the raw
// state, so a full record the source stopped serving said its text was
// cut).
const advisoryEnteredStateSQL = `(CASE WHEN a.fill_state = 'upstream_gone' THEN COALESCE(a.gone_from_state, 'stub') ELSE a.fill_state END)`

// ErrAdvisoryNotStored says the store holds no advisory by that identifier.
var ErrAdvisoryNotStored = errors.New("no such advisory")

// GetAdvisoryText reads one advisory's full text. An identifier the store
// does not hold is ErrAdvisoryNotStored.
func (s *PostgresStore) GetAdvisoryText(ctx context.Context, vulnID string) (AdvisoryText, error) {
	var t AdvisoryText
	err := s.pool.QueryRow(ctx, `
		SELECT a.vuln_id, a.source, a.summary, a.details, `+advisoryEnteredStateSQL+` = 'full', a.vuln_references,
		       COALESCE((SELECT array_agg(al.alias ORDER BY al.ordinal, al.alias)
		                 FROM aveloxis_data.advisory_aliases al WHERE al.vuln_id = a.vuln_id), '{}'::text[]),
		       a.published_at, a.modified_at, a.withdrawn_at
		FROM aveloxis_data.advisories a WHERE a.vuln_id = $1`, vulnID).
		Scan(&t.VulnID, &t.Source, &t.Summary, &t.Details, &t.TextComplete, &t.References, &t.Aliases,
			&t.Published, &t.Modified, &t.WithdrawnAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrAdvisoryNotStored
	}
	return t, err
}
