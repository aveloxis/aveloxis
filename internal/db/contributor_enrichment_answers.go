// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/aveloxis/aveloxis/internal/model"
)

// What the profile enrichment's answers may write.
//
// The enrichment asks the forge about a stored contributor BY ITS LOGIN,
// and a login is not an identity (forge_user.go; "Login is not identity" in
// docs/architecture/contributor-resolution.md): a forge hands a freed login
// to the next account that asks. So an answer is the profile of whichever
// account holds the login TODAY, and it is the offered row's only when the
// row does not say otherwise. Written through the batch upsert as any
// observation is, an answer for another account made a full contributors
// row for an account that was never observed acting, and left the offered
// row stamped and unfilled for good.
//
// RecordEnrichmentAnswers is the one way an answer is written. The caller
// names the ROW it asked about, by its id, beside the answer.

// EnrichmentAnswer is one answer of the profile enrichment: the contributor
// row whose login was asked about, and the profile the forge gave for it.
type EnrichmentAnswer struct {
	CntrbID string
	Profile model.Contributor
}

// EnrichmentAnswersReport is what a pass's answers came to.
type EnrichmentAnswersReport struct {
	// Written: answers handed to the batch upsert and not taken back.
	Written int
	// AnotherAccount: the answer carries another user number of its forge
	// than the offered row does. Nothing of it was written.
	AnotherAccount int
	// NotObserved: the answering account has no row, and writing the
	// answer would have made one. Nothing of it was written.
	NotObserved int
}

// answersForAnotherAccountSQL reads, for each (offered row, forge, number,
// derived id) of the arrays, whether the row carries ANOTHER user number of
// the answer's forge than the answer's, in any of the three places a row
// carries one (its mirror when positive, a numbered identity row, its own
// id when that is a derived one): carriesAnotherUserOfTheForgeSQL, the one
// reading, forge_user.go. It returns the positions of the answers that are
// such. One statement for a pass; each entry is answered by a probe of the
// row by its primary key and one of its identity rows (the LATERAL cannot
// be flattened, OFFSET 0, as in knownHomesSQL).
const answersForAnotherAccountSQL = `
		SELECT a.ord
		FROM unnest($1::uuid[], $2::smallint[], $3::bigint[], $4::uuid[])
		     WITH ORDINALITY AS a(cntrb_id, platform_id, user_id, det_id, ord)
		CROSS JOIN LATERAL (
			WITH obs AS (SELECT a.platform_id AS platform_id, a.user_id AS user_id,
			                    $5::smallint AS github, $6::smallint AS gitlab, a.det_id AS det_id)
			SELECT ` + carriesAnotherUserOfTheForgeSQL + ` AS another
			FROM aveloxis_data.contributors
			WHERE contributors.cntrb_id = a.cntrb_id
			OFFSET 0
		) v
		WHERE v.another`

// RecordEnrichmentAnswers writes a pass's answers of the profile
// enrichment and stamps the rows they were asked for.
//
//   - An answer whose user number differs from a number of the same forge
//     that the offered row carries is ANOTHER ACCOUNT's (rule 1): nothing
//     of it is written, not to the offered row and not to a row the
//     answering account may have (the enrichment did not ask about that
//     one). The offered row is stamped, so that it is not asked again
//     before the cooldown, and the answer is counted. "A number the row
//     carries" is ANY of them: a row that carries two numbers of the forge
//     (its own, and the identity row of a second account an earlier
//     release attached) differs from every answer, and is not filled by
//     the enrichment at all. Nothing says which of the two the login's
//     answer should be trusted for.
//   - Every other answer goes through the batch upsert as before, with one
//     difference: the batch MAKES no contributors row (existingRowsOnly).
//     The account of an answer was not observed acting; where the batch
//     would have made its row (GitHub spells the login in another letter
//     case than the row holds it in; a row numbered on the other forge
//     whose address differs, rule 2), nothing is written and the answer is
//     counted. An offered row that carries no number of the forge is
//     filled as it always was.
//   - Every offered row is stamped once its answer is dealt with. When the
//     batch fails nothing is stamped and the error is returned: the next
//     pass asks again.
//
// One aggregate line is logged for a pass that left answers unwritten.
//
// Cost: the statements of the batch upsert and one stamp for each answer,
// as before (the stamp is by primary key now, it was by login), and ONE
// statement more for the pass (answersForAnotherAccountSQL).
func (s *PostgresStore) RecordEnrichmentAnswers(ctx context.Context, answers []EnrichmentAnswer) (EnrichmentAnswersReport, error) {
	var report EnrichmentAnswersReport
	if len(answers) == 0 {
		return report, nil
	}

	// Which answers are another account's. An answer with no positive
	// number derives no id (forgeUser.contributorID; every numbered user of
	// any server derives one, by its platform_id) and is not asked about
	// here: the batch writes it as a login alone.
	var rows, dets []string
	var platforms []int16
	var numbers []int64
	var sent []int // the position in answers of each array element
	for i := range answers {
		u := observationOf(nil, answers[i].Profile.Identities).user()
		det, err := u.contributorID()
		if err != nil {
			continue
		}
		rows, platforms, numbers, dets = append(rows, answers[i].CntrbID), append(platforms, u.platform), append(numbers, u.userID), append(dets, det)
		sent = append(sent, i)
	}
	another := make(map[int]bool)
	if len(rows) > 0 {
		found, err := s.pool.Query(ctx, answersForAnotherAccountSQL, rows, platforms, numbers, dets,
			int16(model.PlatformGitHub), int16(model.PlatformGitLab))
		if err != nil {
			return report, fmt.Errorf("enrichment answers, whose account each is: %w", err)
		}
		for found.Next() {
			var ord int
			if err := found.Scan(&ord); err != nil {
				found.Close()
				return report, fmt.Errorf("enrichment answers, whose account each is: %w", err)
			}
			another[sent[ord-1]] = true // WITH ORDINALITY counts from 1
		}
		found.Close()
		if err := found.Err(); err != nil {
			return report, fmt.Errorf("enrichment answers, whose account each is: %w", err)
		}
	}

	batch := make([]model.Contributor, 0, len(answers))
	firstAnother := ""
	for i := range answers {
		if another[i] {
			if firstAnother == "" {
				firstAnother = answers[i].CntrbID
			}
			continue
		}
		batch = append(batch, answers[i].Profile)
	}
	report.AnotherAccount = len(another)
	notObserved, err := s.upsertContributorBatch(ctx, batch, true)
	if err != nil {
		return report, err
	}
	report.NotObserved = notObserved
	report.Written = len(batch) - notObserved

	// The stamp, for every row asked about: so that a contributor with a
	// genuinely empty profile, and one whose login is another account's
	// now, are not asked again before the cooldown. After the batch, so
	// that only answers that were dealt with are stamped.
	unstamped := 0
	var firstUnstamped error
	for i := range answers {
		if err := s.MarkContributorEnriched(ctx, answers[i].CntrbID); err != nil {
			if errors.Is(err, context.Canceled) {
				return report, err
			}
			unstamped++
			if firstUnstamped == nil {
				firstUnstamped = err
			}
		}
	}
	if unstamped > 0 {
		s.logger.Warn("contributor enrichment: rows could not be stamped as asked; they are asked again at the next pass",
			"rows", unstamped, "of", len(answers), "first_error", firstUnstamped)
	}
	if report.AnotherAccount+report.NotObserved > 0 {
		s.logger.Info("contributor enrichment: answers that were not the offered contributor's were not written; the contributors are stamped and are asked again after the cooldown",
			"answer_is_another_account", report.AnotherAccount,
			"first_cntrb_id_with_another_account", firstAnother,
			"would_make_a_row_for_an_account_never_observed", report.NotObserved,
			"of", len(answers))
	}
	return report, nil
}
