// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// `aveloxis merge-cntrb-collisions` — v0.22.3 one-shot consolidation
// of the rename-merge cases v0.22.2's data migration left behind.
// Soft-merges each loser/winner pair via the v0.20.2 phase D
// pattern: move the pair's identity row, copy non-empty fields, insert
// alias, mark loser cntrb_deleted=1. A pair whose loser is (also) another
// account's row is never merged; such pairs are counted (review 25, H1;
// review 28, F1, F4).
//
// Operator workflow:
//
//	aveloxis merge-cntrb-collisions --dry-run     # show the plan
//	aveloxis merge-cntrb-collisions               # merge
//
// See summary/changelog/v0.22.md (the v0.22.3 entry) for the full rationale.

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/spf13/cobra"
)

func mergeCntrbCollisionsCmd(cfgPath *string) *cobra.Command {
	var (
		dryRun    bool
		batchSize int
		limit     int
	)

	cmd := &cobra.Command{
		Use:   "merge-cntrb-collisions",
		Short: "Soft-merge the cntrb_id collisions left over from migrate-cntrb-ids",
		Long: `Opt-in one-shot data consolidation (v0.22.3).

For each rename-merge collision identified by ` + "`aveloxis migrate-cntrb-ids`" + `
(loser row has random cntrb_id, winner row has the deterministic
PlatformUUID target ID, both reference the same gh_user_id):

  1. Move the pair's contributor_identities row from loser to winner
     so future Resolve calls hit the active row (only that one).
  2. Merge non-empty fields from loser into winner with prefer-
     existing semantics (cntrb_email, cntrb_canonical, cntrb_company,
     cntrb_location, cntrb_full_name).
  3. Insert a contributors_aliases row mapping loser's email to
     winner so commit-email resolution still routes correctly.
  4. Mark loser cntrb_deleted = 1. Row stays in place; child FKs
     remain valid; read-path queries filter via COALESCE(
     cntrb_deleted, 0) = 0.

A pair whose loser is (also) another account's row (another number in
its mirror, its identity rows or its derived id) is never merged: it is
left out and counted as left_loser_carries_another_account.

No FK rewrites — same R10 (FK integrity) guarantee v0.20.2 phase D
established. Operator can run this any time after migrate-cntrb-ids;
it's independent and idempotent.

Use --dry-run first to see the plan.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMergeCntrbCollisions(*cfgPath, dryRun, batchSize, limit)
		},
	}

	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "show the merge plan without writing")
	cmd.Flags().IntVar(&batchSize, "batch-size", 500, "pairs merged per batch (each pair is one transaction)")
	cmd.Flags().IntVar(&limit, "limit", 0, "cap total pairs merged this run (0 = no cap)")

	return cmd
}

func runMergeCntrbCollisions(cfgPath string, dryRun bool, batchSize, limit int) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer store.Close()

	count, err := db.CountCntrbIDCollisions(ctx, store)
	if err != nil {
		return fmt.Errorf("count collisions: %w", err)
	}
	// The pairs the command leaves (the loser is also another account's
	// row), in the plan line too (review 28, F4): a database where every
	// pair is left must not report "nothing to merge" alone.
	logger.Info("v0.22.3 cntrb_id collision merge plan",
		"unresolved_collisions", count,
		"left_loser_carries_another_account", pairsLeft(ctx, store, logger),
		"dry_run", dryRun,
		"batch_size", batchSize,
		"limit_cap", limit)

	if count == 0 {
		logger.Info("no unresolved collisions — nothing to merge")
		return nil
	}

	if dryRun {
		sample, err := db.SampleCntrbIDCollisions(ctx, store, 20)
		if err != nil {
			return fmt.Errorf("sample collisions: %w", err)
		}
		logger.Info("=== sample plan (first 20 pairs) ===")
		for _, c := range sample {
			logger.Info("  collision",
				"loser_login", c.LoserLogin, "winner_login", c.WinnerLogin,
				"platform_user_id", c.PlatformUserID,
				"loser_id", c.LoserID, "winner_id", c.WinnerID)
		}
		logger.Info("dry-run complete — no changes written. Re-run without --dry-run to apply.")
		return nil
	}

	startedAt := time.Now()
	batch := func(ctx context.Context, n int) (int, []db.CntrbIDCollision, error) {
		return db.MergeCntrbIDCollisionsBatch(ctx, store, n)
	}
	merged, skipped, left, err := mergeCollisionBatches(ctx, logger, batch, batchSize, limit)
	if err != nil {
		return err
	}

	// Pairs the command never merges: the loser carries another account's
	// numbered identity row (review 25, H1). Not sampled, so they never
	// hold the loop; counted here under their own name. The pairs the last
	// batch skipped were named by the loop (its WARN) and are counted here.
	logger.Info("v0.22.3 cntrb_id collision merge complete",
		"merged", merged,
		"skipped_changed_since_sampled", skipped,
		"left_skipped_by_the_last_batch", len(left),
		"left_loser_carries_another_account", pairsLeft(ctx, store, logger),
		"duration", time.Since(startedAt).Round(time.Second))
	return nil
}

// pairsLeft is the number of pairs the command never merges because the
// loser is also another account's row, for a log line; "unknown" when the
// count fails (logged).
func pairsLeft(ctx context.Context, store *db.PostgresStore, logger *slog.Logger) any {
	left, err := db.CountCntrbIDCollisionsLoserCarriesAnotherAccount(ctx, store)
	if err != nil {
		if ctx.Err() != nil {
			return "unknown (interrupted before the count)" // an interrupt, not a failed count
		}
		logger.Warn("could not count the pairs left because the loser is also another account's row", "error", err)
		return "unknown (the count failed; logged)"
	}
	return left
}

// mergeBatch is one batch of the merge (db.MergeCntrbIDCollisionsBatch
// over the command's store): the number of pairs merged and the pairs
// skipped because they changed since the sample.
type mergeBatch func(ctx context.Context, batchSize int) (int, []db.CntrbIDCollision, error)

// mergeReportCap is how many of the pairs left by the last batch the loop
// names in the log; the count names them all.
const mergeReportCap = 20

// mergeCollisionBatches runs batches until one merges nothing, or the
// --limit cap is reached. It returns the pairs merged, the skips of every
// batch, and the pairs the last batch skipped (left: not merged by this
// run).
//
// A batch that merges nothing ends the run, whatever it skipped (0.29.310,
// review round 2, ID2-F1). The loop went on while a batch skipped a pair,
// on the reading that a skipped pair is not sampled again; a pair that is
// skipped for a reason that does not go away is sampled at every batch (the
// pair of a git-only host's number was one: mergeWinner names no winner for
// it), and the command never ended. The sample is the same pairs in the
// same order until something changes them, so a batch of skips alone would
// be sampled again as it was. The pairs it skipped are reported (a WARN
// naming the first mergeReportCap of them, and their count); a full batch
// of skips may stand in front of pairs the run never reached, which the
// WARN says too. A later run takes them all again.
func mergeCollisionBatches(ctx context.Context, logger *slog.Logger, batch mergeBatch, batchSize, limit int) (merged, skipped int, left []db.CntrbIDCollision, err error) {
	startedAt := time.Now()
	for {
		if limit > 0 && merged >= limit {
			logger.Info("hit --limit cap, stopping", "merged", merged, "limit", limit)
			return merged, skipped, nil, nil
		}
		thisBatch := batchSize
		if limit > 0 && merged+thisBatch > limit {
			thisBatch = limit - merged
		}

		batchMerged, batchSkipped, err := batch(ctx, thisBatch)
		merged += batchMerged
		skipped += len(batchSkipped)
		if err != nil {
			if ctx.Err() != nil {
				// An interrupt, not a failed batch: said as one, and the run
				// still ends on the error (the work is not complete).
				logger.Info("merge interrupted — partial progress preserved; re-run to continue",
					"batch_merged", batchMerged, "total_merged", merged)
				return merged, skipped, nil, err
			}
			logger.Error("batch merge errored mid-way — partial progress preserved",
				"batch_merged", batchMerged, "total_merged", merged, "error", err)
			return merged, skipped, nil, err
		}
		logger.Info("batch complete",
			"batch_merged", batchMerged,
			"batch_skipped_changed_since_sampled", len(batchSkipped),
			"total_merged", merged,
			"elapsed", time.Since(startedAt).Round(time.Second))

		if batchMerged > 0 {
			continue
		}
		if len(batchSkipped) > 0 {
			named := batchSkipped
			if len(named) > mergeReportCap {
				named = named[:mergeReportCap]
			}
			pairs := make([]string, 0, len(named))
			for _, p := range named {
				pairs = append(pairs, fmt.Sprintf("%s (%s) -> %s (%s), platform %d user %d",
					p.LoserLogin, p.LoserID, p.WinnerLogin, p.WinnerID, p.PlatformID, p.PlatformUserID))
			}
			logger.Warn("a batch merged nothing and skipped every pair it sampled (each changed since it was sampled); stopping rather than sampling them again — a later run takes them again",
				"skipped_pairs", len(batchSkipped),
				"batch_was_full", len(batchSkipped) == thisBatch,
				"pairs", strings.Join(pairs, "; "),
				"pairs_named", len(named))
		}
		return merged, skipped, batchSkipped, nil
	}
}
