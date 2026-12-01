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

	merged, skipped := 0, 0
	startedAt := time.Now()
	for {
		if limit > 0 && merged >= limit {
			logger.Info("hit --limit cap, stopping", "merged", merged, "limit", limit)
			break
		}
		thisBatch := batchSize
		if limit > 0 && merged+thisBatch > limit {
			thisBatch = limit - merged
		}

		batchMerged, batchSkipped, err := db.MergeCntrbIDCollisionsBatch(ctx, store, thisBatch)
		merged += batchMerged
		skipped += batchSkipped
		if err != nil {
			logger.Error("batch merge errored mid-way — partial progress preserved",
				"batch_merged", batchMerged, "total_merged", merged, "error", err)
			return err
		}
		logger.Info("batch complete",
			"batch_merged", batchMerged,
			"batch_skipped_changed_since_sampled", batchSkipped,
			"total_merged", merged,
			"elapsed", time.Since(startedAt).Round(time.Second))

		// A skipped pair changed after the sample and is not sampled again,
		// so a batch of skips alone does not mean the loop has drained.
		if batchMerged == 0 && batchSkipped == 0 {
			break
		}
	}

	// Pairs the command never merges: the loser carries another account's
	// numbered identity row (review 25, H1). Not sampled, so they never
	// hold the loop; counted here under their own name.
	logger.Info("v0.22.3 cntrb_id collision merge complete",
		"merged", merged,
		"skipped_changed_since_sampled", skipped,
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
		logger.Warn("could not count the pairs left because the loser is also another account's row", "error", err)
		return "unknown (the count failed; logged)"
	}
	return left
}
