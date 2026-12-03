// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/spf13/cobra"
)

// advisorySourcesCmd shows the enrichment sources' state and carries the
// operator's confirmation of held removals (0.29.242; summary/70, 5.3).
func advisorySourcesCmd(cfgPath *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "advisory-sources",
		Short: "Show the enrichment sources (exploited catalogues, scores, CVE records) and confirm held removals",
		Long: `Without a subcommand, lists each enrichment source: the file last applied,
when, and how many removals are held.

serve loads the sources on its own. When a source's file would clear more
advisory facts than collection.source_clear_share_percent (and at least
collection.source_clear_min), its additions are applied and its removals are
HELD: the facts stay set, serve logs an error on every load, and the pages may
show a fact that is no longer true. Look at the source, then run

  aveloxis advisory-sources confirm kev

which fetches the source's current file, checks it, shows how many facts it
would clear now, and applies it when you answer yes.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			store, _, _, closeStore, err := advisorySourcesStore(*cfgPath, time.Minute)
			if err != nil {
				return err
			}
			defer closeStore()
			return printAdvisorySources(cmd.Context(), store, cmd.OutOrStdout())
		},
	}
	var yes bool
	confirm := &cobra.Command{
		Use:   "confirm SOURCE",
		Short: "Apply a source's current file, removals included (kev, epss or euvd)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			source := args[0]
			// The confirmation downloads and applies in one hold of the
			// source's lock; ten minutes covers the largest of the three
			// files many times over.
			store, logger, opts, closeStore, err := advisorySourcesStore(*cfgPath, 10*time.Minute)
			if err != nil {
				return err
			}
			defer closeStore()
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Minute)
			defer cancel()
			out := cmd.OutOrStdout()
			ask := func(stamp string, wouldClear int) bool {
				fmt.Fprintf(out, "Source %s, file %s: applying it now would clear %d advisory fact(s) and add what is new.\n", source, stamp, wouldClear)
				if yes {
					return true
				}
				fmt.Fprint(out, "Apply it? Type yes to apply: ")
				line, _ := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
				return strings.TrimSpace(line) == "yes"
			}
			res, err := collector.ConfirmSource(ctx, store, logger, source, opts, ask)
			if err != nil {
				return err
			}
			switch res.Skipped {
			case "":
				fmt.Fprintf(out, "Applied: %d added, %d changed, %d cleared; %d advisories changed.\n",
					res.Load.Added, res.Load.Changed, res.Load.Cleared, res.Load.Advisories)
				fmt.Fprintln(out, "The pages of the repositories that hold those advisories are replaced by a running serve (its settler); with no serve running they wait for the next start.")
			default:
				fmt.Fprintln(out, "Nothing applied: "+res.Skipped+".")
			}
			return confirmSkipError(res.Skipped)
		},
	}
	confirm.Flags().BoolVar(&yes, "yes", false, "apply without asking (the count is still printed)")
	cmd.AddCommand(confirm)
	return cmd
}

// advisorySourcesStore opens the store for the command and builds the
// loaders' options from the configuration, as serve does.
func advisorySourcesStore(cfgPath string, timeout time.Duration) (*db.PostgresStore, *slog.Logger, collector.EnrichOptions, func(), error) {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		cancel()
		return nil, nil, collector.EnrichOptions{}, nil, fmt.Errorf("connecting to database: %w", err)
	}
	// The helper hands the store to its callers, so it tells it the GitLab
	// instance itself (review round 2 of 0.29.296, R2A-2).
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL)
	share, min := cfg.Collection.SourceClearGuard()
	opts := collector.EnrichOptions{Guard: db.ClearGuard{Share: share, Min: min},
		Catalogues: append([]string{}, cfg.Collection.ExploitedCatalogueList()...),
		EPSSOff:    !cfg.Collection.EPSSScoresValue()}
	return store, logger, opts, func() { store.Close(); cancel() }, nil
}

func printAdvisorySources(ctx context.Context, store *db.PostgresStore, out io.Writer) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "SOURCE\tFILE APPLIED\tROWS\tAPPLIED\tREMOVALS HELD\tFAILURES")
	for _, source := range db.AdvisorySources {
		st, err := store.GetAdvisorySourceState(ctx, source)
		if err != nil {
			return fmt.Errorf("reading the state of source %s: %w", source, err)
		}
		applied, file := "never", st.Stamp
		if st.LoadedAt != nil {
			applied = st.LoadedAt.UTC().Format("2006-01-02 15:04Z")
		}
		if file == "" {
			file = "-"
		}
		held := "none"
		if st.HeldClears > 0 {
			held = fmt.Sprintf("%d (confirm with: aveloxis advisory-sources confirm %s)", st.HeldClears, source)
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s\t%d\n", source, file, st.FileRows, applied, held, st.Failures)
	}
	return w.Flush()
}

// confirmSkipError is the command's error for a confirmation that applied
// nothing. Declining is the operator's answer and is not an error. A
// source another process holds is: with --yes in a script, an exit of 0
// read as "applied" (review round 7).
func confirmSkipError(skipped string) error {
	if skipped == collector.EnrichBusy {
		return fmt.Errorf("nothing was applied: %s; run the command again when the load has ended", skipped)
	}
	return nil
}
