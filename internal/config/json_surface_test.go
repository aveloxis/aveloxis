// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// v0.25.37 JSON-surface freeze. aveloxis.json's `collection` block is
// the operator contract; the Action-1 config collapse (and any future
// refactor) must not change it. This test pins the exact key set —
// adding a knob is a deliberate act (add it here in the same commit);
// removing or renaming one is a breaking change that must be called
// out, never a refactoring side effect.

package config

import (
	"reflect"
	"strings"
	"testing"
)

var frozenCollectionKeys = []string{
	"days_until_recollect",
	"archived_recollect_multiplier",
	"workers",
	"repo_clone_dir",
	"force_full",
	"materialized_views",
	"matview_rebuild_day",
	"matview_rebuild_skip_dm_aggregates",
	"supply_chain_refresh_hours",
	"osv_rejected_queries_per_batch",
	"osv_pages_per_query",
	"package_key_fill_rows",
	"advisory_drain",                 // 0.29.238 (deliberate addition)
	"advisory_settle_minutes",        // 0.29.239 (deliberate addition)
	"advisory_first_fill_hold_hours", // 0.29.239 (deliberate addition)
	"advisory_ticker",                // 0.29.245 (deliberate addition)
	"exploited_catalogues",           // 0.29.242 (deliberate addition)
	"epss_scores",                    // 0.29.242 (deliberate addition)
	"cve_records_days",               // 0.29.242 (deliberate addition)
	"advisory_source_hours",          // 0.29.242 (deliberate addition)
	"likely_upper_percent",           // 0.29.242 (deliberate addition)
	"likely_lower_percent",           // 0.29.242 (deliberate addition)
	"source_clear_share_percent",     // 0.29.242 (deliberate addition)
	"source_clear_min",               // 0.29.242 (deliberate addition)
	"repository_host_check_hours",
	"manifest_read_cpu_seconds",
	"manifest_read_memory_mb",
	"repository_host_registration_check",
	"repository_host_threat_list_url",
	"maven_repositories",
	"declared_repository_fetch",
	"activity_history_window_days",
	"activity_history_interval_minutes",
	"activity_history_batch",
	"activity_history_concurrency",
	"activity_history_window_concurrency",
	"activity_history_cooldown_days",
	"pr_child_mode",
	"listing_mode",
	"threading_mode",
	"shard_size",
	"issue_child_mode",
	"enrich_interval_minutes",
	"search_resolve_interval_minutes",
	"affiliation_interval_minutes",
	"breadth_interval_minutes",
	"breadth_batch_size",
	"breadth_cooldown_days",
	"breadth_fetch_concurrency",
	"shutdown_grace_seconds",
	"scancode_workers",
	"scancode_start_interval_s",
	"scancode_cadence_days",
	"scancode_clone_dir",
	"scancode_shutdown_grace_minutes",
	"scancode_run_timeout_hours",
	"scancode_run_timeout_cap_hours",
	"scancode_max_in_memory",
	"vuln_scan_transitive", // v0.27.21 Phase C1 (deliberate addition)
	"dev_build_deps",       // v0.27.45 summary/19 P2 (deliberate addition)
	"github_actions_deps",  // v0.27.47 summary/19 P4 (deliberate addition)
	// 0.30.5: the measure-only comparison of declared package names.
	"own_package_names_compare",
	"skip_largest_percent", // v0.27.35 large-repo skip (deliberate addition)
	"scorecard_timeout_minutes",
	"scorecard_token_count",
	// 2026-09-12 key-pool admission control (the "54 keys behaving
	// like 3" analysis).
	"scorecard_max_concurrent",
	"github_max_inflight",
	"github_max_inflight_per_key",
	"github_budget_foreground_reserve_pct",
	"gitlab_max_requests_per_hour", // 0.29.338 (deliberate addition)
	// v0.29.7: the gone-repo recheck cadence + off switch.
	"gone_repo_recheck_days", "gone_repo_recheck_disabled",
	"scancode_timeout_cap_strikes",
	"scancode_ignore_globs",
	"staging_retention_hours",
	"phase_watchdog_minutes",
	"distribution_tracking_enabled",
	"distribution_tracking_interval_days",
	"distribution_tracking_workers",
	"distribution_tracking_start_interval_s",
	"distribution_tracking_polite_email",
	"distribution_tracking_user_agent",
	"distribution_tracking_cross_check_sources",
	"distribution_tracking_immediate_partial_reclaim",
	"mailing_list_enabled",
	"mailing_list_workers",
	"mailing_list_cadence_days",
	"mailing_list_backfill_months",
	"mailing_list_polite_email",
	"mailing_list_mirror_handling",
	"mailing_list_processor_workers",
	"mailing_list_sender_backfill_interval_minutes",
	"jira_enabled",
	"jira_workers",
	"jira_cadence_hours",
	"jira_polite_email",
	"private_network_hosts",
}

func TestCollectionJSONSurfaceIsFrozen(t *testing.T) {
	declared := map[string]bool{}
	typ := reflect.TypeOf(CollectionConfig{})
	for i := 0; i < typ.NumField(); i++ {
		tag := typ.Field(i).Tag.Get("json")
		if tag == "" || tag == "-" {
			continue
		}
		declared[strings.Split(tag, ",")[0]] = true
	}

	frozen := map[string]bool{}
	for _, k := range frozenCollectionKeys {
		frozen[k] = true
		if !declared[k] {
			t.Errorf("frozen key %q no longer exists on CollectionConfig — removing/"+
				"renaming an aveloxis.json key is a BREAKING operator change; if "+
				"deliberate, update frozenCollectionKeys in the same commit and call "+
				"it out in the changelog.", k)
		}
	}
	for k := range declared {
		if !frozen[k] {
			t.Errorf("CollectionConfig declares json key %q that is not in "+
				"frozenCollectionKeys — new knobs are welcome, but freezing the key "+
				"here (same commit) is what makes accidental surface changes "+
				"impossible.", k)
		}
	}
}
