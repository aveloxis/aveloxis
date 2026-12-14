// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// skipCounts reads the two identity counters off the batch's one
// "observations skipped" line ("absent" when the batch logged no such line).
func skipCounts(t *testing.T, logs string) string {
	t.Helper()
	var lines []string
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "contributor batch: observations skipped") {
			lines = append(lines, line)
		}
	}
	switch len(lines) {
	case 0:
		return "absent"
	case 1:
	default:
		t.Fatalf("%d skip lines for one batch, want one:\n%s", len(lines), logs)
	}
	field := func(name string) string {
		for _, f := range strings.Fields(lines[0]) {
			if v, ok := strings.CutPrefix(f, name+"="); ok {
				return v
			}
		}
		return "missing"
	}
	return fmt.Sprintf("second_accounts_inside_one_entry=%s identities_not_of_a_forge=%s",
		field("second_accounts_inside_one_entry"), field("identities_not_of_a_forge"))
}

// The identities a batch entry does not attach are counted apart by why
// (0.29.311, review round 3, I3-F2): a second account of a forge inside one
// entry (second_accounts_inside_one_entry), and an identity of a platform
// that is not a forge, a git-only host's number or a platform past the
// int16 range (identities_not_of_a_forge). Since 0.29.310 the second kind
// was counted as the first, so the line said "second accounts" for an
// entry that carried one account. Log counters only: what is written is
// the same either way (TestABatchWritesNoIdentityRowForAPlatformThatIsNotAForge,
// TestABatchEntryAttachesOnlyTheIdentityItIsKeyedBy).
func TestTheSkippedIdentitiesAreCountedByWhyTheyWereNotAttached(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gitOnly := model.PlatformGenericGit
	cases := []struct {
		name   string
		idents func(login string, a, b, c int64) []model.ContributorIdentity
		want   string
	}{
		{"a git-only number ahead of a GitHub identity", func(login string, a, _, c int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: gitOnly, UserID: c, Login: login}, {Platform: model.PlatformGitHub, UserID: a, Login: login}}
		}, "second_accounts_inside_one_entry=0 identities_not_of_a_forge=1"},
		{"a git-only number alone", func(login string, _, _, c int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: gitOnly, UserID: c, Login: login}}
		}, "second_accounts_inside_one_entry=0 identities_not_of_a_forge=1"},
		{"github.com's number past the int16 range", func(login string, a, _, _ int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: 65536 + model.PlatformGitHub, UserID: a, Login: login}}
		}, "second_accounts_inside_one_entry=0 identities_not_of_a_forge=1"},
		{"gitlab.com's platform past the int16 range with no number", func(login string, _, _, _ int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: 65536 + model.PlatformGitLab, Login: login}}
		}, "second_accounts_inside_one_entry=0 identities_not_of_a_forge=1"},
		{"two GitHub accounts", func(login string, a, b, _ int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: a, Login: login}, {Platform: model.PlatformGitHub, UserID: b, Login: login + "-second"}}
		}, "second_accounts_inside_one_entry=1 identities_not_of_a_forge=0"},
		{"a GitLab account after a GitHub one", func(login string, a, b, _ int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: a, Login: login}, {Platform: model.PlatformGitLab, UserID: b, Login: login + "-second"}}
		}, "second_accounts_inside_one_entry=1 identities_not_of_a_forge=0"},
		{"both kinds in one entry", func(login string, a, b, c int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: model.PlatformGitLab, UserID: a, Login: login}, {Platform: gitOnly, UserID: c, Login: login},
				{Platform: model.PlatformGitLab, UserID: b, Login: login + "-second"}, {Platform: 65536 + model.PlatformGitLab, UserID: b, Login: login}}
		}, "second_accounts_inside_one_entry=1 identities_not_of_a_forge=2"},
		{"one GitHub account (nothing skipped)", func(login string, a, _, _ int64) []model.ContributorIdentity {
			return []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: a, Login: login}}
		}, "absent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			login, a, b, c := pathsTag("skip-why"), smallUserID(), smallUserID(), smallUserID()
			t.Cleanup(func() { removeCountRows(store, login) })
			removeContributors(t, store, detID(1, a), detID(1, b), detID(2, a), detID(2, b), detID(int16(gitOnly), c))
			t.Cleanup(func() {
				cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.contributor_identities
					WHERE platform_id = $1 AND platform_user_id = $2`, int16(gitOnly), c)
			})
			logs := observedLogs(store)
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{{Login: login, Identities: tc.idents(login, a, b, c)}}); err != nil {
				t.Fatalf("batch: %v", err)
			}
			if got := skipCounts(t, logs.String()); got != tc.want {
				t.Errorf("the batch reports %s, want %s; the log:\n%s", got, tc.want, logs.String())
			}
		})
	}
}
