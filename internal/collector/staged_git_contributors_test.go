// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/build"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/gitlab"
)

// stagedGitLabContributors runs the contributors step of a staged
// collection over a GitLab client whose server answers the project members
// and then the git contributors with status (or the members alone, for 0).
func stagedGitLabContributors(t *testing.T, ctx context.Context, contributorsStatus int, onContributors func()) (*CollectResult, int, *recordingStager, string) {
	t.Helper()
	t.Cleanup(platform.SetServerErrorSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/members/all") {
			_, _ = w.Write([]byte(`[{"id":11,"username":"alex","name":"Alex Smith","state":"active","access_level":30}]`))
			return
		}
		if onContributors != nil {
			onContributors()
		}
		w.WriteHeader(contributorsStatus)
		_, _ = w.Write([]byte(`{"message":"unavailable"}`))
	}))
	t.Cleanup(server.Close)
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo}))
	client := gitlab.New(server.URL, platform.NewKeyPool([]string{"test-token"}, logger), logger)
	sc := &StagedCollector{client: client, logger: logger}
	stager := &recordingStager{t: t}
	result := &CollectResult{}
	unlisted := sc.collectContributors(ctx, stager, "group", "project", result)
	return result, unlisted, stager, logged.String()
}

// GitLab's git contributors listing failing after the client's retries does
// not fail the job (0.29.310, review round 2, ID2-F2). 0.29.309 (IC-2) made
// the failure reach the staged collector, which put it in result.Errors and
// so failed the whole job: last_collected stalled on every project whose
// endpoint keeps failing (it is computed from the repository and times out
// on large ones). The failure is recorded: a WARN with the error's kind and
// the project, and counted (the step's return, which the job's closing line
// reports). The members were staged; the job goes on.
func TestAGitContributorsFailureIsRecordedAndDoesNotFailTheJob(t *testing.T) {
	result, unlisted, stager, logged := stagedGitLabContributors(t, context.Background(), http.StatusServiceUnavailable, nil)
	if len(result.Errors) != 0 {
		t.Errorf("the job records errors %v: a failed git contributors listing fails the job", result.Errors)
	}
	if unlisted != 1 {
		t.Errorf("the step counts %d optional listings failed, want 1", unlisted)
	}
	if result.Contributors != 1 || stager.count(EntityContributor) != 1 {
		t.Errorf("staged %d contributors (result %d), want the member", stager.count(EntityContributor), result.Contributors)
	}
	var warn string
	for _, line := range strings.Split(logged, "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "git contributors") {
			warn = line
		}
	}
	for _, want := range []string{"owner=group", "repo=project", "kind=" + platform.ClassTransient.String()} {
		if !strings.Contains(warn, want) {
			t.Errorf("the WARN %q does not carry %s; the log:\n%s", warn, want, logged)
		}
	}
}

// The forge's answer about the project (the skip class) stays what it was:
// logged by the client, the members staged, no error, nothing counted.
func TestAGitContributorsSkipIsUnchanged(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound} {
		result, unlisted, stager, logged := stagedGitLabContributors(t, context.Background(), status, nil)
		if len(result.Errors) != 0 || unlisted != 0 || stager.count(EntityContributor) != 1 {
			t.Errorf("status %d: errors %v, %d counted, %d staged; want none, 0, the member", status, result.Errors, unlisted, stager.count(EntityContributor))
		}
		if !strings.Contains(logged, "is a skip, not a failure") {
			t.Errorf("status %d: the skip is not logged as before:\n%s", status, logged)
		}
	}
}

// A stop while the git contributors are listed is silent: no error, no
// WARN, nothing counted.
func TestAGitContributorsStopIsSilent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result, unlisted, _, logged := stagedGitLabContributors(t, ctx, http.StatusServiceUnavailable, cancel)
	if len(result.Errors) != 0 || unlisted != 0 || strings.Contains(logged, "level=WARN") {
		t.Errorf("a stop: errors %v, %d counted, the log:\n%s", result.Errors, unlisted, logged)
	}
	// The step's own guard: a failure that reaches it with the context done
	// (the client ends quietly on a stop it sees first; one it does not)
	// is not logged or counted either.
	var logs bytes.Buffer
	sc := &StagedCollector{client: &contributorsFakeClient{contributors: []model.Contributor{{Login: "a"}},
		err: fmt.Errorf("git contributors: %w: %w", platform.ErrOptionalListingFailed, platform.ErrTransient)},
		logger: slog.New(slog.NewTextHandler(&logs, nil))}
	done, stop := context.WithCancel(context.Background())
	stop()
	result = &CollectResult{}
	if n := sc.collectContributors(done, &recordingStager{t: t}, "o", "r", result); n != 0 || len(result.Errors) != 0 || strings.Contains(logs.String(), "level=WARN") {
		t.Errorf("a failure under a stop: %d counted, errors %v, the log:\n%s", n, result.Errors, logs.String())
	}
}

// contributorsFakeClient's listing yields its contributors and then err.
type contributorsFakeClient struct {
	platform.Client
	contributors []model.Contributor
	err          error
}

func (f *contributorsFakeClient) ListContributors(context.Context, string, string) iter.Seq2[model.Contributor, error] {
	return func(yield func(model.Contributor, error) bool) {
		for _, c := range f.contributors {
			if !yield(c, nil) {
				return
			}
		}
		if f.err != nil {
			yield(model.Contributor{}, f.err)
		}
	}
}

// Any other failure of the contributors listing fails the job as before:
// GitHub's listing (its only one), and GitLab's members. Only the git
// contributors, an optional second listing, are exempt.
func TestAContributorsListingFailureStillFailsTheJob(t *testing.T) {
	for _, err := range []error{
		fmt.Errorf("contributors page 3: %w", platform.ErrTransient),
		fmt.Errorf("members: %w", platform.ErrTransient),
		errors.New("decode: unexpected EOF"),
	} {
		var logged bytes.Buffer
		sc := &StagedCollector{client: &contributorsFakeClient{contributors: []model.Contributor{{Login: "a"}}, err: err},
			logger: slog.New(slog.NewTextHandler(&logged, nil))}
		result := &CollectResult{}
		unlisted := sc.collectContributors(context.Background(), &recordingStager{t: t}, "o", "r", result)
		if len(result.Errors) != 1 || !errors.Is(result.Errors[0], err) || unlisted != 0 {
			t.Errorf("%v: errors %v, %d counted; want the error recorded and nothing counted", err, result.Errors, unlisted)
		}
	}
}

// The collector decides on the optional listing with the platform's
// sentinel, not a client package's (0.29.311, review round 3, I3-F3, L18):
// no non-test file of the collector imports internal/platform/gitlab (the
// staged step was its one importer, for ErrGitContributorsUnlisted). The
// runtime side is TestAGitContributorsFailureIsRecordedAndDoesNotFailTheJob,
// which drives a real GitLab client.
func TestTheCollectorNeedsNoGitLabClientPackageForTheOptionalListing(t *testing.T) {
	pkg, err := build.ImportDir(".", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(pkg.GoFiles) < 20 {
		t.Fatalf("read %d non-test files of the collector, want its whole package", len(pkg.GoFiles))
	}
	const gitlabPkg = "github.com/aveloxis/aveloxis/internal/platform/gitlab"
	for _, imp := range pkg.Imports {
		if imp == gitlabPkg {
			t.Errorf("a non-test file of the collector imports %s; decide on platform.ErrOptionalListingFailed (and any other need of it is a new dependency to review)", gitlabPkg)
		}
	}
}
