// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// The coverage object's lockfiles_unread (0.29.214) on the three answers
// that carry it: null until a reading of the lockfiles does not finish, then
// the reason and the date of the last reading that did; and an answer cached
// before the reading must not outlive it (the writer moves the repository's
// cache state).
func TestTheCoverageObjectCarriesTheLockfileCaution(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	tag := fmt.Sprintf("_avlock%d", time.Now().UnixNano())
	var repoID int64
	if err := store.Pool().QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ($1, 'locks', $2, 1) RETURNING repo_id`, "https://github.com/"+tag+"/locks", tag).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	s, err := NewWithOptions(store, logger, Options{ExemptCIDRs: DefaultExemptCIDRs, ResponseCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	sid := strconv.FormatInt(repoID, 10)
	// Each answer's coverage object, raw (to see the key and its null) and
	// decoded.
	answers := func() map[string]map[string]json.RawMessage {
		t.Helper()
		out := map[string]map[string]json.RawMessage{}
		for _, path := range []string{"/api/v1/repos/" + sid + "/vulnerabilities", "/api/v1/repos/" + sid + "/stats", "/api/v1/repos/stats?ids=" + sid} {
			w := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.RemoteAddr = "127.0.0.1:50000"
			s.Handler().ServeHTTP(w, req)
			if w.Code != http.StatusOK {
				t.Fatalf("GET %s = %d %s", path, w.Code, w.Body.String())
			}
			var body map[string]json.RawMessage
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if inner, batch := body[sid]; batch {
				body = nil
				if err := json.Unmarshal(inner, &body); err != nil {
					t.Fatal(err)
				}
			}
			var cov map[string]json.RawMessage
			if err := json.Unmarshal(body["coverage"], &cov); err != nil {
				t.Fatalf("GET %s: no coverage object: %s", path, w.Body.String())
			}
			out[path] = cov
		}
		return out
	}
	record := func(r model.LockfileReading) {
		t.Helper()
		if err := store.RecordLockfileReading(ctx, repoID, r); err != nil {
			t.Fatal(err)
		}
	}

	// Read, with the snapshot a completed reading leaves: the key is there
	// and null. (0.29.215: "behind" is decided from the lockfile rows that
	// are STORED, so the test stores some, as a reading does.)
	if err := store.ReplaceRepoLockfileSnapshot(ctx, repoID,
		[]*db.RepoLockfileInfo{{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 1, DirectCount: 1}},
		nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	record(model.LockfileReading{Completed: true, Lockfiles: true})
	// A completed scan that found nothing: the repository reads clean until
	// its lockfiles go unread (0.29.216), on all three answers.
	if err := store.RecordScanCoverage(ctx, repoID, model.ScanCoverage{Outcome: model.ScanSent, FirstScan: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetVulnScanLastRun(ctx, repoID); err != nil {
		t.Fatal(err)
	}
	clean := func(when string, want bool) {
		t.Helper()
		for path, cov := range answers() {
			if got := string(cov["clean_result"]); got != strconv.FormatBool(want) {
				t.Errorf("%s: %s: clean_result = %s; want %v", when, path, got, want)
			}
			if string(cov["state"]) != `"scanned"` || string(cov["count_blank"]) != "false" {
				t.Errorf("%s: %s: state %s, count_blank %s; the caution changes neither", when, path, cov["state"], cov["count_blank"])
			}
		}
	}
	clean("read", true)
	for path, cov := range answers() {
		if raw, has := cov["lockfiles_unread"]; !has || string(raw) != "null" {
			t.Errorf("%s: lockfiles_unread = %s (present %v); want null", path, raw, has)
		}
	}
	// Behind: the reason, and the date of the reading that finished. These
	// are the answers just cached.
	record(model.LockfileReading{NotCompleted: model.InventoryAttemptReadMemoryLimit, Lockfiles: true})
	for path, cov := range answers() {
		var u *vulnclass.LockfilesUnread
		if err := json.Unmarshal(cov["lockfiles_unread"], &u); err != nil || u == nil {
			t.Fatalf("%s: lockfiles_unread = %s", path, cov["lockfiles_unread"])
		}
		if u.Reason != model.InventoryAttemptReadMemoryLimit || u.LastReadAt == nil || time.Since(*u.LastReadAt) > time.Minute {
			t.Errorf("%s: %+v; want the memory limit and the reading just made", path, u)
		}
	}
	clean("behind", false)
	// Some lockfiles too large, in a reading that replaced the snapshot
	// (0.29.216): its own reason, and no clean claim either.
	record(model.LockfileReading{NotCompleted: model.LockfileUnreadTooLarge, Lockfiles: true})
	for path, cov := range answers() {
		var u *vulnclass.LockfilesUnread
		if err := json.Unmarshal(cov["lockfiles_unread"], &u); err != nil || u == nil || u.Reason != model.LockfileUnreadTooLarge {
			t.Errorf("%s: too large: %s", path, cov["lockfiles_unread"])
		}
	}
	clean("some too large", false)
	// A record with no sizes (as every record before 0.29.306): the list
	// is null, not empty.
	for path, cov := range answers() {
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(cov["lockfiles_unread"], &keys); err != nil || string(keys["lockfiles"]) != "null" {
			t.Errorf("%s: too large, no sizes on the record: lockfiles = %s; want the key, null", path, keys["lockfiles"])
		}
	}
	// 0.29.306: the reading that left lockfiles unread for their size, as
	// the analysis writes it (the snapshot, its failed lockfiles and the
	// reading in one transaction): the list, on all three answers.
	size := int64(300 << 20)
	if err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(db.LockfileRows) error) error {
		return write(db.LockfileRows{Inventory: []*db.RepoLockfileInfo{
			{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 1, DirectCount: 1}}})
	}, []model.ManifestFailure{
		{Path: "web/yarn.lock", Kind: "yarn.lock", Reason: model.ManifestFailedRead, TooLarge: &model.FileTooLarge{SizeBytes: &size, LimitBytes: 146 << 20}},
		{Path: "api/Cargo.lock", Kind: "Cargo.lock", Reason: model.ManifestFailedParse},
	}, func() model.LockfileReading {
		return model.LockfileReading{NotCompleted: model.LockfileUnreadTooLarge, Lockfiles: true}
	}); err != nil {
		t.Fatal(err)
	}
	const list = `[{"path":"web/yarn.lock","size_bytes":314572800,"limit_bytes":153092096}]`
	for path, cov := range answers() {
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(cov["lockfiles_unread"], &keys); err != nil || string(keys["lockfiles"]) != list {
			t.Errorf("%s: too large, with sizes: lockfiles = %s; want %s", path, keys["lockfiles"], list)
		}
	}
	clean("some too large, listed", false)
	// The next reading's snapshot is refused for its rows (the collector
	// records the row limit's reason): the failed lockfiles on the record
	// are the earlier reading's, and the list is null.
	var failedBefore string
	if err := store.Pool().QueryRow(ctx, `SELECT lockfiles_failed::text FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID).Scan(&failedBefore); err != nil {
		t.Fatal(err)
	}
	record(model.LockfileReading{NotCompleted: model.LockfileUnreadRowsOverLimit, Lockfiles: true})
	for path, cov := range answers() {
		var u struct {
			Reason    string          `json:"reason"`
			Lockfiles json.RawMessage `json:"lockfiles"`
		}
		if err := json.Unmarshal(cov["lockfiles_unread"], &u); err != nil || u.Reason != model.LockfileUnreadRowsOverLimit || string(u.Lockfiles) != "null" {
			t.Errorf("%s: the row limit: %s; want its reason and lockfiles null", path, cov["lockfiles_unread"])
		}
	}
	clean("rows over the limit", false)
	var failedAfter string
	if err := store.Pool().QueryRow(ctx, `SELECT lockfiles_failed::text FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID).Scan(&failedAfter); err != nil {
		t.Fatal(err)
	}
	if failedAfter != failedBefore {
		t.Errorf("recording the row limit changed the failed lockfiles:\n got %s\nwant %s", failedAfter, failedBefore)
	}
	record(model.LockfileReading{NotCompleted: model.InventoryAttemptReadMemoryLimit, Lockfiles: true})
	// The date is sent as a UTC instant.
	for path, cov := range answers() {
		var raw struct {
			LastReadAt string `json:"last_read_at"`
		}
		if err := json.Unmarshal(cov["lockfiles_unread"], &raw); err != nil || !strings.HasSuffix(raw.LastReadAt, "Z") {
			t.Errorf("%s: last_read_at = %q (%v); want a UTC instant", path, raw.LastReadAt, err)
		}
	}
	// The lockfiles are deleted: the snapshot is replaced by an empty one
	// and there is nothing to caution about again.
	if err := store.ReplaceRepoLockfileSnapshot(ctx, repoID, nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	record(model.LockfileReading{Completed: true})
	for path, cov := range answers() {
		if string(cov["lockfiles_unread"]) != "null" {
			t.Errorf("%s: after the lockfiles were deleted: %s", path, cov["lockfiles_unread"])
		}
	}
	clean("read again", true)
	// Never read.
	record(model.LockfileReading{NotCompleted: model.InventoryAttemptReadFailed, Lockfiles: true})
	for path, cov := range answers() {
		var u *vulnclass.LockfilesUnread
		if err := json.Unmarshal(cov["lockfiles_unread"], &u); err != nil || u == nil || u.Reason != model.InventoryAttemptReadFailed || u.LastReadAt != nil {
			t.Errorf("%s: never read: %s", path, cov["lockfiles_unread"])
		}
		// The key is sent, and null: a client tells the two cautions apart
		// by it.
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(cov["lockfiles_unread"], &keys); err != nil || string(keys["last_read_at"]) != "null" {
			t.Errorf("%s: never read: last_read_at = %s (in %s); want the key, null", path, keys["last_read_at"], cov["lockfiles_unread"])
		}
	}
}

// The spec's list of lockfile reasons is the store's (model's one list):
// a reason the store accepts and the spec does not name is one a client
// built from the spec does not expect (0.29.306 added
// lockfile_rows_over_limit), and the object's keys are the ones the server
// sends.
func TestTheSpecNamesEveryLockfileUnreadReasonAndKey(t *testing.T) {
	doc := openAPIDocument(t)
	components, _ := doc["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	coverage, _ := schemas["Coverage"].(map[string]any)
	props, _ := coverage["properties"].(map[string]any)
	unread, _ := props["lockfiles_unread"].(map[string]any)
	unreadProps, _ := unread["properties"].(map[string]any)
	reason, _ := unreadProps["reason"].(map[string]any)
	enum, _ := reason["enum"].([]any)
	if len(enum) == 0 {
		t.Fatal("docs/api/openapi.yaml: Coverage.lockfiles_unread.reason has no enum where this test reads it")
	}
	var listed []string
	for _, v := range enum {
		listed = append(listed, fmt.Sprint(v))
	}
	if want := model.LockfileUnreadReasons(); strings.Join(listed, ",") != strings.Join(want, ",") {
		t.Errorf("the spec's reasons %v; the store's %v", listed, want)
	}
	body, err := json.Marshal(vulnclass.LockfilesUnread{})
	if err != nil {
		t.Fatal(err)
	}
	var sent map[string]json.RawMessage
	if err := json.Unmarshal(body, &sent); err != nil {
		t.Fatal(err)
	}
	required, _ := unread["required"].([]any)
	if len(required) != len(sent) || len(unreadProps) != len(sent) {
		t.Errorf("the spec requires %v and describes %d keys; the server sends %s", required, len(unreadProps), body)
	}
	for _, k := range required {
		if _, ok := sent[fmt.Sprint(k)]; !ok {
			t.Errorf("the spec requires %q, which the server does not send (%s)", k, body)
		}
	}
}
