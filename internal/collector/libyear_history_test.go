// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestLibyearHistoryTableExists verifies schema.sql has the libyear history table.
func TestLibyearHistoryTableExists(t *testing.T) {
	src, err := os.ReadFile("../db/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "repo_deps_libyear_history") {
		t.Error("schema.sql must create repo_deps_libyear_history table")
	}
}

// That the rotation exists, copies every column and survives a column the
// history table lacks is held by behaviour in internal/db
// (libyear_rotation_db_test.go), not by reading history.go here.

// TestLibyearRotationCalledBeforeInsert verifies the analysis phase rotates
// libyear data to history before inserting fresh data. Without rotation, old
// rows with empty licenses persist and ON CONFLICT DO NOTHING skips the update.
func TestLibyearRotationCalledBeforeInsert(t *testing.T) {
	// Since 0.29.157 the rotation and the inserts are ONE transaction
	// (store.ReplaceRepoLibyear; internal/db's tests drive it: all or
	// nothing, the previous rows to history, new keys for rows that stay).
	// What this pins is that the libyear phase writes the inventory through
	// it alone, once, and returns its failure, so nothing can be inserted on
	// top of an inventory that was not rotated.
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (ac *AnalysisCollector) scanLibyear("))
	if n := strings.Count(body, "ac.store.ReplaceRepoLibyear(ctx, repoID, rows, notes, cov)"); n != 1 {
		t.Fatalf("scanLibyear calls ReplaceRepoLibyear(ctx, repoID, rows, notes, cov) %d times; want exactly once", n)
	}
	at := strings.Index(body, "ac.store.ReplaceRepoLibyear(ctx, repoID, rows, notes, cov)")
	if !strings.Contains(body[at:min(at+500, len(body))], `return fmt.Errorf("replace dependency inventory: %w", err)`) {
		t.Error("scanLibyear must return the replace's error")
	}
	// No other statement of the phase writes: every `ac.store.` call in it
	// is the one replace.
	if n := strings.Count(body, "ac.store."); n != 1 {
		t.Errorf("scanLibyear makes %d store calls; the replace must be the only one, so nothing is written before the whole inventory is in memory", n)
	}

	// A store call made through a helper is not spelled `ac.store.` in the
	// phase, so the count above cannot see it. The collector's own methods
	// the phase calls are therefore a reviewed list: each is handed the
	// store as an interface of ONE method, which is all it can do to the
	// store. A method called from the phase that is not listed fails here
	// until it is added with what it does.
	reviewed := map[string]struct{ takesTheStoreAs, storeMethod, what string }{
		"registriesThatStoppedAnswering": {"libyearStoredAnswers", "RepoLibyearNamesARegistryAnswered",
			"reads the stored inventory, once, before the replace"},
		"recordInventoryAttempt": {"inventoryAttemptStore", "RecordInventoryAttempt",
			"writes the attempt columns of the coverage record, on a path that returns without the inventory replaced"},
	}
	called := map[string]int{}
	for _, m := range regexp.MustCompile(`\bac\.([A-Za-z_]\w*)\(`).FindAllStringSubmatch(body, -1) {
		called[m[1]]++
	}
	for name := range called {
		if _, ok := reviewed[name]; !ok {
			t.Errorf("scanLibyear calls ac.%s, which this test has not reviewed: say what it does to the store", name)
		}
	}
	files := srctest.PackageFiles(t, "internal/collector", 50)
	interfaceMethods := func(name string) []string {
		t.Helper()
		for _, src := range files {
			src = srctest.StripGoComments(src)
			if !strings.Contains(src, "type "+name+" interface") {
				continue
			}
			var methods []string
			for _, m := range regexp.MustCompile(`(?m)^\s*([A-Z]\w*)\(`).FindAllStringSubmatch(srctest.TypeBody(t, src, name), -1) {
				methods = append(methods, m[1])
			}
			return methods
		}
		t.Fatalf("no interface type %s in internal/collector: the helper it was handed the store through moved", name)
		return nil
	}
	for name, r := range reviewed {
		if called[name] == 0 {
			t.Errorf("scanLibyear no longer calls ac.%s (%s): remove it from the reviewed list", name, r.what)
			continue
		}
		if got := interfaceMethods(r.takesTheStoreAs); len(got) != 1 || got[0] != r.storeMethod {
			t.Errorf("%s has the methods %v; ac.%s was reviewed as reaching the store through %s alone", r.takesTheStoreAs, got, name, r.storeMethod)
		}
		helper := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (ac *AnalysisCollector) "+name+"("))
		if strings.Contains(helper, "ac.store.") {
			t.Errorf("ac.%s calls the store directly; it was reviewed as reaching it through %s alone", name, r.takesTheStoreAs)
		}
	}
	// The read is made once and before the replace: after it, the stored
	// inventory is this analysis's own.
	read := strings.Index(body, "ac.registriesThatStoppedAnswering(")
	if called["registriesThatStoppedAnswering"] != 1 || read < 0 || read > at {
		t.Errorf("scanLibyear must read the stored inventory exactly once, before the replace (calls: %d)", called["registriesThatStoppedAnswering"])
	}
	// Every recorded attempt is on a path that returns an error with no
	// further write of the inventory.
	for rest, offset := body, 0; ; {
		i := strings.Index(rest, "ac.recordInventoryAttempt(")
		if i < 0 {
			break
		}
		after := rest[i:]
		ret := strings.Index(after, "return fmt.Errorf(")
		if ret < 0 || strings.Contains(after[:ret], "ac.store.") {
			t.Errorf("the attempt recorded at byte %d of scanLibyear is not followed by a return of the failure before another store call", offset+i)
		}
		rest, offset = after[len("ac.recordInventoryAttempt("):], offset+i+len("ac.recordInventoryAttempt(")
	}
}
