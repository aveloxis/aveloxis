// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// Review 22, F2 and F4: the two link answers that write nothing are counted
// in the address search's cycle, one line each. A row soft-deleted while
// its search was out (as an earlier link of the batch does), and an
// address whose account is on a live row that carries another account too.
func TestTheAddressSearchLoopCountsTheLinksThatWriteNothing(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := store.Pool().Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	base := time.Now().UnixNano()%1_000_000_000 + 3_000_000_000
	gone, a, b := base, base+1, base+2
	tag := fmt.Sprintf("zzrefusals-%d", base)
	const gh = int(model.PlatformGitHub)
	goneRow := "00000000-0000-4000-8000-" + fmt.Sprintf("%012d", base)
	shapeAddrRow := "00000000-0000-4000-8000-" + fmt.Sprintf("%012d", base+1)
	r := db.PlatformUUID(gh, a).String()
	t.Cleanup(func() {
		c := context.Background()
		ids := []string{goneRow, shapeAddrRow, r, db.PlatformUUID(gh, gone).String()}
		for _, table := range []string{"contributors_aliases", "contributor_login_history", "contributor_identities", "contributors"} {
			_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.`+table+` WHERE cntrb_id = ANY($1::uuid[])`, ids)
		}
	})
	goneAddr, shapeAddr := tag+"-gone@example.org", tag+"-shape@example.org"
	exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, goneRow, goneAddr)
	exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, shapeAddrRow, shapeAddr)
	// R: at A's derived id, mirror B, identity rows of A and B.
	exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, gh_user_id, gh_login, cntrb_deleted) VALUES ($1::uuid, $2, $3, $4, $5, 0)`, r, tag+"-a", tag+"-r@example.net", b, tag+"-b")
	exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3), ($1::uuid, 1, $4, $5)`, r, a, tag+"-a", b, tag+"-b")

	search := &addressSearch{answers: map[string]searchAnswer{
		// While the search for this row is out, a merge soft-deletes it.
		goneAddr: {login: tag + "-g", id: gone, before: func() {
			exec(`UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, goneRow)
		}},
		shapeAddr: {login: tag + "-a", id: a},
	}}
	var logs bytes.Buffer
	s := &Scheduler{store: store, ghClient: search, logger: slog.New(slog.NewTextHandler(&logs, nil)),
		ghKeys: platform.NewKeyPool([]string{"k"}, slog.New(slog.NewTextHandler(io.Discard, nil)))}
	s.runSearchResolve(ctx)

	out := logs.String()
	for _, want := range []string{
		`rows merged away earlier in this cycle were not linked; nothing written, the attempts are stamped" refused=1`,
		`is on a row that carries another account; nothing was linked and the attempts are stamped" refused=1`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("the cycle's log has no %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "failed to link contributor") {
		t.Errorf("a link that writes nothing was logged as a failure:\n%s", out)
	}
}
