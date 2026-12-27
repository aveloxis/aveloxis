// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/google/uuid"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The SQL twin of the layout is the Go layout (summary/77 §1, item 4): the
// derivation identityDerivedIDSQL, run in the database, gives the id
// platformUUIDInternal gives, over a sample that holds both layouts (A's
// edges, B's range, a negative number) on GitHub, gitlab.com and GitLab
// servers of the reserved range; and the reading (contributorRowIDIsDerivedSQL
// and contributorRowIDForgeSQL) says of each id what its bytes say.
//
// A platform that is not a forge (a git-only host, a number no server has)
// derives NO id: the twin is NULL there, as forgeUser.contributorID refuses
// it in Go (0.29.310, review round 2, ID2-F1; one rule in Go and SQL).
func TestTheSQLTwinOfTheLayoutIsTheGoLayout(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	r := rand.New(rand.NewPCG(77, 5))
	var platforms []int16
	var numbers []int64
	for _, p := range []int16{1, 2, 3, 100, 198, 199, 255, 4, 99, 200, -1} {
		for _, n := range []int64{0, 1, 1 << 31, math.MaxUint32, math.MaxUint32 + 1, 1<<32 + 1, 5 << 32, 363811124 << 32, math.MaxInt64, -1, math.MinInt64} {
			platforms, numbers = append(platforms, p), append(numbers, n)
		}
		for i := 0; i < 40; i++ {
			platforms, numbers = append(platforms, p), append(numbers, int64(r.Uint32()), int64(r.Uint64()))
			platforms = append(platforms, p)
		}
	}
	rows, err := store.pool.Query(ctx, `SELECT ci.platform_id, ci.platform_user_id, `+identityDerivedIDSQL+`::text
		FROM unnest($1::smallint[], $2::bigint[]) AS ci(platform_id, platform_user_id)`, platforms, numbers)
	if err != nil {
		t.Fatal(err)
	}
	compared, bPrime, refused := 0, 0, 0
	var ids []string
	for rows.Next() {
		var p int16
		var n int64
		var got *string
		if err := rows.Scan(&p, &n, &got); err != nil {
			t.Fatal(err)
		}
		if !model.Platform(p).IsForge() {
			if got != nil {
				t.Errorf("platform %d (not a forge), user %d: the SQL twin derives %s, want no id (NULL)", p, n, *got)
			}
			refused++
			continue
		}
		want := platformUUIDInternal(byte(p), n)
		if got == nil || *got != want.String() {
			t.Errorf("platform %d, user %d: the SQL twin derives %v, platformUUIDInternal %s", p, n, got, want)
			continue
		}
		if want[15] == layoutBPrimeMarker {
			bPrime++
		}
		ids = append(ids, *got)
		compared++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	srctest.MinCount(t, "derivations compared", compared+refused, len(numbers))
	srctest.MinCount(t, "platforms that are not a forge refused", refused, 2*(11+80))
	srctest.MinCount(t, "layout B' derivations compared", bPrime, 200)

	// The reading, over every derived id above and ids that only look
	// derived: random ones, a wrong marker, a non-zero byte 9.
	for i := 0; i < 200; i++ {
		ids = append(ids, uuid.New().String())
	}
	ids = append(ids, "01000000-0100-0000-0000-000000000002", "01000000-0100-0000-0001-000000000000",
		"01000000-0100-0000-0000-010000000000", "c6000000-0100-0000-0000-000000000001")
	rows, err = store.pool.Query(ctx, `SELECT contributors.cntrb_id::text, `+contributorRowIDIsDerivedSQL+`, `+contributorRowIDForgeSQL+`
		FROM unnest($1::uuid[]) AS contributors(cntrb_id)`, ids)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	read, derived := 0, 0
	for rows.Next() {
		var id string
		var isDerived bool
		var forge int
		if err := rows.Scan(&id, &isDerived, &forge); err != nil {
			t.Fatal(err)
		}
		b := [16]byte(uuid.MustParse(id))
		want := b[9] == 0 && b[10] == 0 && b[11] == 0 && b[12] == 0 && b[13] == 0 && b[14] == 0 && (b[15] == 0 || b[15] == layoutBPrimeMarker)
		if isDerived != want {
			t.Errorf("%s: the SQL reading says derived=%v, the bytes say %v", id, isDerived, want)
		}
		if forge != int(b[0]) {
			t.Errorf("%s: the SQL reading gives byte 0 = %d, the bytes %d", id, forge, b[0])
		}
		if isDerived {
			derived++
		}
		read++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	srctest.MinCount(t, "ids read", read, len(ids))
	srctest.MinCount(t, "derived ids read", derived, compared)
}
