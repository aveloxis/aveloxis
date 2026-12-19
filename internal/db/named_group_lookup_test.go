// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// findOrCreateNamedGroup went on to CREATE the group on any lookup error
// (SR-5; 0.29.335). The create is an upsert on (user, name) that answers
// the existing id, so the two paths return the same value and no behaviour
// test can tell them apart; what differs is that a failed lookup is no
// longer followed by a write. Pinned at
// the function: only "no row" reaches the create.
func TestNamedGroupIsCreatedOnlyWhenTheLookupFoundNoRow(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) findOrCreateNamedGroup("))
	// The whole condition, so a widened one (`&& userID < 0`) does not pass.
	guard := strings.Index(body, "if !errors.Is(err, pgx.ErrNoRows) {")
	create := strings.Index(body, "s.CreateUserGroup(")
	if guard < 0 || create < 0 || guard > create {
		t.Errorf("the create is not behind a pgx.ErrNoRows check (guard at %d, create at %d)", guard, create)
	}
}
