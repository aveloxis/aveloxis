// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The id layouts of summary/77 §3, as bytes. Layout A (a number 0 ..
// 2^32-1) is Augur's and is byte for byte what every release has written;
// layout B' (a number above 2^32-1, or a negative one, which takes the same
// branch) carries the full u64 in bytes 1..8 and the marker 0x01 in byte 15,
// so that it can never be the id of a number of layout A. Before B', the
// eight-byte layout left byte 15 zero, and user k and user k×2^32 had one id
// (the latent collision found 2026-11-29). The expected strings are derived
// by hand from those byte rules, never by running the Go code.

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/google/uuid"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Layout A is unchanged: a golden list over its edges (0, 1, 2^31,
// 2^32-1), the Augur ground truth's vectors, and a GitLab and a second
// GitLab server's byte 0.
func TestLayoutAIsByteIdenticalOverItsWholeRange(t *testing.T) {
	cases := []struct {
		platform int
		userID   int64
		want     string
	}{
		{1, 0, "01000000-0000-0000-0000-000000000000"},
		{1, 1, "01000000-0100-0000-0000-000000000000"},
		{1, 15, "01000000-0f00-0000-0000-000000000000"},
		{1, 2445413, "01002550-6500-0000-0000-000000000000"},
		{1, 1 << 31, "01800000-0000-0000-0000-000000000000"},
		{1, math.MaxUint32, "01ffffff-ff00-0000-0000-000000000000"},
		{2, 1, "02000000-0100-0000-0000-000000000000"},
		{2, 44959372, "0202ae06-8c00-0000-0000-000000000000"},
		{198, 1, "c6000000-0100-0000-0000-000000000000"},
	}
	for _, tc := range cases {
		if got := PlatformUUID(tc.platform, tc.userID).String(); got != tc.want {
			t.Errorf("PlatformUUID(%d, %d) = %s, want %s (layout A is never changed)", tc.platform, tc.userID, got, tc.want)
		}
	}
	// A sample of the range against the byte rule written out here: byte 0
	// the platform, bytes 1..4 the number big-endian, bytes 5..15 zero.
	r := rand.New(rand.NewPCG(77, 3))
	compared := 0
	for i := 0; i < 5000; i++ {
		n := int64(r.Uint32())
		var want [16]byte
		want[0] = 1
		binary.BigEndian.PutUint32(want[1:5], uint32(n))
		if got := [16]byte(PlatformUUID(1, n)); got != want {
			t.Fatalf("PlatformUUID(1, %d) = %x, want %x", n, got, want)
		}
		compared++
	}
	srctest.MinCount(t, "layout A numbers compared", compared, 5000)
}

// Layout B': the full u64 in bytes 1..8, bytes 9..14 zero, byte 15 = 0x01.
func TestLayoutBPrimeMarksByte15(t *testing.T) {
	cases := []struct {
		platform int
		userID   int64
		want     string
	}{
		{1, 1 << 32, "01000000-0100-0000-0000-000000000001"},
		{1, 5 << 32, "01000000-0500-0000-0000-000000000001"},
		{1, 1<<32 + 1, "01000000-0100-0000-0100-000000000001"},
		{1, math.MaxInt64, "017fffff-ffff-ffff-ff00-000000000001"},
		{1, -1, "01ffffff-ffff-ffff-ff00-000000000001"},
		{2, 1 << 40, "02000001-0000-0000-0000-000000000001"},
		{198, 1 << 32, "c6000000-0100-0000-0000-000000000001"},
	}
	for _, tc := range cases {
		if got := PlatformUUID(tc.platform, tc.userID).String(); got != tc.want {
			t.Errorf("PlatformUUID(%d, %d) = %s, want %s (layout B')", tc.platform, tc.userID, got, tc.want)
		}
	}
}

// User k (layout A) and user k×2^32 (layout B') are two people and must have
// two ids. Without the marker byte, B' is B: its high 32 bits land in bytes
// 1..4 and its low 32 bits, bytes 5..8, are zero, so the two were one id.
func TestUserKAndUserKTimes2Pow32HaveTwoIDs(t *testing.T) {
	compared := 0
	for _, p := range []int{1, 2, 198} {
		for _, k := range []int64{1, 2, 7, 255, 1 << 16, 363811124, 1<<31 - 1} {
			a, b := PlatformUUID(p, k), PlatformUUID(p, k<<32)
			if a == b {
				t.Errorf("platform %d: user %d and user %d (= %d×2^32) have one id %s", p, k, k<<32, k, a)
			}
			compared++
		}
	}
	srctest.MinCount(t, "(k, k×2^32) pairs compared", compared, 21)
}

// The three byte-15 values never meet: an A id has byte 15 = 0, a B' id
// byte 15 = 1, so no number of one layout has the id of a number of the
// other, on any platform byte.
func TestNoLayoutAIDIsALayoutBPrimeID(t *testing.T) {
	r := rand.New(rand.NewPCG(77, 4))
	for i := 0; i < 5000; i++ {
		p := 1 + r.IntN(255)
		a := [16]byte(PlatformUUID(p, int64(r.Uint32())))
		big := int64(r.Uint64())
		if big >= 0 && big <= math.MaxUint32 {
			big += math.MaxUint32 + 1
		}
		b := [16]byte(PlatformUUID(p, big))
		if a[15] != 0 || b[15] != 1 {
			t.Fatalf("platform %d: A id %s has byte 15 %#x, B' id %s (user %d) has %#x; want 0 and 1",
				p, uuid.UUID(a), a[15], uuid.UUID(b), big, b[15])
		}
	}
}
