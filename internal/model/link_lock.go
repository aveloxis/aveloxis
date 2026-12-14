// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package model

import "context"

// LinkLock is a held repository link lock (B5, 2026-12-02): every link of a
// repository holds one from before its first read of the findings to after
// its last write, so two links of one repository run one after the other.
//
// The lock is a database session's, and the link's statements run on other
// sessions, so the lock can be lost while the link goes on (the session is
// terminated, times out idle, or its socket breaks). Confirm says whether
// the lock's own session still holds it: nil only when it does; an error
// when it does not or when that cannot be read (a failed read is not "held",
// SR-5). Release ends it; it may be called more than once.
type LinkLock interface {
	Confirm(ctx context.Context) error
	Release()
}
