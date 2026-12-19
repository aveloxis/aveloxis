// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"bytes"
	"encoding/json"
)

// nodes is a GraphQL connection's `nodes` list with its null elements
// dropped at the decode. GitHub answers a node it will not show (a review or
// comment whose author is hidden, an item removed mid-query) as null, and a
// null decoded into a []T is T's ZERO value: the mappers stored it as a row
// with platform id 0 and nothing else. For scale: a production instance of
// about 186,000 repositories that had been collecting for about eight
// months held 43 such pull request reviews in all, across five
// repositories (measured 2026-12-16). Rare, and silent: the unique key on
// the platform id let a second one on the same parent overwrite the first.
//
// Every nodes list of this package's decoders is a nodes[T]
// (TestEveryGraphQLNodeListDropsNulls), so the rule is enforced where the
// response is read and no mapper has to test for a zero node (SR-18). The
// forge's reason for a null rides the response's per-path errors, which the
// client logs once per response. The element type is unchanged, so ranging,
// len and indexing read as before.
type nodes[T any] []T

// UnmarshalJSON decodes each element on its own and keeps the non-null
// ones. A malformed element is an error, as it was.
func (n *nodes[T]) UnmarshalJSON(data []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	out := make([]T, 0, len(raw))
	for _, r := range raw {
		if bytes.Equal(bytes.TrimSpace(r), []byte("null")) {
			continue
		}
		var v T
		if err := json.Unmarshal(r, &v); err != nil {
			return err
		}
		out = append(out, v)
	}
	if len(raw) == 0 {
		out = nil // `[]` and `null` stay the empty list they were
	}
	*n = out
	return nil
}
