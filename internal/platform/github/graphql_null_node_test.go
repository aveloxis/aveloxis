// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"encoding/json"
	"regexp"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// GitHub answers a connection's node it will not show as null
// (`"nodes":[null,{...}]`). Decoded into a slice of structs, the null became
// a ZERO struct, and the mappers stored it: production held 43 pull request
// reviews with platform id 0, no node id, state, body, author or time, all
// from the PR batch (measured 2026-12-16, on an instance of about 186,000
// repositories after about eight months of collection). With the unique key on
// (pull_request_id, platform_review_id), a second such node on one pull
// request overwrote the first. A null node is dropped at the decode
// (0.29.334).
func TestANullConnectionNodeIsDroppedNotDecodedAsZero(t *testing.T) {
	var reviews prBatchReviews
	if err := json.Unmarshal([]byte(`{"nodes":[null,{"databaseId":5,"state":"APPROVED"},null]}`), &reviews); err != nil {
		t.Fatal(err)
	}
	if len(reviews.Nodes) != 1 || reviews.Nodes[0].DatabaseID != 5 {
		t.Fatalf("nodes = %+v; want the one real review, the nulls dropped", reviews.Nodes)
	}

	for name, body := range map[string]string{"null list": `{"nodes":null}`, "empty list": `{"nodes":[]}`, "absent": `{}`} {
		var r prBatchReviews
		if err := json.Unmarshal([]byte(body), &r); err != nil || len(r.Nodes) != 0 {
			t.Errorf("%s: %+v, %v", name, r.Nodes, err)
		}
	}
	var bad prBatchReviews
	if err := json.Unmarshal([]byte(`{"nodes":[{"databaseId":"not a number"}]}`), &bad); err == nil {
		t.Error("a malformed node decoded without an error")
	}
}

// End to end through the PR mapper: a pull request whose reviews hold a null
// node stages only the real review.
func TestPRWithANullReviewNodeStagesNoZeroReview(t *testing.T) {
	var n prBatchPRNode
	raw := `{"databaseId":9,"number":4,"reviews":{"nodes":[null,{"databaseId":77,"state":"COMMENTED"}]},"comments":{"nodes":[null]},"labels":{"nodes":[null]}}`
	if err := json.Unmarshal([]byte(raw), &n); err != nil {
		t.Fatal(err)
	}
	staged := mapPRNodeToStagedPR(&n, 4)
	if len(staged.Reviews) != 1 || staged.Reviews[0].PlatformReviewID != 77 {
		t.Errorf("reviews staged: %+v", staged.Reviews)
	}
	if len(staged.Comments) != 0 || len(staged.Labels) != 0 {
		t.Errorf("a null comment or label node was staged: %d comments, %d labels", len(staged.Comments), len(staged.Labels))
	}
}

// The class: every `nodes` list of the GitHub client's GraphQL decoders is a
// nodes[T]. Counts the declarations it examined.
func TestEveryGraphQLNodeListDropsNulls(t *testing.T) {
	code := srctest.StripGoComments(srctest.PackageSource(t, "internal/platform/github", 10))
	if regexp.MustCompile(`Nodes\s+\[\]`).MatchString(code) {
		t.Error("a plain `Nodes []T` is declared: a null node decodes as a zero value; use nodes[T]")
	}
	if typed := len(regexp.MustCompile(`Nodes\s+nodes\[`).FindAllString(code, -1)); typed != 14 {
		t.Errorf("%d nodes[T] declarations, the reviewed count is 14", typed)
	}
}
