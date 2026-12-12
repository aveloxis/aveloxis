// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"encoding/json"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// TestPRMetaOwnerReferenceCarriesTheOwnersNumber: the head and base meta
// rows of a pull request and its head and base repo rows name ONE owner
// each, and the GraphQL query fetches that owner's databaseId with the
// repository. The meta reference was built from the owner's name alone
// (the part of nameWithOwner before the slash), so the resolver took it as
// a login with no number and gave it to whichever row held that login,
// while the repo row of the same pull request went by the number: after a
// login changed hands the two rows of one pull request named two
// contributors. Both references are the same now, number included.
func TestPRMetaOwnerReferenceCarriesTheOwnersNumber(t *testing.T) {
	const node = `{
		"number": 7, "headRefName": "feature", "headRefOid": "aaa",
		"baseRefName": "main", "baseRefOid": "bbb",
		"headRepository": {"databaseId": 900, "id": "R_head", "nameWithOwner": "forker/proj", "name": "proj",
			"owner": {"__typename": "User", "id": "U_forker", "login": "forker", "databaseId": 4242}},
		"baseRepository": {"databaseId": 901, "id": "R_base", "nameWithOwner": "upstream/proj", "name": "proj",
			"owner": {"__typename": "Organization", "id": "O_upstream", "login": "upstream", "databaseId": 77}}
	}`
	var n prBatchPRNode
	if err := json.Unmarshal([]byte(node), &n); err != nil {
		t.Fatal(err)
	}
	staged := mapPRNodeToStagedPR(&n, 7)
	if staged.MetaHead == nil || staged.MetaBase == nil || staged.RepoHead == nil || staged.RepoBase == nil {
		t.Fatalf("meta or repo rows missing: %+v", staged)
	}
	for _, c := range []struct {
		side      string
		meta      model.UserRef
		repo      model.UserRef
		wantID    int64
		wantLogin string
		wantType  string
	}{
		{"head", staged.MetaHead.AuthorRef, staged.RepoHead.OwnerRef, 4242, "forker", "User"},
		{"base", staged.MetaBase.AuthorRef, staged.RepoBase.OwnerRef, 77, "upstream", "Organization"},
	} {
		if c.meta.PlatformID != c.wantID || c.meta.Login != c.wantLogin {
			t.Errorf("%s meta owner reference = (id %d, login %q), want (id %d, login %q): the number the query fetched was dropped",
				c.side, c.meta.PlatformID, c.meta.Login, c.wantID, c.wantLogin)
		}
		if c.meta != c.repo {
			t.Errorf("%s: the meta row and the repo row of one pull request name their owner differently:\n meta %+v\n repo %+v", c.side, c.meta, c.repo)
		}
		if c.repo.Type != c.wantType {
			t.Errorf("%s repo owner type = %q, want %q", c.side, c.repo.Type, c.wantType)
		}
	}
	if staged.MetaHead.Label != "forker:feature" || staged.MetaBase.Label != "upstream:main" {
		t.Errorf("labels = %q, %q; want forker:feature, upstream:main", staged.MetaHead.Label, staged.MetaBase.Label)
	}
}

// TestPRMetaOwnerReferenceWithNoOwnerObjectStaysAName: a repository node
// that came back with no owner object (the query selects it, GitHub may
// still send null) leaves the name from nameWithOwner as the reference,
// with no number: nothing is invented for it.
func TestPRMetaOwnerReferenceWithNoOwnerObjectStaysAName(t *testing.T) {
	const node = `{
		"number": 8, "headRefName": "feature", "headRefOid": "aaa",
		"headRepository": {"databaseId": 900, "id": "R_head", "nameWithOwner": "forker/proj", "name": "proj"}
	}`
	var n prBatchPRNode
	if err := json.Unmarshal([]byte(node), &n); err != nil {
		t.Fatal(err)
	}
	staged := mapPRNodeToStagedPR(&n, 8)
	if staged.MetaHead == nil {
		t.Fatal("no head meta")
	}
	if got, want := staged.MetaHead.AuthorRef, (model.UserRef{Login: "forker"}); got != want {
		t.Errorf("head meta owner reference = %+v, want %+v", got, want)
	}
	if staged.RepoHead == nil || staged.RepoHead.OwnerRef != (model.UserRef{}) {
		t.Errorf("head repo owner reference = %+v, want none", staged.RepoHead)
	}
}

// TestPRMetaOwnerReferenceOfAnOwnerNamedOtherwiseStaysAName: the number is
// taken only for the owner the label names. An owner object whose login is
// not the name in nameWithOwner is not that owner's number to give.
func TestPRMetaOwnerReferenceOfAnOwnerNamedOtherwiseStaysAName(t *testing.T) {
	const node = `{
		"number": 9, "headRefName": "feature", "headRefOid": "aaa",
		"headRepository": {"databaseId": 900, "id": "R_head", "nameWithOwner": "forker/proj", "name": "proj",
			"owner": {"__typename": "User", "id": "U_other", "login": "somebody-else", "databaseId": 5}}
	}`
	var n prBatchPRNode
	if err := json.Unmarshal([]byte(node), &n); err != nil {
		t.Fatal(err)
	}
	staged := mapPRNodeToStagedPR(&n, 9)
	if got, want := staged.MetaHead.AuthorRef, (model.UserRef{Login: "forker"}); got != want {
		t.Errorf("head meta owner reference = %+v, want %+v", got, want)
	}
}
