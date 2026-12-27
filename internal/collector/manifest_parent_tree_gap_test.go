// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
)

// Why a Maven tree was not read whole is stored as the child sends it
// (repo_dependency_coverage.maven_trees_not_whole). The parent holds it to
// the reasons the reader has, manifest.MavenTreeGapReasons, as it holds a
// declaration's version reason to model.VersionReasons: a text that is not
// one of them is not a result of this program, and the pass is refused.
func TestATreeGapReasonIsOneTheReaderHas(t *testing.T) {
	check := newManifestCheck("/clone")
	gap := func(reason string) *manifestPart {
		return &manifestPart{NotWhole: []model.MavenTreeGap{{Root: "pom.xml", Reason: reason}}}
	}
	reasons := manifest.MavenTreeGapReasons()
	if len(reasons) == 0 {
		t.Fatal("the reader lists no reason: nothing is checked here")
	}
	for _, reason := range reasons {
		if err := check.part(manifestPassDeclarations, gap(reason), newManifestPending(manifestPassDeclarations)); err != nil {
			t.Errorf("the reader's own reason %q is refused: %v", reason, err)
		}
	}
	for _, reason := range []string{
		"made-up",
		// No reason at all: the reader names every tree it reports with one.
		"",
		// One of the reader's, with a character more or in another case.
		reasons[0] + " ",
		strings.ToUpper(reasons[0]),
		// Text of the repository's owner, which the column would then hold.
		"<script>alert(1)</script>",
	} {
		err := check.part(manifestPassDeclarations, gap(reason), newManifestPending(manifestPassDeclarations))
		if err == nil || !strings.Contains(err.Error(), "a reason this program does not have") {
			t.Errorf("a tree gap with the reason %q passed the check (error %v); want it refused as a reason this program does not have", reason, err)
		}
	}
	// A tree with a listed reason and a root outside the clone is still
	// refused for its root.
	out := &manifestPart{NotWhole: []model.MavenTreeGap{{Root: "../pom.xml", Reason: reasons[0]}}}
	if err := check.part(manifestPassDeclarations, out, newManifestPending(manifestPassDeclarations)); err == nil ||
		!strings.Contains(err.Error(), "not a path inside the clone") {
		t.Errorf("a tree whose root is outside the clone: error %v", err)
	}
}
