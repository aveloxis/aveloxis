// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package model

import "testing"

// 0.30.4 (summary/43 §20 item 6): a dependency on a module of the
// repository's own Maven build is resolved by Maven from the reactor, never
// from a package repository. Its row keeps what the manifest declares, and
// its status says why it has no libyear.

func TestBuiltInRepositoryStatusHasAWordingOfItsOwn(t *testing.T) {
	w := LibyearStatusWording(LibyearBuiltInRepository)
	if w == "" {
		t.Fatal("built_in_repository has no wording: a surface would show nothing where the libyear would be")
	}
	for _, other := range []string{LibyearNoVersion, LibyearNoReleaseDate, LibyearNotOnRegistry,
		LibyearCannotBeAsked, LibyearLookupFailed, LibyearNoTimeline} {
		if LibyearStatusWording(other) == w {
			t.Errorf("built_in_repository shares its wording %q with %s", w, other)
		}
	}
}

// Its libyear is not an unknown: nothing upstream could be measured, as for
// an ecosystem with no timeline. The other statuses keep their answers.
func TestBuiltInRepositoryIsNotAnUnknown(t *testing.T) {
	if LibyearIsUnknown(false, LibyearBuiltInRepository) {
		t.Error("a module of the repository's own build is counted as an unknown libyear")
	}
	if !LibyearIsUnknown(false, LibyearNotOnRegistry) || !LibyearIsUnknown(false, LibyearLookupFailed) ||
		!LibyearIsUnknown(false, "") || LibyearIsUnknown(false, LibyearNoTimeline) {
		t.Error("the other statuses' answers changed")
	}
}

func TestBuiltByTheRepository(t *testing.T) {
	module := LibyearDep{Name: "org.example:a", Version: "1.0-SNAPSHOT", Manager: "maven", ReactorVersion: "1.0-SNAPSHOT"}
	for _, c := range []struct {
		name string
		dep  func(LibyearDep) LibyearDep
		want bool
	}{
		{"the reader matched the module at the row's version", func(d LibyearDep) LibyearDep { return d }, true},
		{"no module matched", func(d LibyearDep) LibyearDep { d.ReactorVersion = ""; return d }, false},
		// A lockfile or the version hygiene changed the version after the
		// reader matched it: not the module's version any more.
		{"the version changed after the match", func(d LibyearDep) LibyearDep { d.Version = "1.1"; return d }, false},
		{"the version was taken away after the match", func(d LibyearDep) LibyearDep { d.Version = ""; return d }, false},
		{"a version withheld with a reason", func(d LibyearDep) LibyearDep { d.VersionReason = VersionReasonValueNotRead; return d }, false},
		{"another ecosystem", func(d LibyearDep) LibyearDep { d.Manager = "npm"; return d }, false},
	} {
		if got := c.dep(module).BuiltByTheRepository(); got != c.want {
			t.Errorf("%s: BuiltByTheRepository = %v, want %v", c.name, got, c.want)
		}
	}
}
