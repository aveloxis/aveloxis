// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// A finding's row carries the inventory's lookup status of its package
// only for a direct dependency, matched by the key of its purl.
func TestLibyearStatusForARow(t *testing.T) {
	statuses := map[string]string{pkgid.Key("pypi", "flask-sqlalchemy"): "not_on_registry"}
	row := func(kind, purl string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{DependencyKind: kind, PackagePurl: purl}
	}
	for _, c := range []struct {
		name string
		v    *model.VulnerabilityRow
		want string
	}{
		{"a direct dependency", row("direct", "pkg:pypi/flask-sqlalchemy@3.0.0"), "not_on_registry"},
		{"another spelling of the same PyPI name", row("direct", "pkg:pypi/Flask_SQLAlchemy@3.0.0"), "not_on_registry"},
		{"a versionless purl", row("direct", "pkg:pypi/flask-sqlalchemy"), "not_on_registry"},
		{"a transitive package has no lookup", row("transitive", "pkg:pypi/flask-sqlalchemy@3.0.0"), ""},
		{"the repository's own package", row("self", "pkg:pypi/flask-sqlalchemy"), ""},
		{"a package the inventory has no agreed status for", row("direct", "pkg:pypi/other@1.0.0"), ""},
		{"a purl that cannot be keyed", row("direct", "not a purl"), ""},
	} {
		if got := libyearStatusFor(c.v, statuses); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	// With the inventory unread (nil) nothing is claimed.
	if got := libyearStatusFor(row("direct", "pkg:pypi/flask-sqlalchemy@3.0.0"), nil); got != "" {
		t.Errorf("with no statuses read: %q", got)
	}
}
