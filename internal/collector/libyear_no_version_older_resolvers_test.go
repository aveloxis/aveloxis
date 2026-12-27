// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Packagist, Hex and Hackage have failed a 200 answer that names no version
// since 0.29.156: it is deliberately not the registry's "not found", because
// a changed response shape gives the same body. Their error texts said "not
// found on Packagist" all the same, so the sample on the failures WARN named
// a cause the code had ruled out. The three say what the other resolvers
// say, through the one helper (registryAnswerNamesNoVersion).
func TestAnOlderResolversAnswerThatNamesNoVersionDoesNotSayNotFound(t *testing.T) {
	ctx := context.Background()
	for _, r := range []struct {
		manager string
		base    *string
		resolve func(context.Context, model.LibyearDep) (*model.LibyearRow, error)
		dep     model.LibyearDep
		body    string
	}{
		{"packagist", &packagistRegistryBase, resolvePackagistLibyear,
			model.LibyearDep{Name: "monolog/monolog", Version: "2.0.0", Manager: "packagist"}, `{"packages":{}}`},
		{"hex", &hexRegistryBase, resolveHexLibyear,
			model.LibyearDep{Name: "plug", Version: "1.0.0", Manager: "hex"}, `{"releases":[]}`},
		{"hackage", &hackageRegistryBase, resolveHackageLibyear,
			model.LibyearDep{Name: "aeson", Version: "2.0.0.0", Manager: "hackage"}, `{"normal-version":[]}`},
	} {
		t.Run(r.manager, func(t *testing.T) {
			srv, _ := serveBody(t, http.StatusOK, r.body)
			restore := swapBase(r.base, srv.URL)
			row, err := r.resolve(ctx, r.dep)
			restore()
			if row != nil || err == nil {
				t.Fatalf("a 200 that names no version: row %+v, err %v; want no row and an error", row, err)
			}
			if registryAnsweredNotFound(err) || isCacheableRegistryAnswer(err) {
				t.Errorf("the error %q is the registry's not found or is cached; want a failed lookup that is asked again", err)
			}
			if strings.Contains(strings.ToLower(err.Error()), "not found") {
				t.Errorf("the error says %q; the registry did not answer not found", err)
			}
			if !strings.Contains(err.Error(), "names no version") || !strings.Contains(err.Error(), r.dep.Name) {
				t.Errorf("the error says %q; want the shared text, a body that names no version, with the dependency's name", err)
			}
		})
	}
}
