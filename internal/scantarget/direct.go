// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scantarget

import (
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
	"github.com/aveloxis/aveloxis/internal/versionuse"
)

// ownNames answers whether a dependency names one of the repository's own
// packages. names is the repository's own-name list (the store's
// GetRepoSelfPackageNames): bare names in lower case, with no ecosystem,
// because one of its sources is the repository's own name, which has none.
//
// A dependency is compared with that list by PACKAGE KEY, under the
// dependency's own ecosystem: the name half of pkgid.Key (pkgid.KeyName),
// the one function that says when two names are one package. So the check
// folds what the key folds and nothing else: case and surrounding space in
// every ecosystem, and "_" and "." as "-" in PyPI only. A "." is part of an
// npm, Maven, NuGet or CRAN name, and is kept there. Every spelling of one
// package key gets the same answer, which is what lets the key of a
// dependency that was left out stand for the purl of any finding it had
// (Set.SelfExcludedKeys).
//
// The own names are folded once per ecosystem, the first time a dependency
// of that ecosystem is asked about.
type ownNames struct {
	names map[string]bool
	// byEcosystem holds, per folded ecosystem (pkgid.FoldEcosystem), the
	// key name of each own name read as a name of that ecosystem.
	byEcosystem map[string]map[string]bool
}

func newOwnNames(names map[string]bool) *ownNames {
	return &ownNames{names: names, byEcosystem: map[string]map[string]bool{}}
}

// has reports whether the dependency names one of the repository's own
// packages.
func (o *ownNames) has(ecosystem, name string) bool {
	eco := pkgid.FoldEcosystem(ecosystem)
	own, folded := o.byEcosystem[eco]
	if !folded {
		own = make(map[string]bool, len(o.names))
		for n := range o.names {
			// A name that is blank once trimmed names nothing, and must
			// not make an unnamed dependency the repository's own.
			if k := pkgid.KeyName(eco, n); k != "" {
				own[k] = true
			}
		}
		o.byEcosystem[eco] = own
	}
	// A dependency with a blank name matches nothing: no blank key is kept
	// above.
	key := pkgid.KeyName(eco, name)
	// The second arm is the own-name list's variant, not a rule of any
	// ecosystem: a dependency whose name with "_" written as "-" is an own
	// name is the repository's own too. The store adds the same variant of
	// the repository's name to the list, and this is its other half (a
	// repository named "my-lib" whose package is "my_lib"). It is applied
	// to the key name, so it too answers alike for every spelling of one
	// key, and it adds nothing in PyPI, whose key has no "_".
	return own[key] || own[strings.ReplaceAll(key, "_", "-")]
}

// IsSelfDependency reports whether a dependency of the given ecosystem (a
// package manager or a lockfile's ecosystem, as the row spells it) names one
// of the repository's own packages. selfSet is the own-name list, as the
// store gives it. Build asks through one ownNames for all of a repository's
// dependencies; this is the same question asked once.
func IsSelfDependency(ecosystem, name string, selfSet map[string]bool) bool {
	return newOwnNames(selfSet).has(ecosystem, name)
}

// githubActions is the package manager a workflow's `uses:` reference is
// stored under, and osvGitHubActions the ecosystem OSV files its advisories
// under. OSV's GitHub Actions advisories carry no purl and its API has no
// version semantics for them, so such a target is queried by name and
// ecosystem, and the ref is evaluated on this side.
const (
	githubActions    = "githubactions"
	osvGitHubActions = "GitHub Actions"
)

// DirectTargets computes the purl or purls to scan for one declared
// dependency: one per version in use (versionuse.Of, which owns the order of
// evidence). locked maps pkgid.MatchKey(ecosystem, name) to the distinct
// versions the repository's lockfiles resolved. A dependency with no purl has
// no target.
func DirectTargets(dep model.VulnScanDep, locked map[string][]string) []model.VulnScanTarget {
	if dep.Purl == "" {
		return nil
	}
	// v0.27.46 (summary/19 P3): direct targets carry the dep's scope
	// so findings' dependency_scope works for direct deps too.
	// StoredScope keeps the '' = runtime column convention.
	scope := model.StoredScope(dep.Type)
	uses := versionuse.Of(dep, locked)
	targets := make([]model.VulnScanTarget, 0, len(uses))
	for _, u := range uses {
		tgt := model.VulnScanTarget{
			Purl: dep.Purl, Dep: dep,
			Requirement: dep.Requirement,
			Resolution:  u.Resolution,
			Kind:        model.DependencyKindDirect,
			Scope:       scope,
		}
		if u.FromLockfile {
			tgt.Purl = pkgid.WithVersion(dep.Purl, u.Version)
		}
		if dep.PackageManager == githubActions {
			tgt.OSVQueryName = dep.Name
			tgt.OSVQueryEcosystem = osvGitHubActions
		}
		targets = append(targets, tgt)
	}
	return targets
}

// MergeDirectTarget inserts a direct scan target, folding scope on
// purl collision: the SAME name@version can be declared in BOTH a
// runtime and a non-runtime section (the local-canary catch, 2026-07-21:
// pipenv declares setuptools 67 in [build-system].requires AND
// [project].dependencies — the build-scoped row iterated first, won
// the dedup, and re-stamped a previously-runtime finding as build,
// dropping it from the headline and the digest). A purl reachable
// from any runtime declaration is runtime exposure (empty — the stored
// convention), mirroring the lockfile fold's any-runtime-wins rule.
func MergeDirectTarget(m map[string]model.VulnScanTarget, purls []string, tgt model.VulnScanTarget) []string {
	if existing, dup := m[tgt.Purl]; dup {
		// v0.27.51: the fold speaks the contract (IsRuntimeScope),
		// not literal values — runtime now stores as the word, and
		// legacy '' must fold identically.
		if !model.IsRuntimeScope(existing.Scope) && model.IsRuntimeScope(tgt.Scope) {
			existing.Scope = tgt.Scope
			m[tgt.Purl] = existing
		}
		return purls
	}
	m[tgt.Purl] = tgt
	return append(purls, tgt.Purl)
}
