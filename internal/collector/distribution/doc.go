// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package distribution houses the v0.24.0 DistributionWorker and its
// supporting code: the worker (worker.go) and the scanner that composes its
// five sources (scanner.go).
//
// The readers of a manifest's declared package name were here
// (manifest_parser.go) until 0.30.5. They are in internal/manifest now
// (declared_name.go), their answers unchanged, so that the analysis of a
// clone reads a declared name with the same functions; the scanner calls
// them there.
package distribution
