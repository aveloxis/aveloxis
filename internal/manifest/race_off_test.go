// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

//go:build !race

package manifest

// raceEnabled: the race detector is off.
const raceEnabled = false

// How many random trees each reference test compares, and how many random
// Gemfile lines the line differential reads (race_on_test.go has the
// smaller counts used under the detector).
const (
	oraclePomTrees    = 500
	oracleGradleTrees = 1200
	refGradleTrees    = 600
	gemLineCases      = 400000
)

// pomHostileSize is the length of a hostile shape given to a reader of a
// pom's or a .NET file's text: twice the most a build file may hold
// (MaxBuildFileBytes). This run is where the time for it is judged
// (pomHostileDeadline, pom_xml_text_test.go).
const pomHostileSize = 16 << 20
