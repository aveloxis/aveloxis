// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"strings"
)

// gradleCostWalkFamilies are the included-build walk's shapes (the
// whole-branch review of 0.29.315 to 0.29.327, round 9, C9-1;
// WB/r9-C/gen/walk.py), judged by TestGradleHostileFamiliesScaleLinearly:
// includeBuild('inc') with a large tree under it and nothing that marks.
// The walk for a nested script plugin must never refuse the build: on
// 0.29.327 a 900-deep chain refused the whole root build after 17 s, 30,000
// directories under a 30-deep chain after 9 s, and 250,000 .java files
// after 1.7 s, where 0.29.326 read each in milliseconds. Each family must
// read (mustRead), at a count of directories and files (reps) that keeps
// the guard fast:
//
//   - the chain: its evaluation's work must stay linear in the depth (on
//     0.29.327 it grew 24 times from 40 to 160 deep: every directory was
//     priced its steps from the included directory). Its time is not
//     judged: opening a directory through os.Root takes a step for every
//     name of its path, so any walk of a chain takes time in the square of
//     its depth, charged or not;
//   - the fan-out under a 30-deep chain and the .java files: linear on
//     0.29.327 too, but priced about nine times what they cost, so the
//     full shapes ran past the work bound. They are read here at a work
//     bound scaled with them (limit: gradleEvalWorkMax times the family's
//     smaller count over the count that was refused), so a walk charged to
//     the evaluation's bound at 0.29.327's price refuses them as it refused
//     the full shapes.
//
// RED on 0.29.327 (all three), by design; the round's fix of the walk (its
// own budget, never the evaluation's bound) makes them green.
func gradleCostWalkFamilies() []costFamily {
	const rootBuild = "dependencies { implementation 'g:r:1.0' }\n"
	inc := func(more map[string]string) map[string]string {
		return costWith(more, "settings.gradle", "includeBuild('inc')\n", "build.gradle", rootBuild)
	}
	const (
		fanDirs   = 250 // directories of the fan-out's smaller read (WB/r9-C: 30,000)
		javaPkgs  = 10  // packages of 100 .java files at the smaller read (WB/r9-C: 2,500)
		chainDeep = 40  // directories of the chain's smaller read (WB/r9-C: 900)
	)
	return []costFamily{
		{name: "r9w-chain", read: "build.gradle", reps: chainDeep, mustRead: true,
			untimed: "os.Root opens a directory a name at a time: a walk of a chain takes the square of its depth",
			files: func(n int) map[string]string {
				return inc(map[string]string{"inc/" + strings.Repeat("c/", n) + "f": ""})
			}},
		{name: "r9w-deepfan", read: "build.gradle", reps: fanDirs, mustRead: true,
			limit: gradleEvalWorkMax / 30000 * fanDirs,
			files: func(n int) map[string]string {
				m := map[string]string{}
				base := "inc/" + strings.Repeat("c/", 30)
				for i := range n {
					m[fmt.Sprintf("%sd%d/f", base, i)] = ""
				}
				return inc(m)
			}},
		{name: "r9w-java", read: "build.gradle", reps: javaPkgs, mustRead: true,
			limit: gradleEvalWorkMax / 2500 * javaPkgs,
			files: func(n int) map[string]string {
				m := map[string]string{
					"settings.gradle":     "rootProject.name='app'\nincludeBuild('lib')\n",
					"build.gradle":        rootBuild,
					"lib/settings.gradle": "rootProject.name='lib'\n",
					"lib/build.gradle":    "plugins { id 'java' }\n",
				}
				for p := range n {
					for i := range 100 {
						m[fmt.Sprintf("lib/src/main/java/org/example/p%d/q/F%d.java", p, i)] = ""
					}
				}
				return m
			}},
	}
}
