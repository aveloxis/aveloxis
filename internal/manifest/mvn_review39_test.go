// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 39's cases, with Maven 3.10.0's answers, are the corpus source
// r9-39 (TestTheMavenReaderAnswersTheCorpusAsMavenDid). Since review 41 a
// build that names a settings file is not read, so most of them are
// withheld there (whySettingsFile).

// Review 39, F8: each text of a signature has its length before it: -Dab=c
// and -Da=bc are two contexts (one name and value, the other another,
// joined alike).
func TestASignatureHoldsTheLengthOfEachText(t *testing.T) {
	onABC := hProfiles(hProfile("p", "<property><name>a</name><value>bc</value></property>", hProps("v", "2.0")))
	files := r37Pair(false, onABC, map[string]string{".mvn/maven.config": "-Dab=c\n"}, map[string]string{".mvn/maven.config": "-Da=bc\n"})
	withZ := r37Pair(true, onABC, map[string]string{".mvn/maven.config": "-Dab=c\n"}, map[string]string{".mvn/maven.config": "-Da=bc\n"})
	r29Check(t, []r29Case{
		{"m1", files, "m1/pom.xml", "g:d1=1.0|"},
		{"m2", files, "m2/pom.xml", "g:d2=2.0|"},
		{"z", withZ, "z/pom.xml", "g:dz=|" + model.VersionReasonProfileNotDetermined},
	})
}
