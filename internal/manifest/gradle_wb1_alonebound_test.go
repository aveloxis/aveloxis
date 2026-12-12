// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"strings"
	"testing"
)

// Past the work bound, a file read alone is not read either (the alone
// evaluation's over was not looked at: a partial read).
func TestAFileReadAloneIsNotReadPastTheWorkBound(t *testing.T) {
	err := readGradleBuildAloneForTest(t, "dependencies {\n implementation 'g:x:1.0'\n}\n"+strings.Repeat("ext.w = '2'\n", 400), 200)
	if err == nil {
		t.Errorf("past the bound, the alone read gave rows and no failure")
	}
}

// readGradleBuildAloneForTest reads content alone under a lowered work
// bound and returns the failure, nil when it read.
func readGradleBuildAloneForTest(t *testing.T, content string, limit int) error {
	t.Helper()
	was := gradleEvalWorkLimit
	gradleEvalWorkLimit = limit
	t.Cleanup(func() { gradleEvalWorkLimit = was })
	_, err := readGradleBuildAlone(content, false)
	if err != nil && !errors.Is(err, errGradleBuildTooCostly) {
		t.Errorf("failure %v; want errGradleBuildTooCostly", err)
	}
	return err
}
