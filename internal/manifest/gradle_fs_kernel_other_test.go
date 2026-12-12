// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

//go:build !darwin && !linux

package manifest

import "testing"

// gradleKernelPath has no oracle here.
func gradleKernelPath(t *testing.T, p string) (string, error) {
	t.Skip("the kernel oracle runs only on darwin and linux")
	return "", nil
}
