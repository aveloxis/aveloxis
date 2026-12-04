// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"strconv"
	"syscall"
	"testing"
)

// gradleKernelPath opens p as open(2) resolves it and asks the kernel what
// it opened (the /proc/self/fd/N link).
func gradleKernelPath(t *testing.T, p string) (string, error) {
	t.Helper()
	fd, err := syscall.Open(p, syscall.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer syscall.Close(fd)
	return os.Readlink("/proc/self/fd/" + strconv.Itoa(fd))
}
