// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"syscall"
	"testing"
	"unsafe"
)

// gradleKernelPath opens p as open(2) resolves it and asks the kernel what
// it opened (fcntl F_GETPATH, 50 in xnu's sys/fcntl.h).
func gradleKernelPath(t *testing.T, p string) (string, error) {
	t.Helper()
	fd, err := syscall.Open(p, syscall.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer syscall.Close(fd)
	var buf [1024]byte
	if _, _, e := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), 50, uintptr(unsafe.Pointer(&buf[0]))); e != 0 {
		return "", e
	}
	n := 0
	for n < len(buf) && buf[n] != 0 {
		n++
	}
	return string(buf[:n]), nil
}
