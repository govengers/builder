//go:build !linux

package main

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// freeBytes is the free space of the file system that holds path, as an unprivileged user may
// use it.
func freeBytes(path string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(path, &stat); err != nil {
		return 0, fmt.Errorf("statfs %s: %w", path, err)
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil //nolint:gosec // G115: a file system's free blocks fit int64
}
