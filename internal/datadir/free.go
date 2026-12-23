package datadir

import (
	"fmt"
	"syscall"
)

// FreeBytes is what an unprivileged process may still write on the volume that holds directory.
func FreeBytes(directory string) (int64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(directory, &stat); err != nil {
		return 0, fmt.Errorf("the free space of the volume of %s: %w", directory, err)
	}
	return int64(stat.Bavail * uint64(stat.Bsize)), nil //nolint:gosec // G115: a volume's bytes fit int64
}
