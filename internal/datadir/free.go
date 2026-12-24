package datadir

import (
	"fmt"
	"syscall"
)

// Space is what an unprivileged process may still use of a volume: the bytes and the inodes it may
// write and make. Inodes is 0 on a file system that counts none.
type Space struct {
	Bytes              int64
	Inodes, FreeInodes uint64
}

// SpaceOf is the space of the volume that holds directory.
func SpaceOf(directory string) (Space, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(directory, &stat); err != nil {
		return Space{}, fmt.Errorf("the free space of the volume of %s: %w", directory, err)
	}
	return Space{
		Bytes:  int64(stat.Bavail * uint64(stat.Bsize)), //nolint:gosec // G115: a volume's bytes fit int64
		Inodes: stat.Files, FreeInodes: stat.Ffree,
	}, nil
}

// FreeBytes is what an unprivileged process may still write on the volume that holds directory.
func FreeBytes(directory string) (int64, error) {
	space, err := SpaceOf(directory)
	return space.Bytes, err
}
