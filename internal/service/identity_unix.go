//go:build unix

package service

import (
	"io/fs"
	"syscall"
)

// identity answers the device and inode of a file, the identity a removal checks (B75).
func identity(information fs.FileInfo) (uint64, uint64, bool) {
	status, isStatus := information.Sys().(*syscall.Stat_t)
	if !isStatus {
		return 0, 0, false
	}
	return deviceOf(status), status.Ino, true
}
