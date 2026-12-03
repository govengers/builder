//go:build unix && !linux

package service

import "syscall"

func deviceOf(status *syscall.Stat_t) uint64 {
	return uint64(status.Dev) //nolint:gosec // G115: a device number is never negative
}
