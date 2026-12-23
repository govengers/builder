//go:build linux || darwin

package serverconn

import (
	"errors"
	"syscall"

	"golang.org/x/sys/unix"
)

// set sets a TCP option of the socket before it connects.
func set(raw syscall.RawConn, option, value int) error {
	var failed error
	err := raw.Control(func(descriptor uintptr) {
		failed = unix.SetsockoptInt(int(descriptor), unix.IPPROTO_TCP, option, value)
	})
	return errors.Join(err, failed)
}
