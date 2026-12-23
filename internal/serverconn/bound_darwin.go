package serverconn

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// bound sets how long bytes are sent again before the connection is dropped, the nearest macOS has
// to Linux's bound of unacknowledged bytes: keepalive says nothing while any are.
func bound(_, _ string, raw syscall.RawConn) error {
	return set(raw, unix.TCP_RXT_CONNDROPTIME, int(unanswered.Seconds()))
}
