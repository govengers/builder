package serverconn

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// bound sets how long sent bytes may stay unacknowledged: keepalive says nothing while any are.
func bound(_, _ string, raw syscall.RawConn) error {
	return set(raw, unix.TCP_USER_TIMEOUT, int(unanswered.Milliseconds()))
}
