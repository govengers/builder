//go:build !linux && !darwin

package serverconn

import "syscall"

// bound leaves unacknowledged bytes to the system, which has no bound to set.
func bound(_, _ string, _ syscall.RawConn) error { return nil }
