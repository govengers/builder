package serverconntest

import "golang.org/x/sys/unix"

const (
	idleOption       = unix.TCP_KEEPIDLE
	unansweredOption = unix.TCP_USER_TIMEOUT
	unansweredValue  = 10_000 // milliseconds
)
