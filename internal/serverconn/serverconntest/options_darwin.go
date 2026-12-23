package serverconntest

import "golang.org/x/sys/unix"

const (
	idleOption       = unix.TCP_KEEPALIVE
	unansweredOption = unix.TCP_RXT_CONNDROPTIME
	unansweredValue  = 10 // seconds
)
