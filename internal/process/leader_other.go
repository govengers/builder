//go:build unix && !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package process

import "errors"

// canWatchLeader: no waitid with WNOWAIT and no kqueue here. Only the program itself is killed (by
// os.Process, which never signals a reaped process); a helper may outlive the program, and WaitDelay
// bounds the wait for its output.
const canWatchLeader = false

func waitForLeaderExit(int) error {
	return errors.ErrUnsupported
}
