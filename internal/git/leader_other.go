//go:build unix && !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package git

import "errors"

// canWatchLeader: no waitid with WNOWAIT and no kqueue here. Only git itself is killed (by
// os.Process, which never signals a reaped process); a helper may outlive git, and WaitDelay
// bounds the wait for its output.
const canWatchLeader = false

func waitForLeaderExit(int) error {
	return errors.ErrUnsupported
}
