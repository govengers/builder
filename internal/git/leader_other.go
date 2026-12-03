//go:build unix && !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package git

import "errors"

// waitForLeaderExit is not available here: Run kills what is left of the group after Wait.
func waitForLeaderExit(int) error {
	return errors.ErrUnsupported
}
