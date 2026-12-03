//go:build linux

package process

import (
	"errors"

	"golang.org/x/sys/unix"
)

// canWatchLeader: Linux has waitid with WNOWAIT.
const canWatchLeader = true

// waitForLeaderExit blocks until the process pid has exited, without reaping it: as a zombie it
// keeps its id, so the id of its process group cannot be reused before Wait reaps it.
func waitForLeaderExit(pid int) error {
	for {
		var information unix.Siginfo
		err := unix.Waitid(unix.P_PID, pid, &information, unix.WEXITED|unix.WNOWAIT, nil)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
