//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package git

import (
	"errors"

	"golang.org/x/sys/unix"
)

// waitForLeaderExit blocks until the process pid has exited, without reaping it: as a zombie it
// keeps its id, so the id of its process group cannot be reused before Wait reaps it. kqueue
// reports the exit (NOTE_EXIT) and leaves the reaping to Wait; these systems have no waitid
// with WNOWAIT in golang.org/x/sys.
func waitForLeaderExit(pid int) error {
	queue, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(queue) }() // a descriptor of our own; nothing to flush
	change := unix.Kevent_t{}
	unix.SetKevent(&change, pid, unix.EVFILT_PROC, unix.EV_ADD|unix.EV_ONESHOT)
	change.Fflags = unix.NOTE_EXIT
	events := make([]unix.Kevent_t, 1)
	for {
		_, err := unix.Kevent(queue, []unix.Kevent_t{change}, events, nil)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ESRCH):
			return nil // it exited before the registration; nobody reaped it, Wait does
		default:
			return err
		}
	}
}
