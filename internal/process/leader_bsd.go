//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package process

import (
	"errors"

	"golang.org/x/sys/unix"
)

// canWatchLeader: these systems have kqueue's NOTE_EXIT.
const canWatchLeader = true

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
		received, err := unix.Kevent(queue, []unix.Kevent_t{change}, events, nil)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			return exitedOr(err)
		case received == 1 && events[0].Flags&unix.EV_ERROR != 0:
			// A failed registration arrives as an event: Data holds its errno.
			return exitedOr(unix.Errno(events[0].Data)) //nolint:gosec // G115: Data holds a small errno here
		default:
			return nil // NOTE_EXIT
		}
	}
}

// exitedOr answers nil for ESRCH, a process that exited before the registration (nobody reaped
// it, Wait does), and err otherwise.
func exitedOr(err error) error {
	if errors.Is(err, unix.ESRCH) {
		return nil
	}
	return err
}
