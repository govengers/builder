//go:build linux

package runner

import (
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// The command's pid can be given to a later process of the job once the command was reaped;
// the command's status is the one of its own end, never of a later process with its pid.
func TestTheCommandsStatusIsTakenOnceAtItsOwnEnd(t *testing.T) {
	t.Parallel()
	const commandPID = 41
	exitedWith := func(code uint32) syscall.WaitStatus { return syscall.WaitStatus(code << 8) }
	ends := []struct {
		pid    int
		status syscall.WaitStatus
	}{{7, exitedWith(0)}, {commandPID, exitedWith(3)}, {commandPID, exitedWith(0)}, {9, syscall.WaitStatus(syscall.SIGKILL)}}
	wait := func() (int, syscall.WaitStatus, error) {
		if len(ends) == 0 {
			return 0, 0, nil
		}
		next := ends[0]
		ends = ends[1:]
		return next.pid, next.status, nil
	}
	collected := reapAll(commandPID, wait)
	require.True(t, collected.commandEnded)
	require.Equal(t, 3, collected.commandStatus.ExitStatus())
	require.Equal(t, 4, collected.count)
}

func TestAContinuedChildIsNoEnd(t *testing.T) {
	t.Parallel()
	ends := []syscall.WaitStatus{0xffff} // WIFCONTINUED
	wait := func() (int, syscall.WaitStatus, error) {
		if len(ends) == 0 {
			return 0, 0, syscall.ECHILD
		}
		next := ends[0]
		ends = ends[1:]
		return 41, next, nil
	}
	collected := reapAll(41, wait)
	require.False(t, collected.commandEnded)
	require.Zero(t, collected.count)
}
