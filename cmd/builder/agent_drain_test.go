package main

import (
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The first SIGUSR1 drains, every further one does nothing and is said. Not parallel: the signal is
// the whole process's.
func TestSIGUSR1DrainsAndAFurtherOneDoesNothing(t *testing.T) {
	said := make(chan bool, 8)
	ctx, drain, ended := drainOnSignal(t.Context(), func(repeated bool) { said <- repeated })
	defer ended()
	send := func(want bool) {
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGUSR1))
		select {
		case repeated := <-said:
			require.Equal(t, want, repeated)
		case <-time.After(5 * time.Second):
			t.Fatal("the signal was not said")
		}
	}

	send(false)
	select {
	case <-drain:
	default:
		t.Fatal("no drain")
	}
	send(true)
	send(true)
	require.NoError(t, ctx.Err(), "no further signal ends the agent")
}

func TestOnlyACompletedDrainExitsZero(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 0, agentExitCode(true, nil))
	assert.Equal(t, 143, agentExitCode(false, nil), "a stop: restart: on-failure starts it again after a reboot")
	assert.Equal(t, 1, agentExitCode(true, errors.New("the listener failed")))
}
