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

// The first SIGUSR1 drains, the second stops as a stop signal does. Not parallel: the signal is the
// process's.
func TestSIGUSR1DrainsAndASecondOneStops(t *testing.T) {
	ctx, drain, ended := drainOnSignal(t.Context())
	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGUSR1))
	select {
	case <-drain:
	case <-time.After(5 * time.Second):
		t.Fatal("no drain")
	}
	require.NoError(t, ctx.Err(), "a drain ends no run")
	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGUSR1))
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("no stop")
	}
	ended()
}

func TestOnlyACompletedDrainExitsZero(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 0, agentExitCode(true, nil))
	assert.Equal(t, 143, agentExitCode(false, nil), "a stop: restart: on-failure starts it again after a reboot")
	assert.Equal(t, 1, agentExitCode(true, errors.New("the listener failed")))
}
