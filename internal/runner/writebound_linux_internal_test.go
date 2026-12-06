//go:build linux

package runner

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runner/protocol"
)

// deadlineConn is an agent's connection that records the write deadlines set on it and takes
// every write.
type deadlineConn struct {
	net.Conn
	mutex     sync.Mutex
	deadlines []time.Time
}

func (c *deadlineConn) SetWriteDeadline(deadline time.Time) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.deadlines = append(c.deadlines, deadline)
	return nil
}

func (*deadlineConn) Write(data []byte) (int, error) { return len(data), nil }

func (*deadlineConn) Close() error { return nil }

func (c *deadlineConn) last() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.deadlines[len(c.deadlines)-1]
}

// noOthers is a sandbox with no other process.
type noOthers struct{}

func (noOthers) Kill() (bool, error) { return false, nil }

// Every write to the agent gets the write bound from its start as its deadline: the configured
// one, or 5 s by default. A stalled agent's write then ends at that bound (B87).
func TestTheWriteBoundIsEachWritesDeadline(t *testing.T) {
	t.Parallel()
	for _, bound := range []struct{ configured, applied time.Duration }{{7 * time.Second, 7 * time.Second}, {0, defaultWriteBound}} {
		connection := &deadlineConn{}
		runner, err := New(&Options{Connection: connection, Directory: t.TempDir(), Others: noOthers{}, WriteBound: bound.configured})
		require.NoError(t, err)

		before := time.Now()
		require.NoError(t, runner.send(protocol.Echo{Nonce: 1}))
		after := time.Now()

		deadline := connection.last()
		require.False(t, deadline.Before(before.Add(bound.applied)), "the deadline is the write's start plus %s", bound.applied)
		require.False(t, deadline.After(after.Add(bound.applied)), "the deadline is the write's start plus %s", bound.applied)
	}
}
