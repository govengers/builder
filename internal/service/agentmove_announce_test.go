package service_test

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// The move's commit lands before the dispatch forgets the first assignment, so the change of the
// record finds the run still held: it is offered again all the same, also where the commit's
// answer comes late or not at all. A lost answer pauses the leader besides, whose resume reads the
// record again: that case shows the move is taken as made, the late one that it is announced.

// moveCommit holds back or loses the answer of the first commit of a move off an agent.
type moveCommit struct {
	answer func(net.Conn) error
	hit    atomic.Bool
}

func (m *moveCommit) wrap(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &moveConnection{Conn: connection, commit: m}, nil
	}
}

type moveConnection struct {
	net.Conn
	commit             *moveCommit
	moving, committing atomic.Bool
}

func (c *moveConnection) Write(data []byte) (int, error) {
	switch {
	case bytes.Contains(data, []byte("moveRunOff")): // the move's audit row names it
		c.moving.Store(true)
	case c.moving.Load() && bytes.Contains(data, []byte("commit")):
		c.moving.Store(false)
		c.committing.Store(true)
	}
	return c.Conn.Write(data)
}

func (c *moveConnection) Read(data []byte) (int, error) {
	read, err := c.Conn.Read(data)
	if err == nil && c.committing.CompareAndSwap(true, false) && c.commit.hit.CompareAndSwap(false, true) {
		if failed := c.commit.answer(c.Conn); failed != nil {
			return 0, failed
		}
	}
	return read, err
}

func TestAMovedRunIsOfferedAgainWhateverBecomesOfTheCommitsAnswer(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]func(net.Conn) error{
		"late": func(net.Conn) error {
			time.Sleep(time.Second) //nolint:forbidigo // the change of the record is read meanwhile, which has no event
			return nil
		},
		"lost": func(connection net.Conn) error {
			time.Sleep(time.Second) //nolint:forbidigo // as above
			_ = connection.Close()
			return net.ErrClosed
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			commit := &moveCommit{answer: answer}
			application := testapplication.NewLeading(t, testapplication.LeadingOptions{
				URL: postgres.Database(t), Events: &testapplication.Events{}, WrapDial: commit.wrap,
				Execution: testapplication.ExecutionOptions{OnAgents: true, AgentVerdictBackoff: func(int) time.Duration { return 10 * time.Millisecond }},
			})
			first, second, assign := twoAgents(t, application)
			second.Capacity(1, 1, 0)
			first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
			var again protocol.Assign
			second.Read(protocol.TypeAssign, &again)
			require.Equal(t, assign.Assignment, again.Assignment)
			require.True(t, commit.hit.Load(), "the answer was held")
		})
	}
}
