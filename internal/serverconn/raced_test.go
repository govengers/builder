package serverconn_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/serverconn"
)

// scripted dials as the test says: attempt n takes after[n] and then fails with fails[n] or
// connects. An attempt without an entry hangs until it is given up; a deaf one is not.
type scripted struct {
	after map[int]time.Duration
	fails map[int]error
	deaf  map[int]bool

	mutex    sync.Mutex
	attempts int
	closed   int
}

type scriptedConn struct {
	net.Conn
	of *scripted
}

func (c scriptedConn) Close() error {
	c.of.mutex.Lock()
	defer c.of.mutex.Unlock()
	c.of.closed++
	return nil
}

func (s *scripted) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	s.mutex.Lock()
	attempt := s.attempts
	s.attempts++
	s.mutex.Unlock()
	answers := make(<-chan time.Time)
	if after, set := s.after[attempt]; set {
		answers = time.After(after)
	}
	given := ctx.Done()
	if s.deaf[attempt] {
		given = nil
	}
	select {
	case <-answers:
	case <-given:
		return nil, ctx.Err()
	}
	if err := s.fails[attempt]; err != nil {
		return nil, err
	}
	return scriptedConn{of: s}, nil
}

func (s *scripted) counts() (attempts, closed int) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.attempts, s.closed
}

func TestARacedDial(t *testing.T) {
	refused := errors.New("refused")
	testCases := []struct {
		name     string
		after    map[int]time.Duration
		fails    map[int]error
		deaf     map[int]bool
		limit    time.Duration
		took     time.Duration
		attempts int
		closed   int
		failure  error
	}{
		{name: "that connects at once makes one attempt", after: map[int]time.Duration{0: 0}, took: 0, attempts: 1},
		{name: "that hangs is answered by the next attempt", after: map[int]time.Duration{1: 0}, took: 2 * time.Second, attempts: 2},
		{name: "goes on starting attempts", after: map[int]time.Duration{3: 0}, took: 6 * time.Second, attempts: 4},
		{name: "keeps a slow attempt", after: map[int]time.Duration{0: 9 * time.Second}, limit: 30 * time.Second, took: 9 * time.Second, attempts: 5},
		{name: "closes a connection that comes second", after: map[int]time.Duration{0: 3 * time.Second, 1: 0}, deaf: map[int]bool{0: true}, took: 2 * time.Second, attempts: 2, closed: 1},
		{name: "fails at once when the only attempt is refused", after: map[int]time.Duration{0: 0}, fails: map[int]error{0: refused}, attempts: 1, failure: refused},
		{name: "outlives a refusal while another attempt is on its way", after: map[int]time.Duration{1: 0, 0: 3 * time.Second}, fails: map[int]error{1: refused}, took: 3 * time.Second, attempts: 2},
		{name: "says why its oldest attempt failed", after: map[int]time.Duration{0: 3 * time.Second, 1: 500 * time.Millisecond}, fails: map[int]error{0: refused, 1: errors.New("no such host")}, took: 3 * time.Second, attempts: 2, failure: refused},
		{name: "ends at the dialer's limit", limit: 5 * time.Second, took: 5 * time.Second, attempts: 3, failure: context.DeadlineExceeded},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				script := &scripted{after: testCase.after, fails: testCase.fails, deaf: testCase.deaf}
				dial := serverconn.RacedEvery(script.dial, testCase.limit, 2*time.Second)
				began := time.Now()

				connection, err := dial(t.Context(), "tcp", "builder.example.com:443")

				assert.Equal(t, testCase.took, time.Since(began))
				require.ErrorIs(t, err, testCase.failure)
				assert.Equal(t, testCase.failure == nil, connection != nil)
				time.Sleep(time.Minute) // a deaf attempt ends in its own time
				synctest.Wait()
				attempts, closed := script.counts()
				assert.Equal(t, testCase.attempts, attempts)
				assert.Equal(t, testCase.closed, closed)
			})
		})
	}
}

func TestARacedDialEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		began := time.Now()

		_, err := serverconn.RacedEvery((&scripted{}).dial, 30*time.Second, 2*time.Second)(ctx, "tcp", "builder.example.com:443")

		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 3*time.Second, time.Since(began))
	})
}
