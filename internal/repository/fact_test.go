package repository_test

import (
	"bytes"
	"context"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// stallingConnection is a socket to a silent peer: the maintenance's unlock never reaches the
// database (its message is swallowed), so only the close of the session can end the lock, and from
// then on its reads wait until the socket is closed or its read deadline passes (pgx's cancel sets
// one).
type stallingConnection struct {
	net.Conn
	mutex    sync.Mutex
	stalled  bool
	deadline time.Time
	changed  chan struct{} // closed and replaced when the deadline changes or the socket closes
	closed   bool
}

func (c *stallingConnection) Write(message []byte) (int, error) {
	if strings.Contains(string(message), "pg_advisory_unlock") {
		c.mutex.Lock()
		c.stalled = true
		c.mutex.Unlock()
		return len(message), nil // the unlock never reaches the database
	}
	written, err := c.Conn.Write(message)
	if bytes.Equal(message, []byte{'X', 0, 0, 0, 4}) {
		_ = c.Close() // the peer ends the session on Terminate, as a database does
	}
	return written, err
}

func (c *stallingConnection) Read(buffer []byte) (int, error) {
	for {
		c.mutex.Lock()
		stalled, deadline, changed, closed := c.stalled, c.deadline, c.changed, c.closed
		c.mutex.Unlock()
		switch {
		case !stalled:
			return c.Conn.Read(buffer)
		case closed:
			return 0, net.ErrClosed
		case !deadline.IsZero() && !time.Now().Before(deadline):
			return 0, os.ErrDeadlineExceeded
		}
		var expired <-chan time.Time
		if !deadline.IsZero() {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expired = timer.C
		}
		select {
		case <-changed:
		case <-expired:
		}
	}
}

func (c *stallingConnection) setDeadline(deadline time.Time) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.deadline = deadline
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *stallingConnection) SetDeadline(deadline time.Time) error {
	c.setDeadline(deadline)
	return c.Conn.SetDeadline(deadline)
}

func (c *stallingConnection) SetReadDeadline(deadline time.Time) error {
	c.setDeadline(deadline)
	return c.Conn.SetReadDeadline(deadline)
}

func (c *stallingConnection) Close() error {
	c.mutex.Lock()
	if !c.closed {
		c.closed = true
		close(c.changed)
		c.changed = make(chan struct{})
	}
	c.mutex.Unlock()
	return c.Conn.Close()
}

// The maintenance's unlock is bounded: an unlock whose answer never comes closes the session,
// which ends the lock, and the maintenance returns; a stalled unlock never holds up the start or
// the stop (B81, LAY-003). Not parallel: it sets the package's unlock bound.
func TestAStalledUnlockOfTheFactMaintenanceEndsWithinItsBound(t *testing.T) { //nolint:paralleltest // sets a package bound
	before := repository.SetUnlockTimeout(200 * time.Millisecond)
	defer repository.SetUnlockTimeout(before)
	configuration, err := database.PoolConfig(postgres.Database(t), 2, nil)
	require.NoError(t, err)
	dial := configuration.ConnConfig.DialFunc
	configuration.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &stallingConnection{Conn: connection, changed: make(chan struct{})}, nil
	}
	// The sessions the pool keeps, as the leadership's map does (AfterConnect, BeforeClose).
	var mutex sync.Mutex
	open := map[*pgx.Conn]bool{}
	configuration.AfterConnect = func(_ context.Context, connection *pgx.Conn) error {
		mutex.Lock()
		defer mutex.Unlock()
		open[connection] = true
		return nil
	}
	configuration.BeforeClose = func(connection *pgx.Conn) {
		mutex.Lock()
		defer mutex.Unlock()
		delete(open, connection)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	defer pool.Close()
	facts, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)

	maintained := make(chan error, 1)
	go func() {
		_, err := facts.Maintain(t.Context(), repository.RunFacts, repository.MaintenancePolicy{DaysAhead: 1, FirstDay: time.Now().UTC().AddDate(0, 0, -30), MaximumDrops: 1, BatchSize: 100})
		maintained <- err
	}()
	select {
	case err := <-maintained:
		require.NoError(t, err, "the maintenance did its work; only its unlock stalled")
	case <-time.After(10 * time.Second):
		t.Fatal("the stalled unlock held the maintenance")
	}
	// pgx closes a stalled session asynchronously (a cancel request, then Terminate): the lock goes
	// with it, shortly after Maintain returned.
	require.Eventually(t, func() bool {
		var locked bool
		require.NoError(t, pool.QueryRow(t.Context(), "SELECT pg_try_advisory_lock(hashtext('builder_run_facts_maintain'))").Scan(&locked))
		return locked
	}, 5*time.Second, 10*time.Millisecond, "the closed session took the lock with it")
	// The pool destroys a closed connection on its own goroutine once it is released.
	require.Eventually(t, func() bool {
		mutex.Lock()
		defer mutex.Unlock()
		return len(open) == int(pool.Stat().TotalConns())
	}, 5*time.Second, 10*time.Millisecond, "the closed session went through the pool's BeforeClose: nothing keeps a dead entry")
}

// Maintain keeps only the fact tables it knows: any other name is refused before it goes into SQL,
// without a connection.
func TestMaintainRefusesATableThatIsNoFactTable(t *testing.T) {
	t.Parallel()
	pool, err := pgxpool.New(t.Context(), "postgres://example.invalid/none") // connects lazily: never here
	require.NoError(t, err)
	defer pool.Close()
	facts, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	for _, table := range []repository.FactTable{"runs", "run_facts'); SELECT ('"} {
		_, err := facts.Maintain(t.Context(), table, repository.MaintenancePolicy{DaysAhead: 1, FirstDay: time.Now(), MaximumDrops: 1, BatchSize: 1})
		require.ErrorContains(t, err, "not a fact table", table)
	}
}

// An agent's run's fact keeps its stages summing to its time to verdict: until W11 gives the
// agent's own stages columns, report takes their time, and a stage without a column never panics
// (B99).
func TestAnAgentsRunsFactSumsToItsVerdict(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	agent := uuid.New()
	stages, err := model.ParseAgentStages([]byte(`{"fetch":1000,"claim":2000,"handoff":10,"command":3000,"collect":5}`))
	require.NoError(t, err)
	second := func(seconds int) *time.Time { moment := base.Add(time.Duration(seconds) * time.Second); return &moment }
	run := model.Run{
		ID: uuid.New(), State: model.RunStateFinished, Verdict: model.VerdictGreen, CreatedAt: base, QueuedAt: second(1), StartedAt: second(2),
		FinishedAt: second(14), AgentID: &agent,
		Stages: model.Stages{SlotGranted: second(1), Delivered: second(3), Reported: second(13), Agent: stages},
	}
	columns, verdict := repository.FactMilliseconds(run)
	var sum int64
	for _, milliseconds := range columns {
		if milliseconds != nil {
			sum += *milliseconds
		}
	}
	require.Equal(t, verdict, sum, "the fact's stages sum to its time to verdict")
	require.Equal(t, int64(3000), *columns["command"], "the agent's command has its column")
	require.Equal(t, int64(10000-3000), *columns["report"], "report takes the agent's stages without a column")
}
