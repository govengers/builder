package testapplication

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
)

// errRefused is the failure of every statement of a RefusingRuns while it refuses: a connection
// the database dropped, which may succeed when tried again.
var errRefused = &net.OpError{Op: "read", Net: "tcp", Err: errors.New("the record refuses: a test took it down")}

// errBroken is the failure of every statement while it is broken: an answer that refuses the
// statement itself (undefined column), which fails the same way every time.
var errBroken = &pgconn.PgError{Severity: "ERROR", Code: "42703", Message: "a test broke the statement"}

// RefusingRuns is a RunService on the application's database that fails every read and write
// while Refuse is set, as a record that went down does, and for good while Break is set, as a
// statement the database rejects does; each failure is reported on Refused and counted.
type RefusingRuns struct {
	Service *service.RunService
	Refuse  atomic.Bool
	Break   atomic.Bool
	// Pass lets that many statements through while Refuse or Break is set, before the next fail.
	Pass atomic.Int64
	// Failures counts the statements refused or broken.
	Failures atomic.Int64
	// Refused receives one value per refused statement while a receiver waits or its buffer has
	// room; a refusal nobody takes is dropped.
	Refused chan struct{}
}

// NewRefusingRuns builds a RefusingRuns that does not refuse yet; its pool closes after the test.
func (a *Application) NewRefusingRuns(t *testing.T) *RefusingRuns {
	t.Helper()
	refusing := &RefusingRuns{Refused: make(chan struct{}, 1)}
	configuration := a.Pool.Config().Copy()
	configuration.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		if (refusing.Break.Load() || refusing.Refuse.Load()) && refusing.passes() {
			return true, nil
		}
		failure := error(nil)
		switch {
		case refusing.Break.Load():
			failure = errBroken
		case refusing.Refuse.Load():
			failure = errRefused
		default:
			return true, nil
		}
		refusing.Failures.Add(1)
		select {
		case refusing.Refused <- struct{}{}:
		default:
		}
		return true, failure
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: a.Audit})
	require.NoError(t, err)
	refusing.Service, err = service.NewRunService(&service.RunServiceOptions{
		RunRepository: runs, Pins: a.Execution.Remote, Trees: a.Execution.Remote, TreeBounds: treeBounds(ExecutionOptions{}),
	})
	require.NoError(t, err)
	return refusing
}

// passes takes one of the statements Pass lets through, if any is left.
func (r *RefusingRuns) passes() bool {
	for {
		left := r.Pass.Load()
		if left <= 0 {
			return false
		}
		if r.Pass.CompareAndSwap(left, left-1) {
			return true
		}
	}
}
