package testapplication

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
)

// errRefused is the failure of every statement of a RefusingRuns while it refuses.
var errRefused = errors.New("the record refuses: a test took it down")

// RefusingRuns is a RunService on the application's database that fails every read and write
// while Refuse is set, as a record that went down does; each failure is reported on Refused.
type RefusingRuns struct {
	Service *service.RunService
	Refuse  atomic.Bool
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
		if !refusing.Refuse.Load() {
			return true, nil
		}
		select {
		case refusing.Refused <- struct{}{}:
		default:
		}
		return true, errRefused
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: a.Audit})
	require.NoError(t, err)
	refusing.Service, err = service.NewRunService(&service.RunServiceOptions{RunRepository: runs, Pins: a.Execution.Remote})
	require.NoError(t, err)
	return refusing
}
