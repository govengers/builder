package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
)

// busyRefsRemote is a housekeeping remote whose repository's refs lock a live writer holds: the
// removal of its stale ref locks waits its bound and gives up; the repository holds no run refs.
type busyRefsRemote struct {
	HousekeepingRemote
	waited time.Duration
}

func (r *busyRefsRemote) RemoveStaleRefLocks(_ context.Context, project uuid.UUID, within time.Duration) (git.StaleRefLocks, error) {
	r.waited = within
	return git.StaleRefLocks{}, fmt.Errorf("%w: %s", git.ErrRefsBusy, project)
}

func (r *busyRefsRemote) RunRefs(context.Context, uuid.UUID) ([]uuid.UUID, error) { return nil, nil }

func (r *busyRefsRemote) DeleteRunRefs(context.Context, uuid.UUID, []uuid.UUID) error { return nil }

func (r *busyRefsRemote) ExpireRetired(context.Context, uuid.UUID, time.Time) (int, error) {
	return 0, nil
}

// A pass waits at most refsLockWait for a repository's refs lock; a wait that ends while a live
// writer holds it is a failure of the pass (the job tries again), its other work done (B75).
func TestAPassWhoseRefsLockStaysBusyFailsAfterItsWait(t *testing.T) {
	t.Parallel()
	remote := &busyRefsRemote{}
	housekeeping := &HousekeepingService{remote: remote, now: time.Now}
	report := newPassReport()
	require.NoError(t, housekeeping.deleteProjectRefs(t.Context(), uuid.Must(uuid.NewV7()), report))
	require.Equal(t, refsLockWait, remote.waited)
	require.Equal(t, 10*time.Second, refsLockWait)
	require.Len(t, report.failures, 1)
	require.ErrorIs(t, report.failures[0], git.ErrRefsBusy)
	require.Empty(t, report.staleLocks)
}
