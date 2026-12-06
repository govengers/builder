package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
)

// busyRefsRemote is a housekeeping remote whose repository's refs lock a live writer holds: the
// removal of its stale ref locks waits its bound and gives up; the repository holds no run refs.
type busyRefsRemote struct {
	HousekeepingRemote
	waited time.Duration
	listed bool
}

func (r *busyRefsRemote) RemoveStaleRefLocks(_ context.Context, project uuid.UUID, within time.Duration) (git.StaleRefLocks, error) {
	r.waited = within
	return git.StaleRefLocks{}, fmt.Errorf("%w: %s", git.ErrRefsBusy, project)
}

func (r *busyRefsRemote) RunRefs(context.Context, uuid.UUID) ([]uuid.UUID, error) {
	r.listed = true
	return nil, nil
}

func (r *busyRefsRemote) DeleteRunRefs(context.Context, uuid.UUID, []uuid.UUID) error { return nil }

func (r *busyRefsRemote) ExpireRetired(context.Context, uuid.UUID, time.Time) (int, error) {
	return 0, nil
}

// A pass waits at most refsLockWait for a repository's refs lock; a wait that ends while a live
// writer holds it is no failure: the repository is named and its deletions go on (B75).
func TestAPassWhoseRefsLockStaysBusyNamesItAfterItsWait(t *testing.T) {
	t.Parallel()
	remote := &busyRefsRemote{}
	housekeeping := &HousekeepingService{remote: remote, now: time.Now}
	report := newPassReport()
	require.NoError(t, housekeeping.deleteProjectRefs(t.Context(), uuid.Must(uuid.NewV7()), report))
	require.Equal(t, refsLockWait, remote.waited)
	require.Equal(t, 10*time.Second, refsLockWait)
	require.Empty(t, report.failures)
	require.Len(t, report.refLocksBusy, 1)
	require.Empty(t, report.staleLocks)
	require.True(t, remote.listed, "the deletions went on")
	we := wideevent.Begin(wideevent.EmitterFunc(func(*wideevent.Event) {}), "test.pass")
	report.record(we, "completed", time.Second)
	fields, _ := we.FieldsMap()["housekeeping"].(map[string]any)
	require.Equal(t, report.refLocksBusy, fields["ref_locks_busy"], "the busy repository is named on the pass's event")
}

// A failure to remove the stale ref locks other than a busy lock stays a failure of the pass.
func TestAPassWhoseStaleRefLocksCannotBeRemovedFails(t *testing.T) {
	t.Parallel()
	remote := &failingRefsRemote{}
	housekeeping := &HousekeepingService{remote: remote, now: time.Now}
	report := newPassReport()
	require.NoError(t, housekeeping.deleteProjectRefs(t.Context(), uuid.Must(uuid.NewV7()), report))
	require.Len(t, report.failures, 1)
	require.Empty(t, report.refLocksBusy)
}

// failingRefsRemote is a busyRefsRemote whose removal fails for a reason of its own.
type failingRefsRemote struct{ busyRefsRemote }

func (r *failingRefsRemote) RemoveStaleRefLocks(context.Context, uuid.UUID, time.Duration) (git.StaleRefLocks, error) {
	return git.StaleRefLocks{}, errors.New("permission denied")
}
