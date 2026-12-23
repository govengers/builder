package service_test

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// goneSnapshots reads a push's snapshot for its taking and its keep, and no longer after them.
type goneSnapshots struct {
	*git.Repositories
	reads *atomic.Int32
}

func (g goneSnapshots) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	if g.reads.Add(1) > 2 {
		return model.Snapshot{}, model.ErrNotFound
	}
	return g.Repositories.Snapshot(ctx, project, run)
}

// The later intake of a landed push whose snapshot is gone is not "decided": the event says no
// push was found, and the run waits on for its deadline (B66).
func TestAnIntakeWithoutItsSnapshotSaysSo(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
	defer close(trees.release)
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
		RecoveryTimeout: keepingWindow, KeepReserve: keepingReserve, CountTimeout: heldCountTimeout,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return goneSnapshots{Repositories: remote, reads: &atomic.Int32{}}
		},
	}))
	projectID, _ := project(t, application)
	for index := range service.CountsAtOnce {
		requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond, "every count held")
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)

	intake := application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": requested.ID.String()})

	require.Equal(t, "no push found", intake["run"].(map[string]any)["intake"])
	stored, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, stored.State)
}
