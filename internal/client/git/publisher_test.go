package git_test

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// publications records what a publisher was told.
type publications struct {
	mu                 sync.Mutex
	changed, collected []uuid.UUID
}

func (p *publications) ProjectChanged(project uuid.UUID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.changed = append(p.changed, project)
}

func (p *publications) ProjectCollected(project uuid.UUID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.collected = append(p.collected, project)
}

// take answers what was told since the last take.
func (p *publications) take() (changed, collected []uuid.UUID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	changed, collected, p.changed, p.collected = p.changed, p.collected, nil, nil
	return changed, collected
}

// Every write of a project's refs, and every window, is told to the publisher, once it is done
// (B166).
func TestEveryChangeOfARepositoryIsPublished(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	repositories, project := served.repositories, served.project
	published := &publications{}
	repositories.Publish(published)
	told := func(step string) {
		t.Helper()
		changed, collected := published.take()
		require.NotEmpty(t, changed, step)
		for _, one := range changed {
			require.Equal(t, project, one, step)
		}
		require.Empty(t, collected, step)
	}
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	tree := caller.tree()
	commit := caller.commit(tree)
	served.run = uuid.Must(uuid.NewV7())

	caller.git("push", "--quiet", served.url(), commit+":refs/runs/"+served.run.String())
	told("a push")
	require.NoError(t, repositories.Accept(t.Context(), project, served.run, model.Snapshot{Commit: commit, Tree: tree}, true))
	told("accepting")
	require.NoError(t, repositories.Pin(t.Context(), project, served.run, commit))
	told("a pin")
	require.NoError(t, repositories.Unpin(t.Context(), project, served.run))
	told("an unpin")
	require.NoError(t, repositories.Discard(t.Context(), project, served.run))
	told("discarding")
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{served.run}))
	told("deleting run refs")
	// One base more than are kept (B68), written past the server, so there is one to retire.
	served.run = uuid.Must(uuid.NewV7())
	caller.git("push", "--quiet", served.url(), commit+":refs/runs/"+served.run.String())
	var bases strings.Builder
	for range 51 {
		fmt.Fprintf(&bases, "create refs/bases/%s %s\n", uuid.Must(uuid.NewV7()), commit)
	}
	output, err := caller.runInput(bases.String(), "-C", repositories.Path(project), "update-ref", "--stdin")
	require.NoError(t, err, output)
	published.take()
	require.NoError(t, repositories.RetireBases(t.Context(), project, noOpenRuns))
	told("retiring bases")
	removed, err := repositories.ExpireRetired(t.Context(), project, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.Positive(t, removed)
	told("expiring")
	_, err = repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	told("marking a mirror")
	require.NoError(t, repositories.ResetMirror(t.Context(), project, 2))
	told("resetting a mirror")

	window := repositories.Collect(t.Context(), project, model.CollectOptions{Admit: admitted, Bound: generous, Drain: time.Second})
	require.Equal(t, model.CollectionCollected, window.Result, window.Reason)
	_, collected := published.take()
	require.Equal(t, []uuid.UUID{project}, collected, "a window")
}
