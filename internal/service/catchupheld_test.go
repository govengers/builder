package service_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// headerReads counts the reads of the headers of kept pushes: every replay begins with one.
type headerReads struct {
	*repository.RunRepository
	count atomic.Int64
}

func (r *headerReads) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	r.count.Add(1)
	return r.RunRepository.PushedPack(ctx, run)
}

func TestThePushOfARunThatIsOverIsReplayedOnlyWhereItsRefIsMissing(t *testing.T) {
	t.Parallel()
	for name, repository := range map[string]struct {
		before   func(*testing.T, *keeping, *model.Run)
		replayed bool
	}{
		"held":                  {before: func(*testing.T, *keeping, *model.Run) {}},
		"lost":                  {before: func(t *testing.T, kept *keeping, _ *model.Run) { kept.loseRepository(t) }, replayed: true},
		"naming another commit": {before: nameAnother, replayed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
			kept.caller.Write("main.go", "package main\n")
			run := kept.push(t, kept.snapshot(t, ""))
			_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
			require.NoError(t, err)
			repository.before(t, kept, run)
			record := &headerReads{RunRepository: kept.record}
			caughtUp := kept.catchUp(t, record)

			require.NoError(t, caughtUp.Lead(t.Context()))

			require.NoError(t, caughtUp.Ready(kept.project))
			kept.holds(t, run)
			require.Equal(t, repository.replayed, record.count.Load() > 0)
		})
	}
}

// nameAnother has the run's accepted ref name another commit than its push.
func nameAnother(t *testing.T, kept *keeping, run *model.Run) {
	t.Helper()
	repository := kept.application.Execution.Remote.Path(kept.project)
	kept.caller.Write("main.go", "package main // another\n")
	other := kept.snapshot(t, "")
	kept.caller.Git("push", "--quiet", repository, other+":refs/heads/other")
	kept.caller.Git("-C", repository, "update-ref", "refs/accepted/"+run.ID.String(), other)
}
