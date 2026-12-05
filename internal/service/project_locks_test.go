package service_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// observed is a publication's observation of the note, before its read of the row.
func observed(locks *service.ProjectLocks, project uuid.UUID, generation int64, settled bool) service.FenceRead {
	version, _ := locks.Observe(project)
	return service.FenceRead{Observed: version, Generation: generation, Settled: settled}
}

func TestAnUnknownOutcomeRefusesAPublicationThatObservedBeforeIt(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	read := observed(locks, project, 3, true) // the publication, before its read of the row
	locks.Unknown(project)                    // a change's answer is lost meanwhile

	require.ErrorIs(t, locks.CheckGeneration(project, read, 3), model.ErrMirrorGenerationMoved, "its read may have come before the commit")
}

func TestOnlyALockingReadSettlesAnUnknownOutcome(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	locks.Unknown(project)

	require.ErrorIs(t, locks.CheckGeneration(project, observed(locks, project, 4, false), 4), model.ErrMirrorGenerationMoved,
		"a plain read may answer the row from before a commit in flight")
	require.NoError(t, locks.CheckGeneration(project, observed(locks, project, 4, true), 4), "a locking read waited for it")
	require.ErrorIs(t, locks.CheckGeneration(project, observed(locks, project, 4, false), 3), model.ErrMirrorGenerationMoved,
		"and is noted: a fetch of the generation before is refused")
}

func TestACommittedGenerationRefusesAFetchOfAnother(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	require.NoError(t, locks.CheckGeneration(project, service.FenceRead{Generation: 3}, 3), "nothing noted: the fence decides")
	locks.Committed(project, 4)
	require.ErrorIs(t, locks.CheckGeneration(project, service.FenceRead{Generation: 3}, 3), model.ErrMirrorGenerationMoved)
	require.NoError(t, locks.CheckGeneration(project, service.FenceRead{Generation: 4}, 4))
}

func TestWithoutANoteAPublicationReadsWithALockAndNotesWhatItRead(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	version, unknown := locks.Observe(project)
	require.True(t, unknown, "a change before the start, or on another server, may still be in flight")

	require.NoError(t, locks.CheckGeneration(project, service.FenceRead{Observed: version, Generation: 5, Settled: true}, 5))

	_, unknown = locks.Observe(project)
	require.False(t, unknown, "the locking read settled it: the next publication reads plainly")
	require.ErrorIs(t, locks.CheckGeneration(project, service.FenceRead{Generation: 4}, 4), model.ErrMirrorGenerationMoved)
}

// mustLock takes a project's lock in a test, without a bound.
func mustLock(locks *service.ProjectLocks, project uuid.UUID) func() {
	unlock, err := locks.Lock(context.Background(), project)
	if err != nil {
		panic(err)
	}
	return unlock
}
