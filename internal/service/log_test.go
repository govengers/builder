package service_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A reader of an ended run whose agent still owes its log does not end it: the log would be
// complete, for the reader and a split run's merge, before its first byte (B89, B138).
func TestFollowingAnOwedLogDoesNotEndIt(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	id := requestRefRun(t, application, commit)
	_, err := application.Runs.Cancel(asAdmin(t, application), id)
	require.NoError(t, err)
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)

	for _, owed := range []bool{true, false} {
		logService, err := service.NewLogService(&service.LogServiceOptions{
			RunService: application.Runs, Logs: logs, Registerer: prometheus.NewRegistry(), LogOwed: func(uuid.UUID) bool { return owed },
		})
		require.NoError(t, err)
		reader, err := logService.Follow(t.Context(), id)
		require.NoError(t, err)
		_, complete, err := reader.State()
		require.NoError(t, err)
		assert.Equal(t, !owed, complete, "owed=%t", owed)
		require.NoError(t, reader.Close())
	}
}

// A reader that follows an ended part before its agent's first frame does not let the split run's
// merge take the part without that log (B89, B138).
func TestAPartsLogFollowedBeforeItsFirstFrameIsStillMerged(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
	id, parts := queuedSplit(t, application, commit)
	for _, part := range parts {
		_, err := application.Runs.Finish(t.Context(), part.ID, model.Errored("the agent's own"), model.Stages{})
		require.NoError(t, err)
	}
	owed := func(uuid.UUID) bool { return true }
	logService, err := service.NewLogService(&service.LogServiceOptions{
		RunService: application.Runs, Logs: application.Execution.Logs, Registerer: prometheus.NewRegistry(), LogOwed: owed,
	})
	require.NoError(t, err)
	merging, err := service.NewPartsService(&service.PartsServiceOptions{
		RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events, LogOwed: owed,
	})
	require.NoError(t, err)
	for _, part := range parts {
		reader, err := logService.Follow(t.Context(), part.ID)
		require.NoError(t, err)
		defer func() { _ = reader.Close() }()
	}

	waiting, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	require.ErrorIs(t, merging.Settle(waiting, id), context.DeadlineExceeded, "it waits for the logs")
	for _, part := range partsOfRun(t, application, id) {
		require.Nil(t, part.PartMergedAt, part.Part)
	}

	for _, part := range parts { // the frames arrive
		log, err := application.Execution.Logs.Create(part.ID)
		require.NoError(t, err)
		_, err = log.Write([]byte("the first frame of " + part.Part + "\n"))
		require.NoError(t, err)
		require.NoError(t, log.Close())
		application.Execution.Logs.End(part.ID)
	}
	require.NoError(t, merging.Settle(t.Context(), id))

	merged, err := os.ReadFile(application.Execution.Logs.Path(id))
	require.NoError(t, err)
	for _, part := range parts {
		assert.Contains(t, string(merged), "the first frame of "+part.Part)
	}
}
