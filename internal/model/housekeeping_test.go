package model_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestARunDirectoryIsDecidedByItsRecord(t *testing.T) {
	t.Parallel()
	pruned := time.Now()
	record := func(state model.RunState, prunedAt *time.Time) *model.RunFiles {
		return &model.RunFiles{State: state, FilesPrunedAt: prunedAt}
	}
	cases := map[string]struct {
		directory model.RunDirectory
		action    model.DirectoryAction
		kind      model.RemovedKind
	}{
		"no run":                        {model.RunDirectory{HasWorkspace: true}, model.RemoveDirectory, model.RemovedOrphan},
		"no run, but in use or unknown": {model.RunDirectory{HasWorkspace: true, InUse: true}, model.KeepDirectory, ""},
		"pruned":                        {model.RunDirectory{Record: record(model.RunStateFinished, &pruned)}, model.RemoveDirectory, model.RemovedLog},
		"pruned, cancelled":             {model.RunDirectory{Record: record(model.RunStateCancelled, &pruned), HasWorkspace: true}, model.RemoveDirectory, model.RemovedLog},
		"pruned but in use":             {model.RunDirectory{Record: record(model.RunStateFinished, &pruned), InUse: true}, model.KeepDirectory, ""},
		"ended with a workspace":        {model.RunDirectory{Record: record(model.RunStateFinished, nil), HasWorkspace: true}, model.RemoveWorkspaceOnly, model.RemovedWorkspace},
		"ended, workspace in use":       {model.RunDirectory{Record: record(model.RunStateCancelled, nil), HasWorkspace: true, InUse: true}, model.KeepDirectory, ""},
		"ended, nothing left":           {model.RunDirectory{Record: record(model.RunStateFinished, nil)}, model.KeepDirectory, ""},
		"waiting":                       {model.RunDirectory{Record: record(model.RunStateWaiting, nil), HasWorkspace: true}, model.KeepDirectory, ""},
		"queued":                        {model.RunDirectory{Record: record(model.RunStateQueued, nil), HasWorkspace: true}, model.KeepDirectory, ""},
		"running":                       {model.RunDirectory{Record: record(model.RunStateRunning, nil), HasWorkspace: true}, model.KeepDirectory, ""},
		"running, marked impossibly":    {model.RunDirectory{Record: record(model.RunStateRunning, &pruned)}, model.KeepDirectory, ""},
	}
	for name, testCase := range cases {
		action, kind := testCase.directory.Decide()
		require.Equal(t, testCase.action, action, name)
		require.Equal(t, testCase.kind, kind, name)
	}
}

func TestOnlyTheRefsOfPrunedAndLongUnknownRunsGo(t *testing.T) {
	t.Parallel()
	now := time.Now()
	young, err := uuid.NewV7()
	require.NoError(t, err)
	remove, kind := model.RefAction(young, nil, now)
	require.False(t, remove, "a pin is written before its run's row commits")
	require.Equal(t, model.RemovedOrphan, kind)
	remove, _ = model.RefAction(young, nil, now.Add(model.OrphanRefAge+time.Minute))
	require.True(t, remove, "a ref of a run the record never got goes once its id is old")
	remove, kind = model.RefAction(young, &model.RunFiles{State: model.RunStateFinished, FilesPrunedAt: &now}, now)
	require.True(t, remove)
	require.Equal(t, model.RemovedRef, kind)
	for _, state := range model.RunStates() {
		remove, _ = model.RefAction(young, &model.RunFiles{State: state}, now.Add(48*time.Hour))
		require.False(t, remove, state)
	}
	require.Len(t, model.RemovedKinds(), 5)
	require.Len(t, model.DataKinds(), 3)
}
