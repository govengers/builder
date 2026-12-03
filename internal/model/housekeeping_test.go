package model_test

import (
	"testing"
	"time"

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
		"no run":                     {model.RunDirectory{HasWorkspace: true, InUse: true}, model.RemoveDirectory, model.RemovedOrphan},
		"pruned":                     {model.RunDirectory{Record: record(model.RunStateFinished, &pruned)}, model.RemoveDirectory, model.RemovedLog},
		"pruned, cancelled":          {model.RunDirectory{Record: record(model.RunStateCancelled, &pruned), HasWorkspace: true}, model.RemoveDirectory, model.RemovedLog},
		"pruned but in use":          {model.RunDirectory{Record: record(model.RunStateFinished, &pruned), InUse: true}, model.KeepDirectory, ""},
		"ended with a workspace":     {model.RunDirectory{Record: record(model.RunStateFinished, nil), HasWorkspace: true}, model.RemoveWorkspaceOnly, model.RemovedWorkspace},
		"ended, workspace in use":    {model.RunDirectory{Record: record(model.RunStateCancelled, nil), HasWorkspace: true, InUse: true}, model.KeepDirectory, ""},
		"ended, nothing left":        {model.RunDirectory{Record: record(model.RunStateFinished, nil)}, model.KeepDirectory, ""},
		"waiting":                    {model.RunDirectory{Record: record(model.RunStateWaiting, nil), HasWorkspace: true}, model.KeepDirectory, ""},
		"queued":                     {model.RunDirectory{Record: record(model.RunStateQueued, nil), HasWorkspace: true}, model.KeepDirectory, ""},
		"running":                    {model.RunDirectory{Record: record(model.RunStateRunning, nil), HasWorkspace: true}, model.KeepDirectory, ""},
		"running, marked impossibly": {model.RunDirectory{Record: record(model.RunStateRunning, &pruned)}, model.KeepDirectory, ""},
	}
	for name, testCase := range cases {
		action, kind := testCase.directory.Decide()
		require.Equal(t, testCase.action, action, name)
		require.Equal(t, testCase.kind, kind, name)
	}
}

func TestOnlyTheRefsOfPrunedAndUnknownRunsGo(t *testing.T) {
	t.Parallel()
	pruned := time.Now()
	remove, kind := model.RefAction(nil)
	require.True(t, remove)
	require.Equal(t, model.RemovedOrphan, kind)
	remove, kind = model.RefAction(&model.RunFiles{State: model.RunStateFinished, FilesPrunedAt: &pruned})
	require.True(t, remove)
	require.Equal(t, model.RemovedRef, kind)
	for _, state := range model.RunStates() {
		remove, _ = model.RefAction(&model.RunFiles{State: state})
		require.False(t, remove, state)
	}
	require.Len(t, model.RemovedKinds(), 5)
	require.Len(t, model.DataKinds(), 3)
}
