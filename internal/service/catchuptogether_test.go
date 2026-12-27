package service_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// A run that ends between the read of the record and its replay is not among those skipped, and
// gets no base commit either: no closing part of it can be made any more.
func TestARunThatEndedDuringTheCatchUpGetsNoBaseCommit(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	repository := kept.application.Execution.Remote.Path(kept.project)
	base, err := git.BaseCommitID(run.Tree)
	require.NoError(t, err)
	kept.caller.Git("-C", repository, "update-ref", "-d", "refs/bases/"+run.ID.String())
	require.NoError(t, os.Remove(filepath.Join(repository, "objects", base[:2], base[2:])))
	caughtUp, err := service.NewCatchUp(allBounded(t, &service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Admit: func(uuid.UUID) (func(), bool) {
			_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
			require.NoError(t, err)
			return func() {}, true
		},
	}))
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	_, err = kept.application.Execution.Remote.TreeOf(t.Context(), kept.project, base)
	require.Error(t, err)
}
