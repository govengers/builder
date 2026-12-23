package controller_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// The CLI hears of a run's first failure from the run's live read, when the field appears (B124).
func TestTheCLIHearsOfARunsFirstFailure(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	run := requestRun(t, application, "builder").ID
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	client, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: application.Server.URL, APIKey: testapplication.AdminKey})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	failure := model.FirstFailure{Unit: "example.com/a", Attempt: 1, Tests: []string{"TestA"}}
	set := make(chan error, 1)
	go func() { set <- runs.SetFirstFailure(ctx, run, failure) }()

	heard, err := client.FirstFailure(ctx, run.String())

	require.NoError(t, err)
	require.NoError(t, <-set)
	require.Equal(t, "example.com/a", heard.Unit)
	require.Equal(t, []string{"TestA"}, heard.Tests)
}
