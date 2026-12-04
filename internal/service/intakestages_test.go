package service_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A push whose run its intake refuses keeps what its receive measured (B8, B41), the run names
// the server that recorded its end, and the refusal counts among the failures before a command
// ran, by its class (B63, B92): a count that ran out of its time, and a tree over the bounds.
func TestARefusedPushKeepsItsStagesTheServersVersionAndItsFailure(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name    string
		options func() testapplication.ExecutionOptions
		files   int
		class   string
	}{
		{
			name: "a count out of its time",
			options: func() testapplication.ExecutionOptions {
				trees := &heldTrees{walking: make(chan struct{}, 2), released: make(chan struct{})}
				return counting(trees, testapplication.ExecutionOptions{Idle: true, CountTimeout: 100 * time.Millisecond})
			},
			files: 1,
			class: "infrastructure",
		},
		{
			name: "a tree over the bounds",
			options: func() testapplication.ExecutionOptions {
				return testapplication.ExecutionOptions{Idle: true, TreeBounds: model.TreeBounds{MaximumFiles: 1, MaximumBytes: 1000}}
			},
			files: 2,
			class: "workspace_too_large",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testCase.options())
			project(t, application)
			requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
			require.NoError(t, err)
			caller := testapplication.NewCheckout(t)
			for index := range testCase.files {
				caller.Write(string(rune('a'+index))+".go", "package main\n")
			}
			output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
			require.NoError(t, err, output)

			refused, err := application.Runs.ByID(t.Context(), requested.ID)
			require.NoError(t, err)
			require.Equal(t, model.RunStateFinished, refused.State)
			require.Equal(t, model.VerdictErrored, refused.Verdict)
			require.NotNil(t, refused.Stages.PushBegan, "the push's stages are kept")
			require.NotNil(t, refused.Stages.PushReceived)
			require.Positive(t, *refused.Stages.PackBytes)
			require.NotNil(t, refused.Stages.PackObjects)
			require.Equal(t, "test", refused.ServerVersion, "the server that recorded its end")
			failures := labelled(metricFamily(t, application.Execution.Metrics, "builder_sandbox_failures_total"), map[string]string{"class": testCase.class})
			require.NotNil(t, failures, "counted at its intake")
			require.InDelta(t, 1, failures.GetCounter().GetValue(), 0)
		})
	}
}
