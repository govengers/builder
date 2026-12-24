package execute_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

// With the real boot number and the real syncfs, which only Linux has.
func TestTheCachesAreMarkedAndSavedOnThisHost(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	runtime := &fakeRuntime{}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)

	_, err = executor.UseCaches(t.Context())
	require.NoError(t, err)
	require.NoError(t, executor.SaveCaches(t.Context()))
	start, err := executor.UseCaches(t.Context())

	require.NoError(t, err)
	require.True(t, start.Kept)
	require.Equal(t, "saved at the last stop", start.Reason)
}
