package execute_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

// saidUnremovable collects the outcome of every event of a kept directory.
type saidUnremovable struct {
	mutex    sync.Mutex
	outcomes []string
}

func (s *saidUnremovable) Emit(event *wideevent.Event) {
	if fields := event.FieldsMap(); fields["name"] == "execute.unremovable" {
		s.mutex.Lock()
		defer s.mutex.Unlock()
		s.outcomes = append(s.outcomes, fmt.Sprint(fields["outcome"]))
	}
}

// A release whose sandbox's directory cannot be removed, whatever the reason, frees the slot: the
// directory is counted, said once and tried again, until it goes (B86).
func TestADirectoryThatCannotBeRemovedCostsNoSlot(t *testing.T) {
	t.Parallel()
	for name, failure := range map[string]error{"another user's": fs.ErrPermission, "another failure": fs.ErrInvalid} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := shortDirectory(t)
			left := filepath.Join(data, "agent", "sandboxes", "s1")
			require.NoError(t, os.MkdirAll(left, 0o750))
			runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
			said, registry := &saidUnremovable{}, prometheus.NewRegistry()
			var stays atomic.Bool
			stays.Store(true)
			executor, err := execute.New(execute.WithRemoval(execute.Options{
				DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
				Runtime: runtime, Cgroups: runtime.cgroups, Emitter: said, Registerer: registry, Namespace: "builder",
				Checkout: func(context.Context, execute.Assignment, string) error { return nil },
			}, func(path string) error {
				if stays.Load() {
					return fmt.Errorf("remove %s: %w", path, failure)
				}
				return os.RemoveAll(path)
			}))
			require.NoError(t, err)

			require.NoError(t, executor.RemoveLeftovers(t.Context()), "the start goes on")
			require.Equal(t, 1, executor.Unremovable())
			gauge := gaugeOf(t, registry, "builder_agent_unremovable_directories")
			require.InDelta(t, 1, testutil.ToFloat64(gauge), 0)
			executor.RemoveUnremovable()
			require.Equal(t, 1, executor.Unremovable())
			require.DirExists(t, left)

			stays.Store(false)
			executor.RemoveUnremovable()
			require.Zero(t, executor.Unremovable())
			require.NoDirExists(t, left)
			require.InDelta(t, 0, testutil.ToFloat64(gaugeOf(t, registry, "builder_agent_unremovable_directories")), 0)
			require.Len(t, said.outcomes, 2, "when it is kept and when it goes, not at each attempt: %v", said.outcomes)
		})
	}
}

// A release whose directory cannot be removed answers no error: the slot is free and the agent's
// readiness, which counts the releases that failed, stays green (B86). A container that stays
// still fails the release (TestAReleaseIsRetried and its neighbours).
func TestAReleaseWithADirectoryThatStaysSucceeds(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root removes from a directory without permission")
	}
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	sandboxes := filepath.Join(run.data, "agent", "sandboxes")
	require.NoError(t, os.Chmod(sandboxes, 0o500))                       //nolint:gosec // G302: the directory's entry cannot be removed
	t.Cleanup(func() { require.NoError(t, os.Chmod(sandboxes, 0o700)) }) //nolint:gosec // G302: the test's cleanup removes it

	require.NoError(t, run.result.Release(t.Context()))

	require.DirExists(t, filepath.Join(sandboxes, run.sandbox.String()))
}
