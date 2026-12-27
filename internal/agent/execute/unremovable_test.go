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

	wideevent "github.com/govengers/wide-event-logger"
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
			said := &saidUnremovable{}
			var stays atomic.Bool
			stays.Store(true)
			executor, err := execute.New(execute.WithRemoval(execute.Options{
				DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
				Runtime: runtime, Cgroups: runtime.cgroups, Emitter: said,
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
			executor.RemoveUnremovable()
			require.Equal(t, 1, executor.Unremovable())
			require.DirExists(t, left)

			stays.Store(false)
			executor.RemoveUnremovable()
			require.Zero(t, executor.Unremovable())
			require.NoDirExists(t, left)
			require.Len(t, said.outcomes, 2, "when it is kept and when it goes, not at each attempt: %v", said.outcomes)
		})
	}
}
