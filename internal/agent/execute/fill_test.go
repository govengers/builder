package execute_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// checkingOut shapes the runtime's executor to check a workspace out with checkout.
func checkingOut(runtime *fakeRuntime, checkout execute.Checkout) {
	runtime.options = func(options execute.Options) execute.Options {
		options.Checkout = checkout
		return options
	}
}

// requireNothingLeft requires that the release of a sandbox removed every container and network
// made for it, and its directory.
func requireNothingLeft(t *testing.T, run execution) {
	t.Helper()
	require.NoError(t, run.result.Release(t.Context()))
	run.runtime.mutex.Lock()
	defer run.runtime.mutex.Unlock()
	require.Len(t, run.runtime.removed, len(run.runtime.specs), "every container is removed")
	require.ElementsMatch(t, run.runtime.networks, run.runtime.removedNets)
	entries, err := os.ReadDir(filepath.Join(run.data, "agent", "sandboxes"))
	require.NoError(t, err)
	require.Empty(t, entries)
}

// created says whether the runtime was asked to create a container.
func created(runtime *fakeRuntime) bool {
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	return len(runtime.specs) == 1
}

// The workspace is checked out while the container is created, and the container starts only when
// the checkout is done and the inputs lie in place: the checkout here does not end before the
// create, and the start looks for what the checkout and the placing wrote.
func TestTheContainerStartsAfterTheWorkspaceIsWritten(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		source := filepath.Join(runtime.t.TempDir(), "input")
		require.NoError(runtime.t, os.WriteFile(source, []byte("bytes"), 0o600))
		// calls that take their time beside the checkout: a stage that counted them whole would overlap it
		runtime.netTakes, runtime.createTakes = 100*time.Millisecond, 100*time.Millisecond
		runtime.shapeJob = func(assignment *execute.Assignment) {
			assignment.Inputs = []execute.Input{{Name: "0.test", Path: source, SHA256: shaOf("bytes")}}
		}
		checkingOut(runtime, func(_ context.Context, _ execute.Assignment, directory string) error {
			assert.Eventually(t, func() bool { return created(runtime) }, 10*time.Second, time.Millisecond,
				"the container is created while the checkout runs")
			time.Sleep(50 * time.Millisecond) // a start that did not wait would come now
			return os.WriteFile(filepath.Join(directory, "tree"), nil, 0o600)
		})
		runtime.beforeStart = func(spec containers.ContainerSpec) {
			mounts := map[string]string{}
			for _, mount := range spec.Mounts {
				mounts[mount.Target] = mount.Source
			}
			assert.FileExists(t, filepath.Join(mounts["/workspace"], "tree"))
			assert.FileExists(t, filepath.Join(mounts["/opt/builder/inputs"], "0.test"))
		}
	})

	require.Equal(t, model.VerdictGreen, run.result.Outcome.Verdict, run.result.Outcome.Summary)
	stages := run.result.Stages
	require.LessOrEqual(t, *stages.Image+*stages.Network+*stages.Checkout+*stages.Container, *stages.Claim,
		"the stages inside claim do not overlap")
	requireNothingLeft(t, run)
}

// A checkout that fails while the container is being created cuts no call of the runtime and
// starts nothing: the execution ends once the create did, and the release removes what was made.
func TestAFailedCheckoutStartsNoContainer(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.createTakes = 100 * time.Millisecond
		checkingOut(runtime, func(context.Context, execute.Assignment, string) error {
			return errors.New("the disk does not answer")
		})
	})

	require.True(t, created(run.runtime), "the create was waited for")
	require.Zero(t, run.runtime.starts)
	require.Equal(t, &model.Unprepared{Stage: model.PreparationCheckout}, run.result.Unprepared)
	require.Nil(t, run.result.Stages.Checkout)
	requireNothingLeft(t, run)
}

// A network or a create that fails while the checkout runs cuts it, waits for it and names its own
// step; the release removes what was written and made.
func TestAFailedRuntimeCallCutsTheCheckout(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		shape func(*fakeRuntime)
		stage model.PreparationStage
	}{
		"the network": {func(r *fakeRuntime) { r.netErr = errors.New("no address left") }, model.PreparationNetwork},
		"the create":  {func(r *fakeRuntime) { r.loseCreate = true }, model.PreparationContainer},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var ended atomic.Bool
			run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
				test.shape(runtime)
				checkingOut(runtime, func(ctx context.Context, _ execute.Assignment, directory string) error {
					defer ended.Store(true)
					select {
					case <-ctx.Done():
					case <-time.After(10 * time.Second):
						t.Error("the checkout was not cut")
					}
					// what a checkout had written when it was cut
					assert.NoError(t, os.WriteFile(filepath.Join(directory, "half"), nil, 0o600))
					return errors.New("git was killed")
				})
			})

			require.True(t, ended.Load(), "the execution does not leave the checkout behind")
			require.NotNil(t, run.result.Unprepared, run.result.Outcome.Summary)
			require.Equal(t, test.stage, run.result.Unprepared.Stage, run.result.Outcome.Summary)
			require.NotContains(t, run.result.Outcome.Summary, "git was killed")
			require.Zero(t, run.runtime.starts)
			requireNothingLeft(t, run)
		})
	}
}

// A changed input is the placing's own failure, which no cut of the checkout makes: it is the one
// said however early the create failed.
func TestAChangedInputIsSaidThoughTheCreateFailed(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.loseCreate = true
		runtime.shapeJob = func(assignment *execute.Assignment) {
			source := filepath.Join(runtime.t.TempDir(), "input")
			require.NoError(runtime.t, os.WriteFile(source, []byte("bytes"), 0o600))
			assignment.Inputs = []execute.Input{{Name: "0.test", Path: source, SHA256: shaOf("other bytes")}}
		}
		checkingOut(runtime, func(ctx context.Context, _ execute.Assignment, _ string) error {
			select {
			case <-ctx.Done(): // the create has failed
			case <-time.After(10 * time.Second):
				t.Error("the checkout was not cut")
			}
			return nil
		})
	})

	require.Equal(t, &model.Unprepared{Stage: model.PreparationChangedInput}, run.result.Unprepared, run.result.Outcome.Summary)
	requireNothingLeft(t, run)
}

// Where both fail of their own, the checkout's failure is the one said, as when it ran first; a
// checkout that panics is one that failed.
func TestTheCheckoutsOwnFailureIsSaid(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		checkout func() error
		says     string
	}{
		"an error": {func() error { return errors.New("the tree is gone") }, "the tree is gone"},
		"a panic":  {func() error { panic("no tree") }, "panic: no tree"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			failed := make(chan struct{})
			run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
				runtime.loseCreate, runtime.createTakes = true, 100*time.Millisecond
				checkingOut(runtime, func(context.Context, execute.Assignment, string) error {
					defer close(failed)
					return test.checkout()
				})
			})

			<-failed
			require.Equal(t, &model.Unprepared{Stage: model.PreparationCheckout}, run.result.Unprepared)
			require.Contains(t, run.result.Outcome.Summary, test.says)
			requireNothingLeft(t, run)
		})
	}
}

// Where both fail of their own the run names the checkout's failure; the runtime's is kept on the
// event, which nothing else records.
func TestTheRuntimesFailureBesideTheCheckoutsIsOnTheEvent(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, loseCreate: true, createTakes: 100 * time.Millisecond}
	refused := make(chan struct{})
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups, Logs: logsOf(t, data),
		Checkout: func(context.Context, execute.Assignment, string) error {
			defer close(refused)
			return errors.New("the tree is gone") // at once, long before the create fails and cuts
		},
	})
	require.NoError(t, err)
	event := wideevent.Begin(wideevent.EmitterFunc(func(*wideevent.Event) {}), "test")

	result := executor.Execute(wideevent.NewContext(t.Context(), event), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})

	<-refused
	require.NoError(t, result.Release(t.Context()))
	require.Contains(t, result.Outcome.Summary, "the tree is gone")
	fields := map[string]any{}
	for _, field := range event.Fields() {
		fields[field.Key] = field.Value
	}
	require.Contains(t, fields["execute.sandbox_error"], "deadline exceeded")
}
