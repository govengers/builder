package git_test

import (
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/process"
)

// argumentsRunner notes the arguments of every git it runs.
type argumentsRunner struct {
	mutex sync.Mutex
	calls [][]string
}

func (r *argumentsRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	r.mutex.Lock()
	r.calls = append(r.calls, invocation.Arguments)
	r.mutex.Unlock()
	return process.Exec{}.Run(ctx, invocation)
}

// With standbys every git that writes a project's repository syncs its refs and loose objects
// too (B167); without them git's own configuration is unchanged.
func TestTheWritesOfARepositoryReachTheDiskWithStandbysAlone(t *testing.T) {
	const synced = "core.fsync=committed,loose-object,reference"
	for name, standbys := range map[string]bool{"with standbys": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			runner := &argumentsRunner{}
			repositories, err := git.New(&git.Options{Runner: runner, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20, KeepPacks: standbys})
			require.NoError(t, err)
			require.NoError(t, repositories.Prepare())
			project, run := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
			caller := newCheckout(t)
			caller.write("main.go", "package main\n")
			commit := caller.snapshot()
			require.NoError(t, repositories.Ensure(t.Context(), project))
			caller.git("push", "--quiet", repositories.Path(project), commit+":refs/runs/"+run.String())
			var body strings.Builder
			_, err = repositories.PackOf(t.Context(), project, run, commit, &body)
			require.NoError(t, err)
			other := uuid.Must(uuid.NewV7())

			require.NoError(t, repositories.Replay(t.Context(), other, run, commit, io.Reader(strings.NewReader(body.String()))))
			snapshot, err := repositories.Snapshot(t.Context(), other, run)
			require.NoError(t, err)
			require.NoError(t, repositories.Accept(t.Context(), other, run, snapshot, true))

			for _, writer := range []string{"receive-pack", "update-ref", "hash-object"} {
				var writes int
				for _, arguments := range runner.calls {
					if slices.Contains(arguments, writer) {
						writes++
						require.Equal(t, standbys, slices.Contains(arguments, synced), "%s: %v", writer, arguments)
					}
				}
				require.Positive(t, writes, writer)
			}
		})
	}
}
