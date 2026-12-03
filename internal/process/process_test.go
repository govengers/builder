package process_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/process"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestExecRunsAProgram(t *testing.T) {
	t.Parallel()
	result, err := process.Exec{}.Run(t.Context(), process.Invocation{
		Program: "sh", Arguments: []string{"-c", "cat; echo err >&2"}, Stdin: strings.NewReader("in"), Directory: t.TempDir(),
	})
	require.NoError(t, err)
	require.Equal(t, "in", string(result.Stdout))
	require.Equal(t, "err\n", string(result.Stderr))

	var output bytes.Buffer
	_, err = process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", "echo out; exit 3"}, Stdout: &output})
	require.Equal(t, 3, process.ExitCode(err))
	require.ErrorContains(t, err, "exit status 3")
	require.Equal(t, "out\n", output.String())

	_, err = process.Exec{}.Run(t.Context(), process.Invocation{Program: "a-program-that-is-not-there"})
	require.Error(t, err)
	require.Equal(t, -1, process.ExitCode(err))

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = process.Exec{}.Run(cancelled, process.Invocation{Program: "sh", Arguments: []string{"-c", "sleep 5"}})
	require.ErrorIs(t, err, context.Canceled)
}

func TestAProgramInAGroupOfItsOwnLeavesNoChildBehind(t *testing.T) {
	t.Parallel()
	started := filepath.Join(t.TempDir(), "started")
	require.NoError(t, syscall.Mkfifo(started, 0o600))
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		// The child holds the program's output open, as git gc's repack does: without the group's
		// kill, Run would wait for it until the wait delay (5 s) gives up.
		_, err := process.Exec{}.Run(ctx, process.Invocation{
			Program: "sh", Arguments: []string{"-c", `sleep 60 & echo started > "$0"; wait`, started}, OwnGroup: true,
		})
		ended <- err
	}()
	fifo, err := os.Open(started) //nolint:gosec // G304: the test's own FIFO
	require.NoError(t, err)
	_, err = io.ReadAll(fifo)
	require.NoError(t, err)
	require.NoError(t, fifo.Close())
	began := time.Now()
	cancel()
	require.ErrorIs(t, <-ended, context.Canceled)
	require.Less(t, time.Since(began), 3*time.Second, "the child died with its group, so nothing held the output open")
}

func TestAChildThatOutlivesItsLeaderIsKilledWithTheGroup(t *testing.T) {
	t.Parallel()
	began := time.Now()
	// The leader exits at once and well; its child holds the output open and would sleep on.
	_, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", "sleep 60 & exit 0"}, OwnGroup: true})
	require.NoError(t, err)
	require.Less(t, time.Since(began), 3*time.Second, "the child died with the group on the leader's exit, not after the 5 s wait")
}
