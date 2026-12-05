package process_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/process"
)

func TestMain(m *testing.M) {
	// The test binary stands in for `server limit-exec` when the tests run it so.
	if status, handled := process.LimitExecMain(os.Args, os.Stderr); handled {
		os.Exit(status)
	}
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

func TestTheCapturedOutputIsBoundedOnBothStreams(t *testing.T) {
	t.Parallel()
	past := process.MaximumCaptured + 1<<20
	script := fmt.Sprintf("head -c %d /dev/zero; head -c %d /dev/zero >&2; exit 1", past, past)

	result, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", script}})

	var exitError *process.ExitError
	require.ErrorAs(t, err, &exitError)
	require.Len(t, result.Stdout, process.MaximumCaptured, "os/exec copies through Write, never a promoted ReadFrom")
	require.Len(t, result.Stderr, process.MaximumCaptured)
	require.Len(t, exitError.Stderr, process.MaximumCaptured)
}

func TestTheCapturingWriterHasNoReadFromThatWouldBypassItsBound(t *testing.T) {
	t.Parallel()
	_, readsFrom := process.CapturingWriter().(io.ReaderFrom)
	require.False(t, readsFrom, "io.Copy would call ReadFrom and never the bounded Write")
}
