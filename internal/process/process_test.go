package process_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	requireCut(t, result.Stderr, process.MaximumCaptured)
	require.Equal(t, string(result.Stderr), exitError.Stderr)
}

// requireCut requires a standard error kept to its bound: its first and last half, and the line
// between them that says what was cut.
func requireCut(t *testing.T, stderr []byte, bound int) {
	t.Helper()
	require.Contains(t, string(stderr), " bytes cut]\n")
	require.LessOrEqual(t, len(stderr), bound+64)
	require.Greater(t, len(stderr), bound)
}

func TestTheCapturingWriterHasNoReadFromThatWouldBypassItsBound(t *testing.T) {
	t.Parallel()
	_, readsFrom := process.CapturingWriter().(io.ReaderFrom)
	require.False(t, readsFrom, "io.Copy would call ReadFrom and never the bounded Write")
}

// A program that succeeds with more than is captured has not answered: its caller gets no shorter
// answer to work with.
func TestACutStandardOutputIsAnError(t *testing.T) {
	t.Parallel()
	script := fmt.Sprintf("head -c %d /dev/zero", process.MaximumCaptured+1)

	_, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", script}})

	require.ErrorIs(t, err, process.ErrOutputCut)
	whole, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", fmt.Sprintf("head -c %d /dev/zero", process.MaximumCaptured)}})
	require.NoError(t, err)
	require.Len(t, whole.Stdout, process.MaximumCaptured)
	_, err = process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", script}, Stdout: io.Discard})
	require.NoError(t, err, "a caller's own writer takes it all")
}

func TestAnInvocationBoundsItsStandardErrorBelowTheGeneralBound(t *testing.T) {
	t.Parallel()
	script := "head -c 200000 /dev/zero >&2; head -c 200000 /dev/zero; exit 1"

	result, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", script}, StderrBound: 64 << 10})

	require.Error(t, err)
	requireCut(t, result.Stderr, 64<<10)
	require.Len(t, result.Stdout, 200000, "standard output keeps the general bound")
}

func TestTheStandardErrorKeepsTheProgramsLastWordsPastTheBound(t *testing.T) {
	t.Parallel()
	script := "i=0; while [ $i -lt 3000 ]; do echo 'remote: counting objects, a line of the origin'; i=$((i+1)); done >&2; " +
		"echo 'fatal: Out of memory, malloc failed' >&2; exit 128"

	_, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", script}, StderrBound: 64 << 10})

	var exitError *process.ExitError
	require.ErrorAs(t, err, &exitError)
	require.Contains(t, exitError.Stderr, "remote: counting objects", "the first half stays")
	require.True(t, strings.HasSuffix(exitError.Stderr, "fatal: Out of memory, malloc failed\n"), "the last words stay")
	require.True(t, strings.HasSuffix(exitError.Error(), "fatal: Out of memory, malloc failed"), "the error's text is the end")
}

func TestAStandardErrorWithinTheBoundIsKeptWhole(t *testing.T) {
	t.Parallel()
	_, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", "echo one >&2; echo two >&2; exit 1"}, StderrBound: 64 << 10})

	var exitError *process.ExitError
	require.ErrorAs(t, err, &exitError)
	require.Equal(t, "one\ntwo\n", exitError.Stderr)
}

func TestAnExitErrorsTextCarriesTheEndOfItsStandardError(t *testing.T) {
	t.Parallel()
	stderr := strings.Repeat("remote: counting objects\n", 400) + "fatal: the reason\n"
	exitError := &process.ExitError{Program: "git", Argument: "fetch", Code: 128, Stderr: stderr}

	text := exitError.Error()

	require.Less(t, len(text), 1200)
	require.True(t, strings.HasSuffix(text, "fatal: the reason"), text)
	require.Contains(t, text, "bytes before]")
	require.Equal(t, "git fetch: exit status 128: short", (&process.ExitError{Program: "git", Argument: "fetch", Code: 128, Stderr: "short\n"}).Error())
}

func TestAnInterruptedProgramIsAskedToEndAndCleansUp(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	script := "trap 'rm -f held.lock; exit 143' TERM; touch held.lock; while :; do sleep 0.05; done"
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	_, err := process.Exec{}.Run(ctx, process.Invocation{Program: "sh", Arguments: []string{"-c", script}, Directory: directory, Interrupt: true})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoFileExists(t, filepath.Join(directory, "held.lock"), "SIGTERM let the program remove its lock file")
}

func TestAStandardErrorsCaptureHoldsItsBoundWhateverIsWritten(t *testing.T) {
	t.Parallel()
	held := process.HeldAfter(64<<10, 100<<20)

	require.Less(t, held, 4*(64<<10), "100 MiB written, the tail trimmed as it is written")
}
