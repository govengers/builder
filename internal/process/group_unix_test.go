//go:build unix

package process_test

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
)

// patience only ends a test that would otherwise hang; nothing waits for it to pass.
const patience = 2 * time.Minute

// gone waits until the process pid is dead: gone (ps finds no such process: exit status 1, no
// output and nothing on standard error), or a zombie its new parent has not reaped yet (a test
// that runs as a container's PID 1 reaps nobody). Any other answer of ps, its absence included,
// fails the test rather than passing as dead. A child that outlived its group would sleep for
// 300 s and stay alive well past the 30 s this waits. Liveness has no event to wait on, so it is
// looked at every 10 ms.
func gone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		command := exec.CommandContext(t.Context(), "ps", "-o", "stat=", "-p", strconv.Itoa(pid))
		var diagnostics strings.Builder
		command.Stderr = &diagnostics
		output, err := command.Output()
		state := strings.TrimSpace(string(output))
		var exited *exec.ExitError
		switch {
		case err == nil && strings.HasPrefix(state, "Z"):
			return
		case err == nil: // alive
		case errors.As(err, &exited) && exited.ExitCode() == 1 && state == "" && diagnostics.Len() == 0:
			return
		default:
			t.Fatalf("ps -p %d: %v (%q, %q)", pid, err, state, diagnostics.String())
		}
		if time.Now().After(deadline) {
			t.Fatalf("the child %d did not die with its group (%s)", pid, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAProgramInAGroupOfItsOwnLeavesNoChildBehind(t *testing.T) {
	t.Parallel()
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = reader.Close()
		_ = writer.Close()
	})
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		// The child holds the program's output open, as git gc's repack does: without the group's
		// kill, Run would wait for it until the wait delay (5 s) gives up. The shell reports the
		// child's pid on descriptor 3 once the child runs.
		_, err := process.Exec{}.Run(ctx, process.Invocation{
			Program: "sh", Arguments: []string{"-c", `sleep 300 & echo $! >&3; wait`}, ExtraFiles: []*os.File{writer}, OwnGroup: true,
		})
		ended <- err
	}()
	reported := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(reader).ReadString('\n') // the test's end closes the pipe
		reported <- line
	}()
	var child int
	select {
	case line := <-reported:
		child, err = strconv.Atoi(strings.TrimSpace(line))
		require.NoError(t, err, "the child's pid: %q", line)
	case err := <-ended:
		t.Fatalf("the program ended before its child ran: %v", err) // a failed start, never a hang
	case <-time.After(patience):
		t.Fatal("the program reported no child")
	}
	cancel()
	select {
	case err := <-ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(patience):
		t.Fatal("Run did not return after the cancel")
	}
	gone(t, child)
}

func TestAChildThatOutlivesItsLeaderIsKilledWithTheGroup(t *testing.T) {
	t.Parallel()
	// The leader exits at once and well; its child holds the output open and would sleep on.
	result, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "sh", Arguments: []string{"-c", "sleep 300 & echo $!; exit 0"}, OwnGroup: true})
	require.NoError(t, err)
	child, err := strconv.Atoi(strings.TrimSpace(string(result.Stdout)))
	require.NoError(t, err, "the child's pid: %q", result.Stdout)
	gone(t, child)
}
