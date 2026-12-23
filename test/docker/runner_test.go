//go:build docker

package docker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runner/protocol"
	"github.com/govengers/builder/internal/runner/runnertest"
)

// runnerBinaries are the builder binary, whose `builder runner` is PID 1 of every sandbox here,
// and the hostile job runnerjob (test/runnerjob), both built for the daemon's Linux.
type runnerBinaries struct {
	builder, job string
}

// TestTheRunnerAsPIDOneOfASandbox runs `builder runner` the way the agent will (design B87, B90):
// the binary mounted read-only, PID 1 under uid 1000 with every capability dropped,
// no-new-privileges, limits, no health check, the socket's directory mounted read-only. The
// image is the small alpine, not the sandbox image, and proves the same: what the runner relies
// on and what a job can try against it are the kernel's and the runtime's (the pid namespace,
// uid 1000 without capabilities, no-new-privileges, Docker's default seccomp profile, the
// limits), all set by these flags and none by the image; the runner reads nothing of the image
// but the shell and PATH of the jobs here, and the hostile job is a static binary mounted in.
func TestTheRunnerAsPIDOneOfASandbox(t *testing.T) {
	t.Parallel()
	binaries := buildRunnerBinaries(t)

	t.Run("every signal from a sibling leaves it alive and reaping", func(t *testing.T) {
		t.Parallel()
		agent, sandbox := startSandbox(t, binaries)
		_, output, exited := agent.Run(protocol.Job{Command: []string{"/opt/test/runnerjob", "signals"}})
		require.Equal(t, 0, exited.Status, output)
		require.Contains(t, output, "PID 1 took every signal from 1 to 64 and still reaps")
		agent.Probe(1)
		agent.Send(protocol.Release{})
		require.Equal(t, "0", sandbox.wait(t), "the runner exits 0 on release and the container ends")
	})

	t.Run("orphans, zombies and a descendant holding the pipe are gone before exited", func(t *testing.T) {
		t.Parallel()
		agent, sandbox := startSandbox(t, binaries)
		begun := time.Now()
		_, output, exited := agent.Run(runnertest.Shell(`for i in 1 2 3; do (sh -c 'exit 0' &); done; (sleep 300 &); echo done`))
		require.Less(t, time.Since(begun), 5*time.Second)
		require.Equal(t, "done\n", output)
		require.Zero(t, exited.Status)
		require.Zero(t, exited.Signal)
		require.False(t, exited.Cut, "the drain reached the pipe's end: nothing was cut")
		require.Equal(t, 1, exited.Evidence.Processes, "the runner read itself alone in its cgroup")
		require.Zero(t, exited.Evidence.OOMKills, "no kill (B148)")
		// What the host's cgroup tells differs: each counter is measured or unknown.
		for _, counter := range reflect.ValueOf(exited.Evidence.Load).Fields() {
			require.GreaterOrEqual(t, counter.Int(), int64(protocol.Unknown))
		}
		require.Equal(t, 1, sandbox.processes(t), "only the runner is left, which B88's read relies on")
		agent.Probe(2)
		agent.Send(protocol.Release{})
		require.Equal(t, "0", sandbox.wait(t))
	})

	t.Run("a job that ignores SIGTERM is killed after the grace", func(t *testing.T) {
		t.Parallel()
		agent, _ := startSandbox(t, binaries)
		agent.Send(runnertest.Shell(`trap '' TERM; echo ready; while :; do sleep 1; done`))
		runnertest.Expect[protocol.Started](agent)
		require.Equal(t, protocol.Output("ready\n"), runnertest.Expect[protocol.Output](agent))
		agent.Send(protocol.Stop{GraceSeconds: 1})
		_, exited := agent.Collect()
		require.Equal(t, 9, exited.Signal)
		require.Equal(t, 137, exited.Status)
	})

	t.Run("a job can neither trace PID 1 nor reach the socket after the handshake", func(t *testing.T) {
		t.Parallel()
		agent, _ := startSandbox(t, binaries)
		_, output, exited := agent.Run(protocol.Job{Command: []string{"/opt/test/runnerjob", "intrude"}})
		require.Equal(t, 0, exited.Status, output)
		require.NotContains(t, output, "ALLOWED")
		require.Contains(t, output, "refused: ptrace attach to PID 1")
		require.Contains(t, output, "refused: connect to the agent's socket")
	})

	t.Run("the command inherits no ignored or blocked signal and only the job's variables", func(t *testing.T) {
		t.Parallel()
		agent, _ := startSandbox(t, binaries)
		job := runnertest.Shell(`grep -E '^Sig(Ign|Blk)' /proc/self/status; echo "$BUILDER_RUN_ID $(id -u):$(id -g) $(pwd)"`)
		job.Environment = []string{"BUILDER_RUN_ID=0193"}
		_, output, exited := agent.Run(job)
		require.Equal(t, 0, exited.Status, output)
		require.Equal(t, "SigBlk:\t0000000000000000\nSigIgn:\t0000000000000000\n0193 1000:1000 /workspace\n", output)
	})

	t.Run("the fault signals the runner ignores keep their default in the job", func(t *testing.T) {
		t.Parallel()
		agent, _ := startSandbox(t, binaries)
		_, output, exited := agent.Run(runnertest.Shell(runnertest.FaultSignalsScript))
		require.Equal(t, 0, exited.Status, output)
		require.Equal(t, runnertest.FaultSignalsOutput, output, "an ignored signal would neither end a shell nor be trappable in it")
	})

	t.Run("a command that dies of SIGSEGV reports it", func(t *testing.T) {
		t.Parallel()
		agent, _ := startSandbox(t, binaries)
		_, _, exited := agent.Run(runnertest.Shell(`kill -SEGV $$`))
		require.Equal(t, 11, exited.Signal)
		require.Equal(t, 139, exited.Status)
	})

	t.Run("the command inherits only its standard descriptors", func(t *testing.T) {
		t.Parallel()
		agent, _ := startSandbox(t, binaries)
		_, output, exited := agent.Run(runnertest.Shell(runnertest.DescriptorsScript))
		require.Equal(t, 0, exited.Status, output)
		require.Equal(t, runnertest.DescriptorsOutput, output)
	})

	t.Run("a command that traces itself and stops is not an end", func(t *testing.T) {
		t.Parallel()
		agent, sandbox := startSandbox(t, binaries)
		agent.Send(protocol.Job{Command: []string{"/opt/test/runnerjob", "traceme"}})
		runnertest.Expect[protocol.Started](agent)
		require.Eventually(t, func() bool { return sandbox.hasStopped(t, "runnerjob") }, 30*time.Second, 50*time.Millisecond,
			"the runner detached its tracee, which stays stopped")
		agent.Probe(3) // the runner goes on meanwhile
		agent.Send(protocol.Stop{GraceSeconds: 30})
		_, exited := agent.Collect()
		require.Equal(t, 15, exited.Signal, "stop continued it after SIGTERM")
	})

	t.Run("processes forking as the command ends are all gone before exited", func(t *testing.T) {
		t.Parallel()
		agent, sandbox := startSandbox(t, binaries)
		_, _, exited := agent.Run(runnertest.Shell(`(while :; do (sleep 100 &); done) & (while :; do (sleep 100 &); done) & sleep 0.3; exit 0`))
		require.Equal(t, 0, exited.Status)
		require.Equal(t, 1, sandbox.processes(t), "the kill was repeated until nothing was left")
	})

	t.Run("the agent's connection ending kills the job and ends the sandbox", func(t *testing.T) {
		t.Parallel()
		agent, sandbox := startSandbox(t, binaries)
		agent.Send(runnertest.Shell(`sleep 300`))
		runnertest.Expect[protocol.Started](agent)
		agent.Close()
		require.Equal(t, "1", sandbox.wait(t), "B86: the runner kills every process of its sandbox and exits")
	})
}

func buildRunnerBinaries(t *testing.T) runnerBinaries {
	t.Helper()
	directory := sharedDirectory(t)
	binaries := runnerBinaries{builder: filepath.Join(directory, "builder"), job: filepath.Join(directory, "runnerjob")}
	for output, pkg := range map[string]string{binaries.builder: "github.com/govengers/builder/cmd/builder", binaries.job: "github.com/govengers/builder/test/runnerjob"} {
		build := exec.CommandContext(t.Context(), "go", "build", "-trimpath", "-o", output, pkg)
		build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+runtime.GOARCH)
		combined, err := build.CombinedOutput()
		require.NoError(t, err, string(combined))
	}
	return binaries
}

// sharedDirectory is a directory the sandbox's user 1000 may enter, whatever user runs the suite.
func sharedDirectory(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("", "builder-runner-test-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(directory)) })
	require.NoError(t, os.Chmod(directory, 0o755)) //nolint:gosec // G302: the sandbox's user enters it
	return directory
}

// sandbox is one container whose PID 1 is the runner.
type sandbox struct {
	name string
}

func startSandbox(t *testing.T, binaries runnerBinaries) (*runnertest.Agent, sandbox) {
	t.Helper()
	directory := sharedDirectory(t)
	socketDirectory, workspace := filepath.Join(directory, "socket"), filepath.Join(directory, "workspace")
	require.NoError(t, os.Mkdir(socketDirectory, 0o755)) //nolint:gosec // G301: the sandbox's user enters it
	require.NoError(t, os.Mkdir(workspace, 0o777))       //nolint:gosec // G301: the sandbox's user writes it
	require.NoError(t, os.Chmod(workspace, 0o777))       //nolint:gosec // G302: the umask must not keep the sandbox's user out
	agent := runnertest.Listen(t, filepath.Join(socketDirectory, "agent.sock"))
	created := sandbox{name: "builder-runner-test-" + uuid.NewString()}
	t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rm", "--force", created.name).Run() }) // gone already after a release
	t.Cleanup(func() { created.report(t) })                                                                            // runs before the removal above
	run := exec.CommandContext(t.Context(), "docker", "run", "--detach", "--name", created.name, "--label", "builder.test=1",
		"--user", "1000:1000", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--pids-limit", "256", "--cpus", "1", "--memory", "256m", "--memory-swap", "256m", "--no-healthcheck", "--network", "none",
		"--volume", binaries.builder+":/opt/builder/builder:ro",
		"--volume", binaries.job+":/opt/test/runnerjob:ro",
		"--volume", socketDirectory+":/run/builder:ro",
		"--volume", workspace+":/workspace",
		"--workdir", "/workspace",
		"--entrypoint", "/opt/builder/builder", image, "runner")
	output, err := run.CombinedOutput()
	require.NoError(t, err, string(output))
	hello := agent.Accept()
	require.Equal(t, 1, hello.PID, "the runner is PID 1")
	return agent, created
}

// report logs, for a failed test, the runner's standard error (its only report of a failure,
// cmd/builder runRunner) and how its container ended, as far as the runtime still has them.
func (s sandbox) report(t *testing.T) {
	t.Helper()
	if !t.Failed() {
		return
	}
	logs, err := exec.CommandContext(context.Background(), "docker", "logs", s.name).CombinedOutput()
	t.Logf("docker logs %s (%v):\n%s", s.name, err, logs)
	state, err := exec.CommandContext(context.Background(), "docker", "inspect", "--format",
		"status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} error={{.State.Error}}", s.name).CombinedOutput()
	t.Logf("docker inspect %s (%v): %s", s.name, err, state)
}

// wait is the container's exit code once it ended.
func (s sandbox) wait(t *testing.T) string {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "docker", "wait", s.name).CombinedOutput()
	require.NoError(t, err, string(output))
	return strings.TrimSpace(string(output))
}

// processes counts the container's processes as the runtime sees them (docker top: no process
// joins the sandbox to look).
func (s sandbox) processes(t *testing.T) int {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "docker", "top", s.name, "-o", "pid").CombinedOutput()
	require.NoError(t, err, string(output))
	return len(strings.Fields(string(output))) - 1 // the header PID
}

// hasStopped says whether a process of that command name is in a group stop (T), not a trace stop (t).
// A look that runs out of its 10 s answers false, a look again: docker top took 16 to 20 s on a
// loaded host, and the Eventually that looks with it decides; a hung look never outlives it.
func (s sandbox) hasStopped(t *testing.T, name string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", "top", s.name, "-o", "pid,stat,comm").CombinedOutput()
	if ctx.Err() != nil {
		return false
	}
	require.NoError(t, err, string(output))
	for line := range strings.Lines(string(output)) {
		fields := strings.Fields(line)
		if len(fields) == 3 && fields[2] == name && strings.HasPrefix(fields[1], "T") {
			return true
		}
	}
	return false
}
