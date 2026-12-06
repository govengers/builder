//go:build docker

package docker

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/moby/moby/api/types/events"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/engine"
	agentexecute "github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// agentSide is an agent's executor on this daemon (W8f): its own Engine API client and event
// stream, the cgroups of the host, the runner built for the daemon's Linux.
type agentSide struct {
	executor *agentexecute.Executor
	engine   *engine.Engine
	imageID  string
	instance string
	data     string
	// afterReads runs after B88's reads of a container's cgroup, before the probe; nil runs nothing
	afterReads func(containerID string)
	// tree are files the checkout writes into every workspace beside tree.txt, by their path
	tree map[string]string
}

// newAgentSide wires an executor the way the agent does; dropOOM drops the runtime's oom events,
// as a daemon that never sends one (B88: 3 of 20 memory kills on Docker 28 came with neither).
func newAgentSide(t *testing.T, dropOOM bool) *agentSide {
	t.Helper()
	binaries := buildRunnerBinaries(t)
	socket, err := docker.EngineSocket(os.Environ())
	require.NoError(t, err)
	side := &agentSide{instance: "docker-suite-" + uuid.NewString(), data: sharedDirectory(t)}
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(side.data, "agent")})
	require.NoError(t, err)
	opened := make(chan struct{}, 1)
	var executor *agentexecute.Executor
	side.engine, err = engine.New(&engine.Options{
		Socket: socket, Instance: side.instance, Registerer: prometheus.NewRegistry(), Namespace: "builder",
		ContainerEvent: func(event events.Message) {
			switch {
			case event.Action == events.ActionDie:
				executor.ContainerDied(event.Actor.ID)
			case event.Action == events.ActionOOM && !dropOOM:
				executor.ContainerOOM(event.Actor.ID)
			}
		},
		Opened: func(reopened bool) {
			if reopened {
				go executor.Resync(context.Background())
			}
			select {
			case opened <- struct{}{}:
			default:
			}
		},
	})
	require.NoError(t, err)
	executor, err = agentexecute.New(agentexecute.Options{
		DataDirectory: side.data, Shutdown: context.Background(), Instance: side.instance, RunnerBinary: binaries.builder, Runtime: side.engine,
		Cgroups: readsThen{Cgroups: agentexecute.Cgroups{Root: "/sys/fs/cgroup"}, side: side}, Labels: map[string]string{"builder.test": "1"},
		Checkout: func(_ context.Context, assignment agentexecute.Assignment, workspace string) error {
			if filepath.IsLocal(assignment.Directory) { // the tree has the job's directory, a refused one it does not
				if err := os.MkdirAll(filepath.Join(workspace, assignment.Directory), 0o755); err != nil { //nolint:gosec // G301: the sandbox's user enters it
					return err
				}
			}
			// writable by uid 1000 whatever user runs the suite: only a read-only mount refuses a write
			for _, writable := range []string{workspace, filepath.Join(filepath.Dir(workspace), "outputs"), filepath.Join(filepath.Dir(workspace), "inputs")} {
				if err := os.Chmod(writable, 0o777); err != nil { //nolint:gosec // G302: the sandbox's user writes it, whatever user runs the suite
					return err
				}
			}
			if err := writableUppers(filepath.Dir(workspace)); err != nil {
				return err
			}
			for name, content := range side.tree {
				if err := os.MkdirAll(filepath.Join(workspace, filepath.Dir(name)), 0o777); err != nil { //nolint:gosec // G301: the sandbox's user writes below it
					return err
				}
				if err := os.WriteFile(filepath.Join(workspace, name), []byte(content), 0o644); err != nil { //nolint:gosec // G306: the sandbox's user reads it
					return err
				}
			}
			return os.WriteFile(filepath.Join(workspace, "tree.txt"), []byte("the run's tree\n"), 0o644) //nolint:gosec // G306: the sandbox's user reads it
		},
		Logs: logs, AgentImage: agentImage(t, binaries.builder),
	})
	require.NoError(t, err)
	side.executor = executor
	ctx, cancel := context.WithCancel(context.Background())
	watched := make(chan error, 1)
	go func() { watched <- side.engine.Watch(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-watched, context.Canceled)
		_ = side.engine.Close()
	})
	t.Cleanup(func() { side.requireNothingLeft(t) }) // runs before the stream ends
	// the work directories the releases moved there hold the kernel's root-owned work/work (B101): the
	// trash's one-shot container empties it before the engine closes and the data directory goes
	t.Cleanup(func() { require.NoError(t, executor.EmptyTrash(context.Background())) })
	select {
	case <-opened: // events of the first sandbox reach it
	case <-time.After(10 * time.Second):
		t.Fatal("the event stream did not open")
	}
	dockerCommand(t, "pull", "--quiet", image)
	side.imageID, err = side.engine.Digest(t.Context(), image)
	require.NoError(t, err)
	return side
}

// writableUppers makes the sandbox's upper directories of its overlay caches writable by the
// sandbox's uid 1000 whatever user runs the suite, as the agent's own uid 1000 does in production
// (B94): an overlay's root takes its upper's owner and mode.
func writableUppers(sandbox string) error {
	for _, cache := range model.SandboxCaches {
		if err := os.Chmod(filepath.Join(sandbox, "upper", cache.Name), 0o777); err != nil { //nolint:gosec // G302: see above
			return err
		}
	}
	return nil
}

// emptyUppersAsSandbox removes, as the sandbox's uid 1000, what the sandboxes below directory wrote
// into their overlay uppers (B94): the suite's own user may be another uid, which can neither chmod
// nor remove what uid 1000 made, as the agent's own uid 1000 can in production. Run before a release.
func emptyUppersAsSandbox(t *testing.T, directory string) {
	t.Helper()
	command := exec.CommandContext(context.Background(), "docker", "run", "--rm", "--user", "1000:1000", "--network", "none", //nolint:gosec // G204: the test's own directory
		"--volume", directory+":/directory", image, "sh", "-c", "find /directory/*/upper -mindepth 2 -type d -user 1000 -exec chmod u+rwx {} + ; rm -rf /directory/*/upper/*/* /directory/*/upper/*/.[!.]*")
	output, err := command.CombinedOutput()
	require.NoError(t, err, "empty the uppers below %s: %s", directory, output)
}

// readsThen is the host's cgroups, with the side's afterReads run after the oom_kill read, the
// last of B88's reads.
type readsThen struct {
	agentexecute.Cgroups
	side *agentSide
}

func (r readsThen) OOMKills(containerID string) (int64, error) {
	kills, err := r.Cgroups.OOMKills(containerID)
	if r.side.afterReads != nil {
		r.side.afterReads(containerID)
	}
	return kills, err
}

// execute runs the command as an assignment to its verdict and releases the sandbox, as the agent
// does once the verdict was saved and sent; it answers the run's log file.
func (s *agentSide) execute(t *testing.T, image string, timeout time.Duration, memory int64, command ...string) (agentexecute.Result, string) {
	t.Helper()
	return s.executeJob(t, agentexecute.Assignment{Image: image, Command: command, Timeout: timeout, Limits: agentexecute.Limits{Memory: memory}})
}

// executeIn is execute of command in directory below /workspace (B130), a minute's timeout and
// 256 MiB.
func (s *agentSide) executeIn(t *testing.T, directory string, command ...string) (agentexecute.Result, string) {
	t.Helper()
	return s.executeJob(t, agentexecute.Assignment{
		Image: s.imageID, Command: command, Timeout: time.Minute, Limits: agentexecute.Limits{Memory: 256 << 20}, Directory: directory,
	})
}

// executeJob runs job's image, command, timeout, memory and directory as a fresh assignment.
func (s *agentSide) executeJob(t *testing.T, job agentexecute.Assignment) (agentexecute.Result, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	assignment := agentexecute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: job.Image, Command: job.Command, Timeout: job.Timeout,
		Limits: agentexecute.Limits{CPUs: 1, Memory: job.Limits.Memory, Processes: 128, Tmpfs: job.Limits.Tmpfs}, Directory: job.Directory,
	}
	result := s.executor.Execute(ctx, assignment)
	require.NoError(t, result.Release(ctx))
	require.NoDirExists(t, filepath.Join(s.data, "agent", "sandboxes", assignment.Sandbox.String()), "the release removes the sandbox's directory")
	output, err := os.ReadFile(filepath.Join(s.data, "agent", "runs", assignment.ID.String(), "log"))
	if !errors.Is(err, os.ErrNotExist) {
		require.NoError(t, err)
	}
	require.Equal(t, int64(len(output)), result.LogBytes, "the result names the log file's length")
	return result, string(output)
}

// requireNothingLeft fails the test for a container or network of the instance left behind, and
// removes it.
func (s *agentSide) requireNothingLeft(t *testing.T) {
	t.Helper()
	filter := "label=builder.agent=" + s.instance
	ctx := context.Background() // the test's context ended before its cleanup
	containers, err := exec.CommandContext(ctx, "docker", "ps", "--all", "--quiet", "--filter", filter).Output()
	require.NoError(t, err)
	networks, err := exec.CommandContext(ctx, "docker", "network", "ls", "--quiet", "--filter", filter).Output()
	require.NoError(t, err)
	volumes, err := exec.CommandContext(ctx, "docker", "volume", "ls", "--quiet", "--filter", filter).Output()
	require.NoError(t, err)
	left := strings.Fields(string(containers) + " " + string(networks) + " " + string(volumes))
	for _, id := range left {
		_ = exec.CommandContext(ctx, "docker", "rm", "--force", id).Run()
		_ = exec.CommandContext(ctx, "docker", "network", "rm", id).Run()
		_ = exec.CommandContext(ctx, "docker", "volume", "rm", id).Run()
	}
	require.Empty(t, left, "the release removes the sandbox's container, volumes and network")
}

// The start check of B88 on this daemon: the systemd driver on cgroup v2, and a probe's cgroup at
// <root>/system.slice/docker-<id>.scope, read without leaving the probe behind.
func TestTheAgentsStartCheckProvesThisHostsCgroups(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	require.NoError(t, side.executor.ProveCgroups(t.Context(), side.imageID))
}

// A run end to end on the runtime: the workspace checked out, the output relayed, the status
// decided by B88's fast path, the sandbox removed at the release (B86 to B90).
func TestARunEndsByItsStatus(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)

	green, output := side.execute(t, side.imageID, time.Minute, 256<<20, "sh", "-c", `cat /workspace/tree.txt; id -u; echo "$HOME $CI $GOCACHE"`)
	require.Equal(t, model.VerdictGreen, green.Outcome.Verdict, green.Outcome.Summary)
	require.Equal(t, "the run's tree\n1000\n/home/builder true /cache/go-build\n", output)
	require.NotNil(t, green.Stages.Handoff, "the runner acknowledged the start")

	red, _ := side.execute(t, side.imageID, time.Minute, 256<<20, "sh", "-c", "exit 3")
	require.Equal(t, model.VerdictRed, red.Outcome.Verdict)
	require.Equal(t, 3, *red.Outcome.ExitCode)

	missing, _ := side.execute(t, side.imageID, time.Minute, 256<<20, "just", "check")
	require.Equal(t, model.VerdictErrored, missing.Outcome.Verdict)
	require.Contains(t, missing.Outcome.Summary, "the command did not start")
}

// An agent's sandbox mounts /tmp as a tmpfs of the configured size (B90): a program built there runs,
// and a job that fills it is red, not errored.
func TestAnAgentsSandboxTmpIsATmpfsOfItsSize(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	result, output := side.executeJob(t, agentexecute.Assignment{
		Image: side.imageID, Command: tmpfsJob, Timeout: time.Minute, Limits: agentexecute.Limits{Memory: 256 << 20, Tmpfs: 16 << 20},
	})
	require.Equal(t, model.VerdictRed, result.Outcome.Verdict, result.Outcome.Summary)
	require.Equal(t, 4, *result.Outcome.ExitCode)
	requireTmpfs(t, output, 16<<10)
}

// A command past its timeout is stopped and red (B88).
func TestARunPastItsTimeoutIsRed(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	result, _ := side.execute(t, side.imageID, time.Second, 256<<20, "sleep", "300")
	require.Equal(t, model.VerdictRed, result.Outcome.Verdict)
	require.Equal(t, "timed out after 1 s", result.Outcome.Summary)
}

// A job killed for memory is errored "killed for memory", with the runtime's oom event and without
// it: the cgroup's counter, or the runtime's OOMKilled when the kernel took the runner too (B88).
func TestARunKilledForMemoryIsErrored(t *testing.T) {
	t.Parallel()
	for _, dropOOM := range []bool{false, true} {
		side := newAgentSide(t, dropOOM)
		result, _ := side.execute(t, side.imageID, time.Minute, 32<<20, "sh", "-c", "tail /dev/zero; exit 0")
		require.Equal(t, model.VerdictErrored, result.Outcome.Verdict, "oom events dropped: %v", dropOOM)
		require.Equal(t, agentexecute.SummaryKilledForMemory, result.Outcome.Summary, "oom events dropped: %v", dropOOM)
	}
}

// An image's HEALTHCHECK never runs in a sandbox (B90): it would write the workspace.
func TestAnImagesHealthcheckNeverRuns(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	tag := "builder-test/healthcheck-" + uuid.NewString()[:8] + ":1"
	build := exec.CommandContext(t.Context(), "docker", "build", "--quiet", "--label", "builder.test=1", "--tag", tag, "-")
	build.Stdin = strings.NewReader("FROM " + image + "\nHEALTHCHECK --interval=1s --start-period=0s CMD touch /workspace/healthcheck-ran\n")
	built, err := build.CombinedOutput()
	require.NoError(t, err, string(built))
	t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rmi", "--force", tag).Run() })
	id, err := side.engine.Digest(t.Context(), tag)
	require.NoError(t, err)
	result, output := side.execute(t, id, time.Minute, 256<<20, "sh", "-c", "sleep 4; ls /workspace")
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	require.Equal(t, "tree.txt\n", output, "no health check wrote the workspace")
}

// A runner killed after `exited` and the reads, before its echo, takes B88's slow path and the
// reported status stands. The host kills PID 1 with SIGKILL from outside its namespace, the one
// way that ends the runner at that point deterministically; prlimit's RLIMIT_CPU, the job's own
// way, cannot fire there: the runner uses far less than its smallest step of 1 s.
func TestARunnerKilledAfterExitedKeepsTheReportedStatus(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	var order []string
	side.afterReads = func(containerID string) {
		order = append(order, "read")
		dockerCommand(t, "kill", "--signal", "KILL", containerID)
		dockerCommand(t, "wait", containerID)
		order = append(order, "killed")
	}
	began := time.Now()
	result, _ := side.execute(t, side.imageID, time.Minute, 256<<20, "sh", "-c", "exit 3")
	require.Equal(t, []string{"read", "killed"}, order, "the kill came after `exited` and the reads, before the probe")
	require.Equal(t, model.VerdictRed, result.Outcome.Verdict, result.Outcome.Summary)
	require.Equal(t, 3, *result.Outcome.ExitCode, "the reported status stands")
	require.NotNil(t, result.Stages.Command, "`exited` came")
	require.Less(t, time.Since(began), 25*time.Second, "the die event ended the slow path's wait, not its 30 s bound")
}

// A run named by its image's reference runs the id the lookup answered, and output past B71's
// bound is cut in the agent's log file, whose length the result names (B74, B89, B91).
func TestARunByReferenceWithALongLog(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	result, output := side.execute(t, image, time.Minute, 256<<20, "sh", "-c", "head -c 17000000 /dev/zero | tr '\\0' x; echo; echo the end")
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	require.Equal(t, side.imageID, result.Digest, "the id the reference was looked up to")
	require.Less(t, len(output), 17000000, "cut")
	require.Contains(t, output, "cut")
	require.True(t, strings.HasSuffix(output, "the end\n"), "the last mebibyte kept")
	require.NotNil(t, result.Stages.Image)
}

// A job reads its inputs, cannot write them (the mount is read-only: the directory itself is
// writable by uid 1000 here), and leaves outputs the agent copies after it exited,
// bounded as it copies (B123).
func TestAJobsInputsAndOutputsOnTheRuntime(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	input := filepath.Join(sharedDirectory(t), "plan.json")
	require.NoError(t, os.WriteFile(input, []byte(`{"patterns":["./..."]}`), 0o644)) //nolint:gosec // G306: the sandbox's user reads it
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	result := side.executor.Execute(ctx, agentexecute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: side.imageID, Timeout: time.Minute,
		Limits: agentexecute.Limits{CPUs: 1, Memory: 256 << 20, Processes: 128},
		Inputs: []agentexecute.Input{{Name: "plan.json", Path: input}},
		Command: []string{"sh", "-c", `cat /opt/builder/inputs/plan.json > /opt/builder/outputs/seen &&
			! touch /opt/builder/inputs/written 2>/dev/null && ! sh -c 'echo x >> /opt/builder/inputs/plan.json' 2>/dev/null &&
			head -c 2000 /dev/zero > /opt/builder/outputs/large`},
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	placed, err := os.ReadFile(input) //nolint:gosec // G304: the test's own file
	require.NoError(t, err)
	require.JSONEq(t, `{"patterns":["./..."]}`, string(placed), "the agent's file is unchanged: the mount refused the append")
	copied, err := agentexecute.CopyOutputs(ctx, result.Outputs, filepath.Join(t.TempDir(), "copied"), agentexecute.OutputBounds{Bytes: 1 << 20, Entries: 100})
	require.NoError(t, err)
	names := map[string]int64{}
	for _, output := range copied {
		names[output.Name()] = output.Size
	}
	require.Equal(t, map[string]int64{"seen": int64(len(`{"patterns":["./..."]}`)), "large": 2000}, names)
	_, err = agentexecute.CopyOutputs(ctx, result.Outputs, filepath.Join(t.TempDir(), "bounded"), agentexecute.OutputBounds{Bytes: 1000, Entries: 100})
	require.ErrorIs(t, err, agentexecute.ErrOutputsTooLarge)
	require.NoError(t, result.Release(ctx))
	require.NoDirExists(t, result.Outputs)
}

// A job runs in its directory below /workspace, and one the runner refuses is errored before
// anything runs (B130).
func TestAJobRunsInItsDirectoryOnTheRuntime(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	result, output := side.executeIn(t, "internal/service", "pwd")
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	require.Equal(t, "/workspace/internal/service\n", output)

	refused, _ := side.executeIn(t, "../etc", "pwd")
	require.Equal(t, model.VerdictErrored, refused.Outcome.Verdict)
	require.Contains(t, refused.Outcome.Summary, "the job's directory")
}

// agentImages are the agent's images the suite built, by its builder binary: one per process.
var agentImages sync.Map

// agentImage is an image that carries the builder binary as /builder, as the agent's own image does:
// the trash's one-shot container runs it (B101).
func agentImage(t *testing.T, builder string) string {
	t.Helper()
	if built, found := agentImages.Load(builder); found {
		return built.(string)
	}
	context := sharedDirectory(t)
	content, err := os.ReadFile(builder) //nolint:gosec // G304: the suite's own build
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(context, "builder"), content, 0o755)) //nolint:gosec // G306: the image runs it
	require.NoError(t, os.WriteFile(filepath.Join(context, "Dockerfile"), []byte("FROM "+image+"\nCOPY builder /builder\n"), 0o644)) //nolint:gosec // G306: docker reads it
	tag := "builder-agent-suite:" + uuid.NewString()
	dockerCommand(t, "build", "--quiet", "--tag", tag, context)
	actual, _ := agentImages.LoadOrStore(builder, tag)
	return actual.(string)
}

// Every cache is an overlay over the empty lower (B94): a run writes into /cache and reads it back,
// the next run of the project starts with it empty (nothing is promoted yet), and the release moves
// the work directories, with the kernel's work/work as root and mode 000, into the trash, which the
// one-shot container of the agent's image empties with CAP_DAC_OVERRIDE alone (B101, proof 18).
func TestTheCachesAreOverlaysAndTheTrashIsEmptiedByTheOneShot(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	written, output := side.execute(t, side.imageID, time.Minute, 256<<20, "sh", "-c",
		"echo kept > /cache/go-mod/entry && rm -f /cache/go-mod/absent; cat /cache/go-mod/entry; ls -A /cache/go-build | wc -l")
	require.Equal(t, model.VerdictGreen, written.Outcome.Verdict, written.Outcome.Summary+output)
	require.Equal(t, "kept\n0\n", output)
	again, output := side.execute(t, side.imageID, time.Minute, 256<<20, "sh", "-c", "test ! -e /cache/go-mod/entry && echo empty")
	require.Equal(t, model.VerdictGreen, again.Outcome.Verdict, again.Outcome.Summary+output)
	require.Equal(t, "empty\n", output, "an upper goes with its sandbox: nothing is promoted")

	trash := filepath.Join(side.data, "agent", "trash")
	entries, err := os.ReadDir(trash)
	require.NoError(t, err)
	require.Len(t, entries, 2, "both sandboxes' work directories")
	require.NoError(t, side.executor.EmptyTrash(t.Context()))
	entries, err = os.ReadDir(trash)
	require.NoError(t, err)
	require.Empty(t, entries, "emptied as uid 0 with CAP_DAC_OVERRIDE alone")
}
