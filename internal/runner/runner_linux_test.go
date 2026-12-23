//go:build linux

package runner_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runner"
	"github.com/govengers/builder/internal/runner/protocol"
	"github.com/govengers/builder/internal/runner/runnertest"
	"github.com/govengers/builder/internal/testprocess"
)

// The runner under test is this test binary started again as a child process: a subreaper
// (PR_SET_CHILD_SUBREAPER), so the job's orphans become its children as they would become PID
// 1's, with an Others that kills its descendants instead of kill(-1), which outside a pid
// namespace would reach every process of the user. The test plays the agent on a real unix
// socket. PID 1's own semantics (signals the kernel drops for a namespace's init, kill(-1)) are
// proved by the container tests (test/docker, runner_test.go).
const (
	variableBrokenScore = "RUNNER_TEST_BROKEN_SCORE"
	variableInherit     = "RUNNER_TEST_INHERITS_IGNORED"
	variableSocket      = "BUILDER_RUNNER_TEST_SOCKET"
	variableDrain       = "BUILDER_RUNNER_TEST_DRAIN"
	variableSpare       = "BUILDER_RUNNER_TEST_SPARE"
	variableWrite       = "BUILDER_RUNNER_TEST_WRITE"
	// variableJob makes this test binary one of the jobs below instead of a runner or the tests.
	variableJob = "BUILDER_RUNNER_TEST_JOB"
)

// init keeps the main goroutine on the main thread, the leader, when this binary runs as a job:
// init runs there, and TraceMeIsAllowed and TraceMeAndStop must trace that thread (a traced thread
// that is not the leader leaves a zombie only its tracer reaps).
func init() { //nolint:gochecknoinits // only init runs on the main thread, before main may move
	if os.Getenv(variableJob) != "" {
		runtime.LockOSThread()
	}
}

func TestMain(m *testing.M) {
	switch os.Getenv(variableJob) {
	case "traceme":
		os.Exit(runnertest.TraceMeAndStop())
	case "traceme-allowed":
		os.Exit(runnertest.TraceMeIsAllowed())
	case "sleep":
		os.Exit(runnertest.Sleep())
	case "write":
		os.Exit(runnertest.WriteForever())
	case "starts":
		os.Exit(startsAsTheRunnerDoes())
	}
	if os.Getenv(variableInherit) != "" {
		os.Exit(execAsAStarterThatIgnores())
	}
	if socket := os.Getenv(variableSocket); socket != "" {
		os.Exit(runAsRunner(socket))
	}
	os.Exit(m.Run())
}

const prSetChildSubreaper = 36

func runAsRunner(socket string) int {
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0); errno != 0 {
		_, _ = fmt.Fprintln(os.Stderr, "subreaper:", errno)
		return 2
	}
	score, err := runner.Harden()
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "harden:", err)
		return 2
	}
	if os.Getenv(variableBrokenScore) != "" {
		if err := score.Break(); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, "break:", err)
			return 2
		}
	}
	connection, err := (&net.Dialer{}).DialContext(context.Background(), "unix", socket)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "dial:", err)
		return 2
	}
	drain, _ := strconv.Atoi(os.Getenv(variableDrain))
	write, _ := strconv.Atoi(os.Getenv(variableWrite))
	workspace, _ := os.Getwd()
	sandboxRunner, err := runner.New(&runner.Options{
		Connection:  connection,
		Directory:   workspace,
		Environment: append(os.Environ(), "CONTAINER=fixed", "SHARED=container"),
		Others:      descendantKiller{root: os.Getpid(), spared: os.Getenv(variableSpare)},
		OOMScore:    score,
		DrainBound:  time.Duration(drain) * time.Millisecond,
		WriteBound:  time.Duration(write) * time.Millisecond,
	})
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "new:", err)
		return 2
	}
	if err := sandboxRunner.Run(context.Background()); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "run:", err)
		return 1
	}
	return 0
}

// descendantKiller kills every descendant of root, as kill(-1) does for PID 1. A process whose
// command name is spared plays one in uninterruptible sleep: it is counted, never killed.
type descendantKiller struct {
	root   int
	spared string
}

func (k descendantKiller) Kill() (bool, error) {
	found := false
	for _, process := range descendants(k.root) {
		found = true
		if process.name != k.spared {
			_ = syscall.Kill(process.pid, syscall.SIGKILL) // ESRCH: it ended meanwhile
		}
	}
	return found, nil
}

type processEntry struct {
	pid, parent int
	name, state string
}

// descendants reads /proc for every process below root, zombies included.
func descendants(root int) []processEntry {
	entries, _ := os.ReadDir("/proc")
	byParent := map[int][]processEntry{}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		stat, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "stat"))
		if err != nil {
			continue
		}
		open, closing := bytes.IndexByte(stat, '('), bytes.LastIndexByte(stat, ')')
		if open < 0 || closing < open {
			continue
		}
		fields := strings.Fields(string(stat[closing+1:]))
		if len(fields) < 2 {
			continue
		}
		parent, _ := strconv.Atoi(fields[1])
		byParent[parent] = append(byParent[parent], processEntry{pid: pid, parent: parent, name: string(stat[open+1 : closing]), state: fields[0]})
	}
	var found []processEntry
	queue := []int{root}
	for len(queue) > 0 {
		for _, child := range byParent[queue[0]] {
			found = append(found, child)
			queue = append(queue, child.pid)
		}
		queue = queue[1:]
	}
	return found
}

// testAgent is the test's side of the socket and the runner's process.
type testAgent struct {
	*runnertest.Agent
	t       *testing.T
	process *exec.Cmd
	exited  chan error
	stderr  *lockedBuffer // the runner's own standard error, also passed on to the test binary's
}

// lockedBuffer is a buffer the runner's process writes and the test reads.
type lockedBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

type runnerSettings struct {
	inheritsIgnored bool // its starter ignores and blocks every signal it can
	brokenScore     bool // no write of the runner's oom_score_adj takes
	drain           time.Duration
	write           time.Duration
	spared          string
	inherited       *os.File // a descriptor the runner's starter leaves open to it, without close-on-exec
}

func startRunner(t *testing.T, settings runnerSettings) *testAgent {
	t.Helper()
	directory, err := os.MkdirTemp("", "runner") // short: a socket's path has at most 107 bytes
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(directory)) })
	socket := filepath.Join(directory, "agent.sock")
	peer := runnertest.Listen(t, socket)
	process := exec.CommandContext(context.WithoutCancel(t.Context()), os.Args[0], "-test.run=^$") //nolint:gosec // G702: this test binary, started again as the runner
	process.Dir = directory
	// GORACE: a binary built with -race sleeps 1 s before it exits unless told otherwise
	process.Env = append(os.Environ(), "GORACE=atexit_sleep_ms=0", variableSocket+"="+socket, variableDrain+"="+strconv.Itoa(int(settings.drain/time.Millisecond)), variableSpare+"="+settings.spared, variableWrite+"="+strconv.Itoa(int(settings.write/time.Millisecond)))
	if settings.inheritsIgnored {
		process.Env = append(process.Env, variableInherit+"=1")
	}
	if settings.brokenScore {
		process.Env = append(process.Env, variableBrokenScore+"=1")
	}
	stderr := &lockedBuffer{}
	process.Stderr = io.MultiWriter(os.Stderr, stderr) // the parallel tests' runners share os.Stderr: each keeps its own too
	if settings.inherited != nil {
		process.ExtraFiles = []*os.File{settings.inherited}
	}
	require.NoError(t, process.Start())
	exited := make(chan error, 1)
	go func() { exited <- process.Wait() }()
	t.Cleanup(func() {
		_ = process.Process.Kill() // a runner a failed test left behind
		err := <-exited            // killed or ended, the test is over
		t.Log("the runner ended:", err)
	})
	hello := peer.Accept()
	require.Equal(t, process.Process.Pid, hello.PID)
	return &testAgent{Agent: peer, t: t, process: process, exited: exited, stderr: stderr}
}

// waitForExit is the runner's own exit status, after the release or the connection's end.
func (a *testAgent) waitForExit() int {
	a.t.Helper()
	select {
	case err := <-a.exited:
		a.exited <- err // the cleanup waits again
		var exitError *exec.ExitError
		if errors.As(err, &exitError) {
			return exitError.ExitCode()
		}
		require.NoError(a.t, err)
		return 0
	case <-time.After(20 * time.Second):
		a.t.Fatal("the runner did not exit")
		return -1
	}
}

func TestTheRunnerReportsTheCommandsOutputAndStatusThenWaitsForRelease(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	started, output, exited := agent.Run(runnertest.Shell(`echo out; echo err >&2; exit 3`))
	require.Positive(t, started.PID)
	require.False(t, started.At.IsZero())
	require.Equal(t, "out\nerr\n", output, "standard output and error share one pipe, in order")
	require.Equal(t, protocol.Exited{Status: 3, At: exited.At, Evidence: unread}, exited, "it was told of no cgroup")
	require.False(t, exited.At.Before(started.At))

	agent.Send(protocol.Probe{Nonce: 7})
	require.Equal(t, protocol.Echo{Nonce: 7}, runnertest.Expect[protocol.Echo](agent.Agent), "B88: the probe is answered after exited")
	agent.Send(protocol.Stop{GraceSeconds: 1})
	agent.Send(protocol.Probe{Nonce: 8})
	require.Equal(t, protocol.Echo{Nonce: 8}, runnertest.Expect[protocol.Echo](agent.Agent), "a late stop changes nothing")
	agent.Send(protocol.Release{})
	require.Equal(t, 0, agent.waitForExit())
}

func TestACommandEndedByASignalReportsIt(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	_, _, exited := agent.Run(runnertest.Shell(`kill -9 $$`))
	require.Equal(t, 137, exited.Status)
	require.Equal(t, 9, exited.Signal)
}

// startsAsTheRunnerDoes hardens this process as a runner and starts, 500 times over, a shell that
// forks first thing: the shell and its child are at 1000, this process is back at its own value.
func startsAsTheRunnerDoes() int {
	const path, starts = "/proc/self/oom_score_adj", 500
	own, err := os.ReadFile(path)
	if err != nil {
		_, _ = fmt.Println(err)
		return 2
	}
	score, err := runner.Harden()
	if err != nil {
		_, _ = fmt.Println("harden:", err)
		return 2
	}
	for number := range starts {
		output, err := runner.StartAndRead(score, "sh", "-c", "cat "+path+" & wait; cat /proc/$$/oom_score_adj")
		after, readErr := os.ReadFile(path)
		if err != nil || readErr != nil || output != "1000\n1000\n" || string(after) != string(own) {
			_, _ = fmt.Printf("start %d: output %q, error %v; the starter %q (was %q), error %v\n", number, output, err, after, own, readErr)
			return 1
		}
	}
	return 0
}

// The kernel takes the job before the runner when the sandbox is out of memory (B87), from the
// command's first instruction.
func TestEveryProcessOfTheJobIsKilledForMemoryBeforeTheRunner(t *testing.T) {
	t.Parallel()
	process := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$") //nolint:gosec // G702: this test binary, started again as a starter
	process.Env = append(os.Environ(), "GORACE=atexit_sleep_ms=0", variableJob+"=starts")
	output, err := process.CombinedOutput()
	require.NoError(t, err, string(output))
}

// A score the runner cannot write is told in the run's log and fails nothing.
func TestAJobRunsWhenTheRunnersScoreCannotBeWritten(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{brokenScore: true})
	_, output, exited := agent.Run(runnertest.Shell(`echo ran`))
	require.Equal(t, 0, exited.Status)
	require.Contains(t, output, "builder runner: the job is not killed before the runner: ")
	require.Contains(t, output, "ran\n")
}

// execAsAStarterThatIgnores executes this binary again as the runner, with every signal ignored
// and blocked that can be: what a container runtime may hand a sandbox's first process.
func execAsAStarterThatIgnores() int {
	runtime.LockOSThread() // execve keeps the calling thread's mask
	for number := 1; number <= 64; number++ {
		signal := syscall.Signal(number)
		if signal == syscall.SIGKILL || signal == syscall.SIGSTOP {
			continue
		}
		if err := runner.IgnoreInKernel(signal); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, "ignore:", signal, err)
			return 2
		}
	}
	all := ^uint64(0)
	if _, _, errno := syscall.RawSyscall6(syscall.SYS_RT_SIGPROCMASK, 0 /* SIG_BLOCK */, uintptr(unsafe.Pointer(&all)), 0, 8, 0, 0); errno != 0 { //nolint:gosec // G103: the kernel's sigset_t
		_, _ = fmt.Fprintln(os.Stderr, "block:", errno)
		return 2
	}
	environment := slices.DeleteFunc(os.Environ(), func(variable string) bool { return strings.HasPrefix(variable, variableInherit+"=") })
	err := syscall.Exec("/proc/self/exe", os.Args, environment) //nolint:gosec // G204: this test binary
	_, _ = fmt.Fprintln(os.Stderr, "exec:", err)
	return 2
}

// The job starts with no signal ignored or blocked, whatever the runner inherited (B87).
func TestTheJobInheritsNoIgnoredOrBlockedSignal(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{inheritsIgnored: true})
	_, output, exited := agent.Run(protocol.Job{Command: []string{"grep", "-E", "^Sig(Blk|Ign):", "/proc/self/status"}, Environment: []string{}})
	require.Equal(t, 0, exited.Status, output)
	require.Equal(t, "SigBlk:\t0000000000000000\nSigIgn:\t0000000000000000\n", output)
}

func TestTheJobsEnvironmentIsAddedForTheCommandAlone(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	agent.Send(protocol.Probe{Nonce: 1})
	require.Equal(t, protocol.Echo{Nonce: 1}, runnertest.Expect[protocol.Echo](agent.Agent), "a probe before the job is answered")
	job := runnertest.Shell(`echo "$CONTAINER $SHARED $BUILDER_RUN_ID $(pwd)"`)
	job.Environment = []string{"BUILDER_RUN_ID=0193", "SHARED=job"}
	_, output, exited := agent.Run(job)
	require.Equal(t, 0, exited.Status)
	require.Equal(t, "fixed job 0193 "+agent.process.Dir+"\n", output, "the job's variable wins over the container's of the same name")
}

func TestTheFaultSignalsTheRunnerIgnoresKeepTheirDefaultInTheJob(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	_, output, exited := agent.Run(runnertest.Shell(runnertest.FaultSignalsScript))
	require.Equal(t, 0, exited.Status, output)
	require.Equal(t, runnertest.FaultSignalsOutput, output)

	segfault := startRunner(t, runnerSettings{})
	_, _, exited = segfault.Run(runnertest.Shell(`kill -SEGV $$`))
	require.Equal(t, protocol.Exited{Status: 139, Signal: 11, At: exited.At, Evidence: unread}, exited)
}

func TestACommandThatCannotStartIsFailedAndNothingRuns(t *testing.T) {
	t.Parallel()
	for _, command := range [][]string{{"builder-no-such-program"}, {"/etc/hostname"}, {"./missing"}} {
		agent := startRunner(t, runnerSettings{})
		agent.Send(protocol.Job{Command: command})
		failed := runnertest.Expect[protocol.Failed](agent.Agent)
		require.NotEmpty(t, failed.Reason)
		agent.Send(protocol.Probe{Nonce: 2})
		require.Equal(t, protocol.Echo{Nonce: 2}, runnertest.Expect[protocol.Echo](agent.Agent))
		agent.Send(protocol.Release{})
		require.Equal(t, 0, agent.waitForExit())
	}
}

// A job runs in its directory below the workspace; a directory the runner refuses is `failed` and
// nothing runs (B130).
func TestAJobRunsInItsDirectory(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	require.NoError(t, os.MkdirAll(filepath.Join(agent.process.Dir, "internal", "service"), 0o750))
	job := runnertest.Shell(`pwd`)
	job.Directory = "internal/service"
	_, output, exited := agent.Run(job)
	require.Equal(t, 0, exited.Status)
	require.Equal(t, filepath.Join(agent.process.Dir, "internal", "service")+"\n", output)

	refused := startRunner(t, runnerSettings{})
	job.Directory = "../outside"
	refused.Send(job)
	failed := runnertest.Expect[protocol.Failed](refused.Agent)
	require.Contains(t, failed.Reason, "the job's directory")
	refused.Send(protocol.Release{})
	require.Equal(t, 0, refused.waitForExit())
}

// A script found through a relative PATH entry runs, in the workspace and in a job's directory: the
// lookup answers it relative, so its interpreter opens it after the chdir, not by the directory's
// descriptor path, which close-on-exec takes away (B130).
func TestAScriptFoundThroughARelativePathRuns(t *testing.T) {
	t.Parallel()
	for _, directory := range []string{"", "internal/service"} {
		agent := startRunner(t, runnerSettings{})
		bin := filepath.Join(agent.process.Dir, directory, "bin")
		require.NoError(t, os.MkdirAll(bin, 0o750))
		testprocess.WriteExecutable(t, filepath.Join(bin, "script-tool"), "#!/bin/sh\necho ran \"$0\"\n")
		job := protocol.Job{Command: []string{"script-tool"}, Environment: []string{"PATH=bin:/usr/bin:/bin"}, Directory: directory}
		_, output, exited := agent.Run(job)
		require.Equal(t, 0, exited.Status, "%q: %s", directory, output)
		require.Equal(t, "ran ./bin/script-tool\n", output, "%q", directory)
	}
}

func TestOrphansAndZombiesAreReapedAndADescendantHoldingThePipeIsKilled(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	begun := time.Now()
	// Orphans that end at once (zombies for their new parent, the runner), and a sleeper that
	// keeps the pipe open long after the command's end.
	_, output, exited := agent.Run(runnertest.Shell(`for i in 1 2 3 4 5; do (sh -c 'exit 0' &); done; (sleep 300 &); echo done`))
	require.Equal(t, "done\n", output)
	require.False(t, exited.Cut, "every writer was killed, so the drain reached the pipe's end")
	require.Less(t, time.Since(begun), 5*time.Second, "B87: kill, reap and drain within the bound")
	require.Empty(t, descendants(agent.process.Process.Pid), "nothing is left, no zombie either")
	agent.Send(protocol.Release{})
	require.Equal(t, 0, agent.waitForExit())
}

func TestAWriterThatOutlivesTheBoundCutsTheOutput(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{drain: 300 * time.Millisecond, spared: sparedName})
	_, output, exited := agent.Run(runnertest.Shell(sparedJob(t, "sleep") + `; echo before`))
	require.True(t, exited.Cut)
	require.Equal(t, 0, exited.Status)
	require.Contains(t, output, "before\n")
	require.Contains(t, output, "builder runner: the output was cut 300ms after the command's end")
}

// sparedName is the command name the test's killer spares, as if its process slept
// uninterruptibly.
const sparedName = "spared"

// sparedJob is a shell command that starts this test binary as the job named, under sparedName
// and in the background, and returns once it runs under that name: before its execve it is a
// shell the killer would rightly kill. The binary is linked, not a multi-call one like busybox's
// sleep, which knows no applet under another name.
func sparedJob(t *testing.T, name string) string {
	t.Helper()
	executable, err := os.Executable()
	require.NoError(t, err)
	spared := filepath.Join(t.TempDir(), sparedName)
	require.NoError(t, os.Symlink(executable, spared))
	return `(` + variableJob + `=` + name + ` "` + spared + `" & echo $! > spared.pid); ` +
		`until [ "$(cat /proc/$(cat spared.pid)/comm 2>/dev/null)" = ` + sparedName + ` ]; do sleep 0.01; done`
}

func TestStopTerminatesTheCommandAndKillsItAfterTheGrace(t *testing.T) {
	t.Parallel()
	polite := startRunner(t, runnerSettings{})
	polite.Send(runnertest.Shell(`echo ready; exec sleep 300`))
	runnertest.Expect[protocol.Started](polite.Agent)
	require.Equal(t, protocol.Output("ready\n"), runnertest.Expect[protocol.Output](polite.Agent))
	polite.Send(protocol.Stop{GraceSeconds: 30})
	_, exited := polite.Collect()
	require.Equal(t, 15, exited.Signal)
	require.Equal(t, 143, exited.Status)

	stubborn := startRunner(t, runnerSettings{})
	stubborn.Send(runnertest.Shell(`trap '' TERM; echo ready; while :; do sleep 1; done`))
	runnertest.Expect[protocol.Started](stubborn.Agent)
	require.Equal(t, protocol.Output("ready\n"), runnertest.Expect[protocol.Output](stubborn.Agent))
	begun := time.Now()
	stubborn.Send(protocol.Stop{GraceSeconds: 1})
	_, exited = stubborn.Collect()
	require.Equal(t, 9, exited.Signal, "SIGTERM was ignored, SIGKILL after the grace ended it")
	require.GreaterOrEqual(t, time.Since(begun), time.Second)
}

func TestReleaseOrTheConnectionsEndBeforeExitedKillsTheJob(t *testing.T) {
	t.Parallel()
	for _, end := range []string{"release", "close"} {
		agent := startRunner(t, runnerSettings{})
		agent.Send(runnertest.Shell(`sleep 300`))
		started := runnertest.Expect[protocol.Started](agent.Agent)
		if end == "release" {
			agent.Send(protocol.Release{})
			require.Equal(t, 0, agent.waitForExit(), end)
		} else {
			agent.Close()
			require.Equal(t, 1, agent.waitForExit(), end)
		}
		require.ErrorIs(t, syscall.Kill(started.PID, 0), syscall.ESRCH, "%s: the command was killed and reaped", end)
	}
}

func TestAFrameThatBreaksTheProtocolEndsTheRunner(t *testing.T) {
	t.Parallel()
	secondJob := startRunner(t, runnerSettings{})
	secondJob.Run(runnertest.Shell(`true`))
	secondJob.Send(runnertest.Shell(`echo again`))
	require.Equal(t, 1, secondJob.waitForExit(), "B87: one job")

	unknown := startRunner(t, runnerSettings{})
	unknown.Send(runnertest.Shell(`sleep 300`))
	started := runnertest.Expect[protocol.Started](unknown.Agent)
	unknown.SendFrame(protocol.Frame{Type: protocol.TypeHello, Payload: []byte(`{}`)})
	require.Equal(t, 1, unknown.waitForExit())
	require.ErrorIs(t, syscall.Kill(started.PID, 0), syscall.ESRCH)
}

// TestEveryCatchableSignalIsTakenAndReapingGoesOn sends each signal the runner can catch while
// its command runs: by kill, and queued with every negative si_code an unprivileged process may
// forge, to the process and to each of its threads. 32 and 34, which Go leaves at their default,
// are sent too: the runner catches them (B87), and outside a pid namespace the kernel would
// otherwise deliver their default and end it; as PID 1 the default ended it too, when the signal
// came while the runner's main thread blocked it (the container test).
func TestEveryCatchableSignalIsTakenAndReapingGoesOn(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{})
	gate := filepath.Join(agent.process.Dir, "gate")
	require.NoError(t, syscall.Mkfifo(gate, 0o600))
	agent.Send(runnertest.Shell(`echo ready; read line < gate; for i in 1 2 3; do (sh -c 'exit 0' &); done; exit 4`))
	runnertest.Expect[protocol.Started](agent.Agent)
	require.Equal(t, protocol.Output("ready\n"), runnertest.Expect[protocol.Output](agent.Agent))
	pid := agent.process.Process.Pid
	threads := threadsOf(t, pid)
	for number := 1; number <= 64; number++ {
		if number == int(syscall.SIGKILL) || number == int(syscall.SIGSTOP) {
			continue
		}
		require.NoError(t, syscall.Kill(pid, syscall.Signal(number)), "signal %d", number)
		for _, code := range []int32{-1, -2, -3, -4, -5, -7, -60} {
			require.NoError(t, queueSignal(pid, 0, number, code), "signal %d with code %d", number, code)
			for _, thread := range threads {
				err := queueSignal(pid, thread, number, code)
				require.True(t, err == nil || errors.Is(err, syscall.ESRCH), "signal %d with code %d to thread %d: %v", number, code, thread, err)
			}
		}
		agent.Probe(uint64(number))
	}
	// The command waits on the gate until every signal was sent; its end and its orphans' must
	// still be reaped.
	require.NoError(t, os.WriteFile(gate, []byte("go\n"), 0o600))
	_, exited := agent.Collect()
	require.Equal(t, 4, exited.Status)
	require.Empty(t, descendants(pid))
}

func threadsOf(t *testing.T, pid int) []int {
	t.Helper()
	entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	require.NoError(t, err)
	var threads []int
	for _, entry := range entries {
		thread, err := strconv.Atoi(entry.Name())
		require.NoError(t, err)
		threads = append(threads, thread)
	}
	require.NotEmpty(t, threads)
	return threads
}

// queueSignal is rt_sigqueueinfo, or rt_tgsigqueueinfo to one thread, with a forged si_code.
func queueSignal(pid, thread, number int, code int32) error {
	var information [128]byte
	*(*int32)(unsafe.Pointer(&information[0])) = int32(number) //nolint:gosec // G103, G115: siginfo's si_signo, 1 to 64
	*(*int32)(unsafe.Pointer(&information[8])) = code          //nolint:gosec // G103: siginfo's si_code
	var errno syscall.Errno
	if thread != 0 {
		_, _, errno = syscall.RawSyscall6(syscall.SYS_RT_TGSIGQUEUEINFO, uintptr(pid), uintptr(thread), uintptr(number), uintptr(unsafe.Pointer(&information[0])), 0, 0) //nolint:gosec // G103: the siginfo above
	} else {
		_, _, errno = syscall.RawSyscall(syscall.SYS_RT_SIGQUEUEINFO, uintptr(pid), uintptr(number), uintptr(unsafe.Pointer(&information[0]))) //nolint:gosec // G103: the siginfo above
	}
	if errno != 0 {
		return errno
	}
	return nil
}

// testJob is this test binary started as the job named.
func testJob(name string) protocol.Job {
	return protocol.Job{Command: []string{os.Args[0]}, Environment: []string{variableJob + "=" + name}}
}

func TestTheCommandInheritsOnlyItsStandardDescriptors(t *testing.T) {
	t.Parallel()
	inherited, err := os.Open(os.DevNull)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, inherited.Close()) })
	agent := startRunner(t, runnerSettings{inherited: inherited})
	_, output, exited := agent.Run(runnertest.Shell(runnertest.DescriptorsScript))
	require.Equal(t, 0, exited.Status, output)
	require.Equal(t, runnertest.DescriptorsOutput, output)
}

// A command that makes itself the runner's tracee and stops is not ended: the runner detaches it
// and it stays stopped until it is continued, or until `stop`, which continues it after SIGTERM.
// Continued, the job exits only on SIGUSR1, so `stop`'s SIGTERM always ends it.
func TestACommandThatTracesItselfAndStopsIsNotAnEnd(t *testing.T) {
	t.Parallel()
	// Bounded for real: a probe whose Wait does not return within 30 s fails the test instead of
	// taking the run's 10 minutes (Wait itself may never return for a traced child).
	probe := exec.Command(os.Args[0], "-test.run=^$") //nolint:gosec,noctx // G204: this test binary; the bound is the select below
	probe.Env = append(os.Environ(), variableJob+"=traceme-allowed")
	var probed bytes.Buffer
	probe.Stdout, probe.Stderr, probe.WaitDelay = &probed, &probed, 5*time.Second
	require.NoError(t, probe.Start())
	waited := make(chan error, 1)
	go func() { waited <- probe.Wait() }()
	select {
	case err := <-waited:
		var exited *exec.ExitError
		if errors.As(err, &exited) && exited.ExitCode() == 1 {
			t.Skipf("PTRACE_TRACEME is refused here (%s), so no job can stop as the runner's tracee; the container test covers it", strings.TrimSpace(probed.String()))
		}
		require.NoError(t, err, "the probe of PTRACE_TRACEME: %s", probed.String())
	case <-time.After(30 * time.Second):
		_ = probe.Process.Kill() // a stopped tracee too
		t.Fatalf("the probe of PTRACE_TRACEME hung: %s", probed.String())
	}
	continued := startRunner(t, runnerSettings{})
	continued.Send(testJob("traceme"))
	started := runnertest.Expect[protocol.Started](continued.Agent)
	requireStopped(t, started.PID)
	continued.Probe(1) // the loop goes on while the command is stopped
	require.NoError(t, syscall.Kill(started.PID, syscall.SIGCONT))
	require.NoError(t, syscall.Kill(started.PID, syscall.SIGUSR1)) // the job's sign to exit 3
	output, exited := continued.Collect()
	require.Equal(t, "continued\n", output)
	require.Equal(t, 3, exited.Status)

	stopped := startRunner(t, runnerSettings{})
	stopped.Send(testJob("traceme"))
	started = runnertest.Expect[protocol.Started](stopped.Agent)
	requireStopped(t, started.PID)
	stopped.Send(protocol.Stop{GraceSeconds: 30})
	_, exited = stopped.Collect()
	require.Equal(t, 15, exited.Signal)
}

// requireStopped waits until the process is in a group stop (T), no longer in a trace stop (t).
func requireStopped(t *testing.T, pid int) {
	t.Helper()
	require.Eventually(t, func() bool {
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return false
		}
		fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
		return len(fields) > 0 && fields[0] == "T"
	}, 20*time.Second, 5*time.Millisecond)
}

// An agent that stops reading is a lost connection: the runner ends the job and exits 1 within
// its bounds, whatever is still to be written. The writer after the command's end is spared and
// never ends: one the kill ends may leave less than the socket's buffer holds, and the drain
// would then rightly reach the pipe's end and send `exited`. Each writer ends too: the command
// by the runner's kill, the spared one by the pipe's end once the runner is gone.
func TestAStalledAgentIsALostConnection(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		script string
		writer func(agent *testAgent, started protocol.Started) int
	}{
		{ // the command still runs
			script: `exec head -c 100000000 /dev/zero`,
			writer: func(_ *testAgent, started protocol.Started) int { return started.PID },
		},
		{ // the command has ended, a descendant writes
			script: sparedJob(t, "write") + `; exit 0`,
			writer: func(agent *testAgent, _ protocol.Started) int {
				content, err := os.ReadFile(filepath.Join(agent.process.Dir, "spared.pid"))
				require.NoError(t, err)
				pid, err := strconv.Atoi(strings.TrimSpace(string(content)))
				require.NoError(t, err)
				return pid
			},
		},
	} {
		agent := startRunner(t, runnerSettings{drain: 300 * time.Millisecond, write: 300 * time.Millisecond, spared: sparedName})
		agent.Send(runnertest.Shell(testCase.script))
		started := runnertest.Expect[protocol.Started](agent.Agent) // the agent reads nothing after it
		begun := time.Now()
		require.Equal(t, 1, agent.waitForExit(), testCase.script)
		// The end is the write bound's: the stalled agent's connection ended in a write's timeout, not
		// in anything the runner read. TestTheWriteBoundIsEachWritesDeadline proves the bound itself;
		// the 15 s only says the runner ends at all on a loaded sandbox with -race (6.1 s seen).
		require.Regexp(t, `the agent's connection ended: write .*i/o timeout`, agent.stderr.String(), testCase.script)
		require.Less(t, time.Since(begun), 15*time.Second, testCase.script)
		writer := testCase.writer(agent, started)
		require.Eventually(t, func() bool { return hasEnded(writer) }, 10*time.Second, 10*time.Millisecond, testCase.script)
	}
}

// hasEnded is true once the process is gone or a zombie: its new parent may reap it late.
func hasEnded(pid int) bool {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true
	}
	fields := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
	return len(fields) > 0 && fields[0] == "Z"
}

func TestAFrameThatBreaksTheProtocolAfterExitedIsStillAFault(t *testing.T) {
	t.Parallel()
	for name, frame := range map[string][]byte{
		"unknown type":   {0x7f, 0, 0, 0, 0},
		"malformed JSON": append([]byte{byte(protocol.TypeProbe), 0, 0, 0, 1}, '{'),
		"over the bound": {byte(protocol.TypeProbe), 0x7f, 0, 0, 0},
	} {
		agent := startRunner(t, runnerSettings{})
		agent.Run(runnertest.Shell(`true`))
		agent.SendBytes(frame)
		require.Equal(t, 1, agent.waitForExit(), name)
	}
	closed := startRunner(t, runnerSettings{})
	closed.Run(runnertest.Shell(`true`))
	closed.Close()
	require.Equal(t, 0, closed.waitForExit(), "a close after exited is the end of the runner's work")
}

// After `exited`, an agent that stops reading ends the runner's work like a close (B87: exit 0):
// the job is over, only an echo is lost.
func TestAStalledAgentAfterExitedEndsTheRunnersWork(t *testing.T) {
	t.Parallel()
	agent := startRunner(t, runnerSettings{write: 300 * time.Millisecond})
	agent.Run(runnertest.Shell(`true`))
	probe, err := protocol.Encode(protocol.Probe{Nonce: 1})
	require.NoError(t, err)
	var wire bytes.Buffer
	require.NoError(t, protocol.WriteFrame(&wire, probe))
	// far more echoes than the socket holds; the writes end with the runner
	flood := bytes.Repeat(wire.Bytes(), 1<<16)
	go func() { _ = agent.TryToSendBytes(flood) }()
	require.Equal(t, 0, agent.waitForExit())
}

// unread is the evidence of a runner that was told of no cgroup.
var unread = protocol.Evidence{Processes: protocol.Unknown, OOMKills: protocol.Unknown}
