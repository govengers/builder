// Package runnertest plays the agent's side of the runner's socket (design B87) in tests: it
// listens, accepts the first connection only and removes the socket, then sends and receives
// frames through the protocol package.
package runnertest

import (
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runner/protocol"
)

// patience only ends a test that would otherwise hang; nothing waits for it to pass.
const patience = 30 * time.Second

// Agent is one runner's peer.
type Agent struct {
	t          testing.TB
	listener   *net.UnixListener
	connection net.Conn
}

// Listen creates the socket at path, open to every user: the runner may run under another uid.
func Listen(tb testing.TB, path string) *Agent {
	tb.Helper()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	require.NoError(tb, err)
	require.NoError(tb, os.Chmod(path, 0o666)) //nolint:gosec // G302: the sandbox's user connects to it
	agent := &Agent{t: tb, listener: listener}
	tb.Cleanup(func() {
		_ = listener.Close() // already closed after Accept
		if agent.connection != nil {
			_ = agent.connection.Close() // may be closed by the test
		}
	})
	return agent
}

// Accept takes the runner's connection, closes the listener, which removes the socket's file,
// and returns the runner's hello (B87: the agent accepts the first connection only).
func (a *Agent) Accept() protocol.Hello {
	a.t.Helper()
	require.NoError(a.t, a.listener.SetDeadline(time.Now().Add(patience)))
	connection, err := a.listener.Accept()
	require.NoError(a.t, err)
	require.NoError(a.t, a.listener.Close())
	a.connection = connection
	hello := Expect[protocol.Hello](a)
	require.Equal(a.t, protocol.Version, hello.Version)
	return hello
}

// Close ends the connection, as a lost agent would.
func (a *Agent) Close() {
	a.t.Helper()
	require.NoError(a.t, a.connection.Close())
}

// Send writes one message.
func (a *Agent) Send(message protocol.Message) {
	a.t.Helper()
	frame, err := protocol.Encode(message)
	require.NoError(a.t, err)
	require.NoError(a.t, protocol.WriteFrame(a.connection, frame))
}

// SendFrame writes a frame as it is, a broken one included.
func (a *Agent) SendFrame(frame protocol.Frame) {
	a.t.Helper()
	require.NoError(a.t, protocol.WriteFrame(a.connection, frame))
}

// SendBytes writes raw bytes, a frame no encoder would produce.
func (a *Agent) SendBytes(wire []byte) {
	a.t.Helper()
	_, err := a.connection.Write(wire)
	require.NoError(a.t, err)
}

// TryToSendBytes writes raw bytes and returns the write's error instead of failing the test, so
// it may run on a goroutine of its own and outlive the runner.
func (a *Agent) TryToSendBytes(wire []byte) error {
	_, err := a.connection.Write(wire)
	return err
}

// Receive reads the runner's next message.
func (a *Agent) Receive() protocol.Message {
	a.t.Helper()
	require.NoError(a.t, a.connection.SetReadDeadline(time.Now().Add(patience)))
	frame, err := protocol.ReadFrame(a.connection)
	require.NoError(a.t, err)
	message, err := protocol.DecodeFromRunner(frame)
	require.NoError(a.t, err)
	return message
}

// Expect reads the next message and fails the test unless it is an M.
func Expect[M protocol.Message](agent *Agent) M {
	agent.t.Helper()
	message := agent.Receive()
	typed, ok := message.(M)
	require.True(agent.t, ok, "expected %T, got %#v", typed, message)
	return typed
}

// Run sends the job and reads up to `exited`.
func (a *Agent) Run(job protocol.Job) (protocol.Started, string, protocol.Exited) {
	a.t.Helper()
	a.Send(job)
	started := Expect[protocol.Started](a)
	output, exited := a.Collect()
	return started, output, exited
}

// Collect reads the command's output up to `exited`.
func (a *Agent) Collect() (string, protocol.Exited) {
	a.t.Helper()
	var output strings.Builder
	for {
		switch message := a.Receive().(type) {
		case protocol.Output:
			output.Write(message)
		case protocol.Exited:
			return output.String(), message
		default:
			a.t.Fatalf("unexpected %#v before exited", message)
		}
	}
}

// Probe sends a probe and requires its echo next.
func (a *Agent) Probe(nonce uint64) {
	a.t.Helper()
	a.Send(protocol.Probe{Nonce: nonce})
	require.Equal(a.t, protocol.Echo{Nonce: nonce}, Expect[protocol.Echo](a))
}

// Shell is a job of one shell script.
func Shell(script string) protocol.Job {
	return protocol.Job{Command: []string{"sh", "-c", script}}
}

// FaultSignalsScript checks in a job that the seven fault signals the runner has the kernel
// ignore, and the signals 32 and 34, which it catches with a handler that does nothing (B87), keep
// their default there: each ends a shell with 128 plus its number, and each fault signal can be
// trapped, which a shell refuses for a signal ignored when it started (dash takes no trap of 32;
// a handler, unlike SIG_IGN, never survives execve). The shell's report of each death goes to
// /dev/null.
// FaultSignalsOutput is what it prints when they do.
const (
	FaultSignalsScript = `(for number in 4 5 7 8 11 16 31 32 34; do sh -c "kill -$number \$\$"; printf '%s ' $?; done) 2>/dev/null; echo; ` +
		`for number in 4 5 7 8 11 16 31; do sh -c "trap 'echo caught $number' $number; kill -$number \$\$"; done`
	FaultSignalsOutput = "132 133 135 136 139 144 159 160 162 \ncaught 4\ncaught 5\ncaught 7\ncaught 8\ncaught 11\ncaught 16\ncaught 31\n"
)

// DescriptorsScript lists the descriptors of the job's shell, a process the runner just
// exec'd: a child shell reads them (busybox runs ls inside the shell that calls it, so the shell
// that is listed must not be the one that lists), and `; true` keeps the job's shell from
// exec'ing its last command. Exactly its standard input, output and error, DescriptorsOutput,
// prove the runner leaks none of its own. A Go program cannot be the listed process: its
// runtime keeps the cgroup's cpu.max open.
const (
	DescriptorsScript = `sh -c 'ls /proc/$PPID/fd'; true`
	DescriptorsOutput = "0\n1\n2\n"
)
