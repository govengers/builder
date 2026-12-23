package controller_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// requestRun requests a run of the project's check recipe as the admin.
func requestRun(t *testing.T, application *testapplication.Application, project string) *api.RequestedRunItem {
	t.Helper()
	admin := application.Client(t, testapplication.AdminKey)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: project, Recipe: "check"}, nil)
	require.NoError(t, err)
	return requested
}

func newProject(t *testing.T, application *testapplication.Application, name string) {
	t.Helper()
	_, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), projectRequest(name), nil)
	require.NoError(t, err)
}

// authenticationFailed is how git reports a 401 of the remote: it asks for credentials anew,
// which an unattended push cannot give.
const authenticationFailed = `Authentication failed|could not read Username`

func remoteOf(application *testapplication.Application, project string) string {
	return application.Server.URL + "/git/" + project + ".git"
}

func awaitVerdict(t *testing.T, application *testapplication.Application, run uuid.UUID, verdict string) {
	t.Helper()
	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String(), "run.verdict": verdict})
}

func TestAPushedSnapshotIsQueuedRunAndJudged(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	application.Execution.Sandboxes.SetScript(testapplication.Exits("PASS\n", 0))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()

	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, run.State)
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Equal(t, commit, run.Commit, "the server read the commit from its repository")
	require.Equal(t, caller.Git("rev-parse", commit+"^{tree}"), run.Tree)
	require.Equal(t, testapplication.DigestOf("ghcr.io/example/sandbox:1"), run.ImageDigest)
	require.Equal(t, []string{"just", "check"}, run.Recipe.Command)
	push := application.Events.AwaitFields(t, map[string]string{"git.push": "accepted"})
	require.Equal(t, requested.ID.String(), push["run"].(map[string]any)["id"])
	require.NotNil(t, run.Stages.PushBegan, "the push's stages travel with the queue (B8)")
	require.False(t, run.Stages.PushReceived.Before(*run.Stages.PushBegan))
	require.False(t, run.QueuedAt.Before(*run.Stages.PushReceived))
	require.Positive(t, *run.Stages.PackBytes)
	require.Equal(t, int64(3), *run.Stages.PackObjects, "a commit, its tree and one blob")
	pushed, err := application.Execution.Metrics.Gather()
	require.NoError(t, err)
	var packs uint64
	for _, family := range pushed {
		if family.GetName() == "builder_git_push_bytes" {
			packs = family.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	require.Equal(t, uint64(1), packs, "the accepted push's bytes")
	require.Contains(t, application.Execution.Sandboxes.Removed(), requested.ID, "the sandbox is removed after the run")
	job := application.Execution.Sandboxes.Jobs()[0]
	require.NoDirExists(t, job.Workspace, "the workspace is removed after the run")
	require.Len(t, job.Caches, len(model.SandboxCaches))

	output, err = caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":refs/runs/"+uuid.NewString())
	require.Error(t, err, "the token is valid only while its run waits")
	require.Regexp(t, authenticationFailed, output)
}

// keepalive is receive-pack's keepalive on side band 1: an empty packet line of the band.
var keepalive = []byte("0005\x01")

// watchingProxy forwards one client's connections to the server and closes seen once the server
// sent the client a keepalive.
type watchingProxy struct {
	listener net.Listener
	server   string
	seen     chan struct{}
	once     sync.Once
	ctx      context.Context //nolint:containedctx // the test's, for the dials of its connections
}

func newWatchingProxy(t *testing.T, server string) *watchingProxy {
	t.Helper()
	var configuration net.ListenConfig
	listener, err := configuration.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &watchingProxy{listener: listener, server: server, seen: make(chan struct{}), ctx: t.Context()}
	t.Cleanup(func() { _ = listener.Close() })
	go proxy.serve()
	return proxy
}

func (p *watchingProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return // the test ended
		}
		go p.forward(client)
	}
}

func (p *watchingProxy) forward(client net.Conn) {
	defer func() { _ = client.Close() }()
	var dialer net.Dialer
	server, err := dialer.DialContext(p.ctx, "tcp", p.server)
	if err != nil {
		return
	}
	defer func() { _ = server.Close() }()
	go func() { _, _ = io.Copy(server, client) }()
	var received []byte
	buffer := make([]byte, 32<<10)
	for {
		read, err := server.Read(buffer)
		if read > 0 {
			received = append(received, buffer[:read]...)
			if bytes.Contains(received, keepalive) {
				p.once.Do(func() { close(p.seen) })
			}
			if _, writeError := client.Write(buffer[:read]); writeError != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// A push whose server side works silently for a while (index-pack, the connectivity check and
// the hook on a busy machine) stays alive: receive-pack's keepalives reach the client while it
// works, so the CLI's stall bound (docs/cli.md) does not end it. The hook holds until the client's
// side of the connection saw a keepalive: a keepalive that stays in the server's buffer fails the
// test, whatever the client's own upload looks like.
func TestReceivePacksKeepalivesReachTheClientWhileTheServerWorks(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	hooks := filepath.Join(application.Execution.DataDirectory, "hooks")
	require.NoError(t, os.Rename(filepath.Join(hooks, "pre-receive"), filepath.Join(hooks, "pre-receive-original")))
	pipes := t.TempDir()
	release, holding := filepath.Join(pipes, "release"), filepath.Join(pipes, "holding")
	require.NoError(t, syscall.Mkfifo(release, 0o600))
	require.NoError(t, syscall.Mkfifo(holding, 0o600))
	held := "#!/bin/sh\necho > '" + holding + "'\nread -r _ < '" + release + "'\nexec \"$(dirname \"$0\")/pre-receive-original\"\n"
	testprocess.WriteExecutable(t, filepath.Join(hooks, "pre-receive"), held)
	// Opened for reading and writing, so neither open waits for the hook: the release line waits in
	// its pipe until the hook reads it, the hook's line in its pipe until the test does.
	fifo, err := os.OpenFile(release, os.O_RDWR, 0) //nolint:gosec // G304: the test's own pipe
	require.NoError(t, err)
	t.Cleanup(func() { _ = fifo.Close() })
	holds, err := os.OpenFile(holding, os.O_RDWR, 0) //nolint:gosec // G304: the test's own pipe
	require.NoError(t, err)
	t.Cleanup(func() { _ = holds.Close() })
	proxy := newWatchingProxy(t, application.Server.Listener.Addr().String())
	observed := make(chan bool, 1)
	go func() {
		defer func() { _, _ = fifo.WriteString("go\n") }() // the hook goes on
		// The wait for a keepalive starts once the hook holds the push, not with the push: on a
		// loaded host git's start, the upload and index-pack may eat a wait that began before them;
		// receive-pack sends its first keepalive after 1 s of silence (receive.keepAlive=1).
		started := make(chan struct{})
		go func() {
			_, _ = holds.Read(make([]byte, 1))
			close(started)
		}()
		select {
		case <-started:
		case <-time.After(testapplication.AwaitDeadline):
			observed <- false
			return
		}
		select {
		case <-proxy.seen:
			observed <- true
		case <-time.After(testapplication.AwaitDeadline):
			observed <- false
		}
	}()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")

	output, err := caller.Push("http://"+proxy.listener.Addr().String()+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.True(t, <-observed, "a keepalive reached the client while the hook held the push")
	require.NoError(t, err, output)
	application.Events.AwaitFields(t, map[string]string{"git.push": "accepted", "run.id": requested.ID.String()})
}

func TestTheGitRemoteRefusesWhatB64AndB65Refuse(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	newProject(t, application, "other")
	requested := requestRun(t, application, "builder")
	elsewhere := requestRun(t, application, "other")
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	commit := caller.Snapshot()
	remote := remoteOf(application, "builder")
	run, token := requested.ID.String(), *requested.PushToken

	refusals := []struct {
		name     string
		remote   string
		run      string
		token    string
		refspecs []string
		output   string
	}{
		{name: "a wrong token", remote: remote, run: run, token: "bldpush_wrong", refspecs: []string{commit + ":" + requested.RefName}, output: authenticationFailed},
		{name: "another run's token", remote: remote, run: run, token: *elsewhere.PushToken, refspecs: []string{commit + ":" + requested.RefName}, output: authenticationFailed},
		{name: "a run of another project", remote: remote, run: elsewhere.ID.String(), token: *elsewhere.PushToken, refspecs: []string{commit + ":" + elsewhere.RefName}, output: authenticationFailed},
		{name: "an unknown project", remote: remoteOf(application, "missing"), run: run, token: token, refspecs: []string{commit + ":" + requested.RefName}, output: authenticationFailed},
		{name: "another ref", remote: remote, run: run, token: token, refspecs: []string{commit + ":refs/heads/main"}, output: "pre-receive hook declined"},
		{name: "another run's ref", remote: remote, run: run, token: token, refspecs: []string{commit + ":" + elsewhere.RefName}, output: "pre-receive hook declined"},
		{name: "two refs", remote: remote, run: run, token: token, refspecs: []string{commit + ":" + requested.RefName, commit + ":refs/heads/main"}, output: "pre-receive hook declined"},
	}
	for _, refusal := range refusals {
		output, err := caller.Push(refusal.remote, refusal.run, refusal.token, refusal.refspecs...)
		require.Error(t, err, refusal.name)
		require.Regexp(t, refusal.output, output, refusal.name)
	}
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, waiting.State, "a refused push leaves the run waiting")
	refused := application.Events.AwaitFields(t, map[string]string{"git.push": "refused"})
	require.Equal(t, requested.ID.String(), refused["run"].(map[string]any)["id"])

	application.Execution.Sandboxes.SetScript(testapplication.Exits("", 0))
	output, err := caller.Push(remote, run, token, commit+":"+requested.RefName)
	require.NoError(t, err, "the retried push after a refusal is taken: %s", output)
	output, err = caller.Push(remote, run, token, ":"+requested.RefName)
	require.Error(t, err, "a delete is refused")
	require.Regexp(t, authenticationFailed, output, "the run took its push; its token is spent")
}

func TestOnlyTheTwoGitRoutesExist(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	base := remoteOf(application, "builder")
	cases := []struct {
		method, path, contentType string
		status                    int
	}{
		{method: http.MethodGet, path: base + "/info/refs?service=git-upload-pack", status: http.StatusNotFound},
		{method: http.MethodPost, path: base + "/git-upload-pack", contentType: "application/x-git-upload-pack-request", status: http.StatusNotFound},
		{method: http.MethodGet, path: base + "/HEAD", status: http.StatusNotFound},
		{method: http.MethodGet, path: application.Server.URL + "/git/builder/info/refs?service=git-receive-pack", status: http.StatusNotFound},
		{method: http.MethodPost, path: base + "/git-receive-pack", contentType: "text/plain", status: http.StatusNotFound},
		{method: http.MethodGet, path: base + "/info/refs?service=git-receive-pack", status: http.StatusOK},
	}
	for _, testCase := range cases {
		request, err := http.NewRequestWithContext(t.Context(), testCase.method, testCase.path, strings.NewReader("0000"))
		require.NoError(t, err)
		request.SetBasicAuth(requested.ID.String(), *requested.PushToken)
		if testCase.contentType != "" {
			request.Header.Set("Content-Type", testCase.contentType)
		}
		response, err := application.Server.Client().Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, testCase.status, response.StatusCode, "%s %s", testCase.method, testCase.path)
	}
	probe, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/git-receive-pack", strings.NewReader("0000"))
	require.NoError(t, err)
	probe.SetBasicAuth(requested.ID.String(), *requested.PushToken)
	probe.Header.Set("Content-Type", "application/x-git-receive-pack-request")
	response, err := application.Server.Client().Do(probe)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
	application.Events.AwaitFields(t, map[string]string{"git.push": "probe", "run.id": requested.ID.String()})
	require.Empty(t, application.Events.Matching("git.push", "refused"), "git's probe of a large push is no refused push")

	for _, path := range []string{base + "/info/refs?service=git-receive-pack", application.Server.URL + "/git/missing.git/info/refs?service=git-receive-pack"} {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		require.NoError(t, err)
		response, err := application.Server.Client().Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusUnauthorized, response.StatusCode, "without credentials a project's name is not told: %s", path)
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/info/refs?service=git-receive-pack", nil)
	require.NoError(t, err)
	response, err = application.Server.Client().Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusUnauthorized, response.StatusCode, "no credentials")
	require.Contains(t, response.Header.Get("WWW-Authenticate"), "Basic")
}

// logStream reads a run's log stream as the CLI does. It reads from the moment it is dialled, on
// a goroutine of its own, so the server's pings are answered while the test does other things (a
// push that takes long on a busy runner): a client that answers no ping for 45 s is gone (B72).
type logStream struct {
	connection *websocket.Conn
	messages   chan message
	pongs      chan string // the application data of each pong
}

// message is one read of the stream: a frame, or the error that ended the reads.
type message struct {
	kind int
	data []byte
	err  error
}

// patience only ends a test that would otherwise hang; nothing waits for it to pass.
const patience = 2 * time.Minute

func dialLog(t *testing.T, application *testapplication.Application, run uuid.UUID, offset int64) *logStream {
	t.Helper()
	address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + run.String() + "/log?offset=" + strconv.FormatInt(offset, 10)
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	t.Cleanup(func() { _ = connection.Close() })
	stream := &logStream{connection: connection, messages: make(chan message, 1<<12), pongs: make(chan string, 1)}
	connection.SetPongHandler(func(data string) error {
		stream.pongs <- data
		return nil
	})
	go stream.read()
	return stream
}

// read hands every frame to messages until a read fails, the close included.
func (s *logStream) read() {
	for {
		kind, data, err := s.connection.ReadMessage()
		s.messages <- message{kind: kind, data: data, err: err}
		if err != nil {
			return
		}
	}
}

// next answers the stream's next frame, or the error that ended it.
func (s *logStream) next(t *testing.T) (int, []byte, error) {
	t.Helper()
	select {
	case read := <-s.messages:
		return read.kind, read.data, read.err
	case <-time.After(patience):
		t.Fatalf("no frame within %s", patience)
		return 0, nil, nil
	}
}

// end is the end frame of a log stream.
type end struct {
	Type     string  `json:"type"`
	State    string  `json:"state"`
	Verdict  *string `json:"verdict"`
	ExitCode *int    `json:"exitCode"`
	TimedOut bool    `json:"timedOut"`
	Offset   int64   `json:"offset"`
}

// readToEnd reads every binary frame up to the end frame and the close after it.
func (s *logStream) readToEnd(t *testing.T) (string, end) {
	t.Helper()
	var log bytes.Buffer
	for {
		kind, data, err := s.next(t)
		require.NoError(t, err)
		if kind == websocket.BinaryMessage {
			log.Write(data)
			continue
		}
		var frame end
		require.NoError(t, json.Unmarshal(data, &frame))
		require.Equal(t, "end", frame.Type)
		_, _, err = s.next(t)
		var closed *websocket.CloseError
		require.ErrorAs(t, err, &closed)
		require.Equal(t, websocket.CloseNormalClosure, closed.Code)
		return log.String(), frame
	}
}

func TestTheLogStreamsBeforeDuringAndAfterTheRun(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	before := dialLog(t, application, requested.ID, 0)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("line one\nline two\n", started))
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	<-started

	during := dialLog(t, application, requested.ID, 5)
	kind, data, err := during.next(t)
	require.NoError(t, err)
	require.Equal(t, websocket.BinaryMessage, kind)
	require.Equal(t, "one\nline two\n", string(data), "a reader resumes at its offset, live")

	_, err = application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: requested.ID}, nil)
	require.NoError(t, err)
	log, frame := before.readToEnd(t)
	require.Equal(t, "line one\nline two\n", log)
	require.Equal(t, end{Type: "end", State: "cancelled", Offset: int64(len(log))}, frame, "a cancelled run has no verdict")
	_, frame = during.readToEnd(t)
	require.Equal(t, int64(len(log)), frame.Offset)

	after := dialLog(t, application, requested.ID, 0)
	log, frame = after.readToEnd(t)
	require.Equal(t, "line one\nline two\n", log, "a reader after the run gets the stored log")
	require.Equal(t, "cancelled", frame.State)
	require.Contains(t, application.Execution.Sandboxes.Removed(), requested.ID, "a cancel removes the sandbox")
}

// The CLI asks a silent stream for a sign of life (design B72): the server reads its side while
// it has nothing to send, so it answers at once, not only with its own ping every 30 s.
func TestAQuietLogStreamAnswersAPing(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder") // never pushed: its log stays empty
	stream := dialLog(t, application, requested.ID, 0)

	require.NoError(t, stream.connection.WriteControl(websocket.PingMessage, []byte("alive"), time.Now().Add(patience)))

	select {
	case data := <-stream.pongs:
		require.Equal(t, "alive", data)
	case read := <-stream.messages:
		t.Fatalf("the quiet stream sent a frame or ended: %q %v", read.data, read.err)
	case <-time.After(patience):
		t.Fatalf("no pong within %s", patience)
	}
}

func TestTheEndFrameCarriesTheVerdict(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	application.Execution.Sandboxes.SetScript(testapplication.Exits("FAIL\n", 3))
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	log, frame := dialLog(t, application, requested.ID, 0).readToEnd(t)
	require.Equal(t, "FAIL\n", log)
	require.Equal(t, "finished", frame.State)
	require.Equal(t, "red", *frame.Verdict)
	require.Equal(t, 3, *frame.ExitCode)

	_, frame = dialLog(t, application, requested.ID, int64(len(log))).readToEnd(t)
	require.Equal(t, int64(len(log)), frame.Offset, "a reader at the end gets the end frame alone")
}

func TestTheEndFrameAndTheRunSayATimeout(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	application.Execution.Sandboxes.SetScript(testapplication.Ends(model.Termination{Kind: model.TerminationTimedOut, ExitCode: 137}))
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)

	_, frame := dialLog(t, application, requested.ID, 0).readToEnd(t)

	require.Equal(t, "red", *frame.Verdict)
	require.True(t, frame.TimedOut)
	item, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.True(t, item.TimedOut)
}

// smallSendBuffers hands out the server's connections with a send buffer of a few KiB, so a reader
// that takes nothing blocks the server's writes whatever the host's limits are.
type smallSendBuffers struct{ net.Listener }

func (s smallSendBuffers) Accept() (net.Conn, error) {
	connection, err := s.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcp, isTCP := connection.(*net.TCPConn); isTCP {
		if err := tcp.SetWriteBuffer(4096); err != nil {
			return nil, errors.Join(err, connection.Close())
		}
	}
	return connection, nil
}

// dialSlowLog follows the run's log from its start through a server of the application's whose
// send buffers are small, with a receive buffer of a few KiB, which it never reads: the server's
// writes block within a few KiB, on any host.
func dialSlowLog(t *testing.T, application *testapplication.Application, run uuid.UUID) *logStream {
	t.Helper()
	server := httptest.NewUnstartedServer(application.Server.Config.Handler)
	server.Listener = smallSendBuffers{server.Listener}
	server.Start()
	t.Cleanup(server.Close)
	small := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
		var socketError error
		err := raw.Control(func(descriptor uintptr) {
			socketError = syscall.SetsockoptInt(int(descriptor), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
		})
		return errors.Join(err, socketError)
	}}
	dialer := websocket.Dialer{NetDialContext: small.DialContext}
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/api/v1/runs/" + run.String() + "/log?offset=0"
	connection, response, err := dialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	t.Cleanup(func() { _ = connection.Close() })
	return &logStream{connection: connection}
}

func TestASlowReaderIsDroppedAndTheLogRefusesWhatItCannotServe(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		LogWriteTimeout: 50 * time.Millisecond, LogHead: 64 << 20,
	})
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	// Far more than the slow reader's server and client buffers hold (dialSlowLog), on any host;
	// far below the 48 MiB that starved a two-core CI runner under -race for a minute.
	application.Execution.Sandboxes.SetScript(testapplication.Exits(strings.Repeat("x", 1<<20), 0))
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")

	slow := dialSlowLog(t, application, requested.ID)
	dropped := application.Events.AwaitFields(t, map[string]string{"run.id": requested.ID.String(), "log.offset": "0", "name": "http.request"})
	require.NotNil(t, dropped["log"].(map[string]any)["stream_error"], "the reader that took nothing was dropped")
	require.NoError(t, slow.connection.Close())

	beyond := dialLog(t, application, requested.ID, 2<<20)
	_, _, err = beyond.next(t)
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.ClosePolicyViolation, closed.Code)

	address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + uuid.NewString() + "/log"
	_, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.Error(t, err)
	require.Equal(t, http.StatusNotFound, response.StatusCode, "an unknown run")
	require.NoError(t, response.Body.Close())
	_, response, err = websocket.DefaultDialer.DialContext(t.Context(), address, nil)
	require.Error(t, err)
	require.Equal(t, http.StatusUnauthorized, response.StatusCode, "the log needs an API key")
	require.NoError(t, response.Body.Close())
}

func TestOfTwoConcurrentPushesForOneRunOnlyOneIsTaken(t *testing.T) {
	t.Parallel()
	// Idle: the run stays queued, so its refs can be read after both pushes.
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	type pushed struct {
		commit string
		err    error
	}
	results := make(chan pushed, 2)
	for _, content := range []string{"first", "second"} {
		caller := testapplication.NewCheckout(t)
		caller.Write("a.txt", content)
		commit := caller.Snapshot()
		go func() {
			_, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
			results <- pushed{commit: commit, err: err}
		}()
	}
	var taken []string
	for range 2 {
		result := <-results
		if result.err == nil {
			taken = append(taken, result.commit)
		}
	}
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, run.State)
	require.Contains(t, taken, run.Commit, "the run holds a commit one push delivered")
	project, err := application.Client(t, testapplication.AdminKey).GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "builder"})
	require.NoError(t, err)
	snapshot, err := application.Execution.Remote.Snapshot(t.Context(), project.ID, requested.ID)
	require.NoError(t, err)
	require.Equal(t, run.Commit, snapshot.Commit, "the accepted ref is the queued commit")
	var advertised strings.Builder
	require.NoError(t, application.Execution.Remote.Advertise(t.Context(), project.ID, &advertised))
	require.NotContains(t, advertised.String(), "refs/runs/", "no second push left its ref")
}

func TestAShutdownClosesTheLogStreamsWithGoingAway(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	stream := dialLog(t, application, requested.ID, 0)
	require.NoError(t, application.Execution.LogStream.Close(t.Context()))
	_, _, err := stream.next(t)
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.CloseGoingAway, closed.Code, "the client resumes by offset at the next server")

	address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + requested.ID.String() + "/log"
	_, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.Error(t, err)
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode, "a closing server takes no new stream")
	require.NoError(t, response.Body.Close())
}

// The log of a run answered from the record is its one line, made from the record: no file, the
// same bytes for every reader, offsets as in any log (B72, B74).
func TestTheLogOfAnAnsweredRunIsServedFromTheRecord(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	push := func(requested *api.RequestedRunItem) {
		output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
		require.NoError(t, err, output)
	}
	source := requestRun(t, application, "builder")
	push(source)
	awaitVerdict(t, application, source.ID, "green")

	answered := requestRun(t, application, "builder")
	before := dialLog(t, application, answered.ID, 0) // a follower that waits for the answer
	push(answered)
	log, frame := before.readToEnd(t)
	run, err := application.Runs.ByID(t.Context(), answered.ID)
	require.NoError(t, err)
	require.Equal(t, &source.ID, run.AnsweredFrom)
	line := run.AnswerLine()
	require.Equal(t, line, log)
	require.Equal(t, end{Type: "end", State: "finished", Verdict: new("green"), ExitCode: new(0), Offset: int64(len(line))}, frame)
	require.NoFileExists(t, application.Execution.Logs.Path(answered.ID), "an answered run has no log file: nothing to repair after a crash")

	after, frame := dialLog(t, application, answered.ID, 0).readToEnd(t)
	require.Equal(t, line, after, "the same bytes after the answer")
	require.Equal(t, int64(len(line)), frame.Offset)
	inside, _ := dialLog(t, application, answered.ID, 10).readToEnd(t)
	require.Equal(t, line[10:], inside)
	beyond := dialLog(t, application, answered.ID, int64(len(line))+1)
	_, _, err = beyond.next(t)
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.ClosePolicyViolation, closed.Code, "an offset beyond the line, as beyond any log")
}
