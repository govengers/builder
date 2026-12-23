package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cgi" //nolint:gosec // G504: the httpoxy issue was fixed in Go 1.6.3; the test serves git's own http-backend
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

// TestRunAgainstAServerThatSpeaksTheWireFormat wires the real snapshot, push, log stream and
// REST client to one test server that speaks the routes of "API of M1", B64 and B72: what W2's
// server must match.
func TestRunAgainstAServerThatSpeaksTheWireFormat(t *testing.T) {
	server := newWireServer(t)

	exit, stdout, stderr := runAgainst(t, server)

	require.Equal(t, cli.ExitRed, exit, stderr)
	require.Equal(t, "the recipe ran\nand failed\n", stdout)
	pushed := server.git("rev-parse", "refs/runs/"+runID)
	require.Equal(t, "in the snapshot\n", server.git("show", pushed+":uncommitted.txt")+"\n")
	require.Contains(t, stderr, "red  exit 1  run "+runID)
}

// TestRunFollowsAPushWhoseAnswerTheServerDropped is B66's retried push: the server takes the
// pack, the answer never reaches the CLI, and every retry is refused because the ref exists.
// The run left waiting with the snapshot's commit, so the CLI follows it.
func TestRunFollowsAPushWhoseAnswerTheServerDropped(t *testing.T) {
	server := newWireServer(t)
	server.dropPushAnswer = true

	exit, stdout, stderr := runAgainst(t, server)

	require.Equal(t, cli.ExitRed, exit, stderr)
	require.Equal(t, "the recipe ran\nand failed\n", stdout)
	require.Positive(t, server.refusedRetries.Load(), "the CLI did try again and was refused")
	require.False(t, server.cancelled.Load(), "the run is not cancelled")
}

func runAgainst(t *testing.T, server *wireServer) (cli.ExitCode, string, string) {
	t.Helper()
	repository := t.TempDir()
	commitInRepository(t, repository)
	writeFile(t, filepath.Join(repository, "uncommitted.txt"), "in the snapshot\n")
	var stdout, stderr bytes.Buffer
	pusher, err := push.New(&push.Options{InitialBackoff: time.Millisecond})
	require.NoError(t, err)
	application, err := cli.New(&cli.Options{
		Version:          "test",
		Environment:      map[string]string{"BUILDER_URL": server.server.URL, "BUILDER_API_KEY": "key", "BUILDER_PROJECT": "project"},
		HomeDirectory:    t.TempDir(),
		WorkingDirectory: repository,
		Stdout:           &stdout,
		Stderr:           &stderr,
		NewAPI: func(connection cli.Connection) (cli.API, error) {
			return cli.NewAPIClient(&cli.APIClientOptions{ServerURL: connection.ServerURL, APIKey: connection.APIKey})
		},
		NewFollower: func(connection cli.Connection) (cli.LogFollower, error) {
			return follow.New(&follow.Options{ServerURL: connection.ServerURL, APIKey: connection.APIKey})
		},
		TakeSnapshot:   snapshot.Take,
		Line:           snapshot.Line,
		SnapshotCommit: snapshot.OfCommit,
		PushSnapshot:   pusher.Push,
	})
	require.NoError(t, err)
	exit := application.Run(t.Context(), []string{"builder", "run", "check"})
	return exit, stdout.String(), stderr.String()
}

type wireServer struct {
	t      *testing.T
	root   string
	server *httptest.Server
	// dropPushAnswer makes the server take the first push and close the connection instead of
	// answering it.
	dropPushAnswer bool
	received       atomic.Bool
	refusedRetries atomic.Int32
	cancelled      atomic.Bool
}

func newWireServer(t *testing.T) *wireServer {
	t.Helper()
	wire := &wireServer{t: t, root: t.TempDir()}
	runGit(t, wire.root, "init", "-q", "--bare", "project.git")
	execPath := strings.TrimSpace(runGit(t, "", "--exec-path"))
	backend := &cgi.Handler{
		Path: filepath.Join(execPath, "git-http-backend"),
		Env:  []string{"GIT_PROJECT_ROOT=" + wire.root, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "REMOTE_USER=" + runID},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/runs", wire.requestRun)
	mux.HandleFunc("GET /api/v1/runs/{id}", wire.getRun)
	mux.HandleFunc("GET /api/v1/runs/{id}/log", wire.streamLog)
	mux.HandleFunc("/git/", func(writer http.ResponseWriter, request *http.Request) {
		user, password, ok := request.BasicAuth()
		if !ok || user != runID || password != pushToken {
			writer.Header().Set("WWW-Authenticate", `Basic realm="builder"`)
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		wire.serveGit(writer, request, backend)
	})
	mux.HandleFunc("POST /api/v1/runs/{id}/cancel", func(writer http.ResponseWriter, _ *http.Request) {
		wire.cancelled.Store(true)
		_, _ = io.WriteString(writer, runJSON)
	})
	wire.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		isGit := strings.HasPrefix(request.URL.Path, "/git/")
		if !isGit && request.Header.Get("Authorization") != "Bearer key" {
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(writer, request)
	}))
	t.Cleanup(wire.server.Close)
	return wire
}

func (w *wireServer) requestRun(writer http.ResponseWriter, request *http.Request) {
	var body map[string]any
	require.NoError(w.t, json.NewDecoder(request.Body).Decode(&body))
	require.NotEmpty(w.t, body["requestId"], "a request id per request (B131)")
	delete(body, "requestId")
	require.Regexp(w.t, "^[0-9a-f]{64}$", body["line"], "a run of the working tree names its line")
	delete(body, "line")
	require.Equal(w.t, map[string]any{"project": "project", "recipe": "check"}, body)
	writer.WriteHeader(http.StatusCreated)
	_, _ = io.WriteString(writer, `{"id":"`+runID+`","run":{"id":"`+runID+`","project":"project","recipe":"check","state":"waiting","verdict":null,"createdAt":"2026-12-01T10:00:00Z"},"refName":"refs/runs/`+runID+`","pushToken":"`+pushToken+`"}`)
}

// serveGit is B65's remote: one push creates the ref, every later one is refused.
func (w *wireServer) serveGit(writer http.ResponseWriter, request *http.Request, backend http.Handler) {
	if w.received.Load() {
		w.refusedRetries.Add(1)
		http.Error(writer, "the ref of this run exists", http.StatusForbidden)
		return
	}
	request.URL.Path = strings.TrimPrefix(request.URL.Path, "/git")
	isPack := request.Method == http.MethodPost
	if !isPack {
		backend.ServeHTTP(writer, request)
		return
	}
	if !w.dropPushAnswer {
		backend.ServeHTTP(writer, request)
		w.received.Store(true)
		return
	}
	backend.ServeHTTP(httptest.NewRecorder(), request) // the pack is taken, the answer is lost
	w.received.Store(true)
	connection, _, err := http.NewResponseController(writer).Hijack()
	require.NoError(w.t, err)
	require.NoError(w.t, connection.Close())
}

// getRun answers the run as the server sees it: waiting until its ref exists, then queued with
// the pushed commit; the summary's times come from runJSON.
func (w *wireServer) getRun(writer http.ResponseWriter, _ *http.Request) {
	var run map[string]any
	require.NoError(w.t, json.Unmarshal([]byte(runJSON), &run))
	pushed, err := exec.CommandContext(context.WithoutCancel(w.t.Context()), "git", "-C", filepath.Join(w.root, "project.git"), "rev-parse", "--verify", "--quiet", "refs/runs/"+runID).Output()
	if err != nil {
		run["state"], run["commit"], run["tree"], run["verdict"] = "waiting", nil, nil, nil
	} else {
		run["commit"] = strings.TrimSpace(string(pushed))
		run["tree"] = w.git("rev-parse", "refs/runs/"+runID+"^{tree}")
	}
	require.NoError(w.t, json.NewEncoder(writer).Encode(run))
}

func (w *wireServer) streamLog(writer http.ResponseWriter, request *http.Request) {
	require.Equal(w.t, "0", request.URL.Query().Get("offset"))
	require.NotEmpty(w.t, w.git("rev-parse", "refs/runs/"+runID), "the log is followed after the push")
	upgrader := websocket.Upgrader{}
	connection, err := upgrader.Upgrade(writer, request, nil)
	require.NoError(w.t, err)
	defer func() { _ = connection.Close() }()
	for _, chunk := range []string{"the recipe ran\n", "and failed\n"} {
		require.NoError(w.t, connection.WriteMessage(websocket.BinaryMessage, []byte(chunk)))
	}
	end := `{"type":"end","state":"finished","verdict":"red","exitCode":1,"offset":26}`
	require.NoError(w.t, connection.WriteMessage(websocket.TextMessage, []byte(end)))
	closing := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	require.NoError(w.t, connection.WriteControl(websocket.CloseMessage, closing, time.Now().Add(time.Second)))
}

func (w *wireServer) git(arguments ...string) string {
	w.t.Helper()
	return strings.TrimSpace(runGit(w.t, filepath.Join(w.root, "project.git"), arguments...))
}

func runGit(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(context.WithoutCancel(t.Context()), "git", arguments...)
	command.Dir = directory
	output, err := command.CombinedOutput()
	require.NoError(t, err, "git %v: %s", arguments, output)
	return string(output)
}
