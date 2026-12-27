package controller_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// heldRun is a pushed run a fake agent holds: the agent, its key, its assignment and the pushed
// tree.
type heldRun struct {
	application *testapplication.Application
	agent       *testapplication.FakeAgent
	key         string
	assign      protocol.Assign
	tree        string
}

// assignedToAnAgent pushes a run on an application that dispatches to agents and answers it held.
func assignedToAnAgent(t *testing.T) heldRun {
	t.Helper()
	return assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true}))
}

// assignedOn is assignedToAnAgent on an application of the test's.
func assignedOn(t *testing.T, application *testapplication.Application) heldRun {
	t.Helper()
	return assignedRunOf(t, application, "builder", "agent-1")
}

// assignedRunOf makes the project, and a pushed run of it that an agent of a new key holds.
func assignedRunOf(t *testing.T, application *testapplication.Application, project, name string) heldRun {
	t.Helper()
	newProject(t, application, project)
	_, key := application.IssueAgentKey(t, name)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	assign, tree := pushedTo(t, application, agent, project)
	return heldRun{application: application, agent: agent, key: key, assign: assign, tree: tree}
}

// pushedTo pushes a run of the project, which the agent takes: its assignment and pushed tree.
func pushedTo(t *testing.T, application *testapplication.Application, agent *testapplication.FakeAgent, project string) (protocol.Assign, string) {
	t.Helper()
	requested := requestRun(t, application, project)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	output, err := caller.Push(remoteOf(application, project), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	return assign, caller.Git("rev-parse", commit+"^{tree}")
}

// objectsRequest is a request on a project's two routes (B134); the zero value of a field is the
// right one.
type objectsRequest struct {
	project, user, key, version string
	upload                      bool
	body                        []byte
	gzipped                     bool
}

func requestObjects(t *testing.T, application *testapplication.Application, asked objectsRequest) int {
	t.Helper()
	base := application.Server.URL + "/api/v1/agents/objects/" + asked.project + ".git"
	method, url := http.MethodGet, base+"/info/refs?service=git-upload-pack"
	if asked.upload {
		method, url = http.MethodPost, base+"/git-upload-pack"
	}
	request, err := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(asked.body))
	require.NoError(t, err)
	if asked.user == "" {
		asked.user = "agent"
	}
	if asked.version == "" {
		asked.version = "version=2"
	}
	request.SetBasicAuth(asked.user, asked.key)
	if asked.version != "none" {
		request.Header.Set("Git-Protocol", asked.version)
	}
	if asked.upload {
		request.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	}
	if asked.gzipped {
		request.Header.Set("Content-Encoding", "gzip")
	}
	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	return response.StatusCode
}

// The two routes serve a project to the agent that holds a running assignment of it, and to
// nobody else (B134).
func TestAProjectsObjectsAreServedToTheAgentThatHoldsAnAssignmentOfIt(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, agent, key, assign := held.application, held.agent, held.key, held.assign
	project := assign.Project.String()
	_, other := application.IssueAgentKey(t, "agent-2")
	_, member := application.IssueKey(t, "member", model.RoleMember)
	revokedID, revoked := application.IssueAgentKey(t, "agent-3")
	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: revokedID}, nil)
	require.NoError(t, err)
	// the bound holds for the decompressed request, on both of its sides
	const bound = 8 << 20
	atBound, over := fetchRequestOf(bound), fetchRequestOf(bound+1)

	for name, tried := range map[string]struct {
		request objectsRequest
		status  int
	}{
		"the holder":                 {objectsRequest{project: project, key: key}, http.StatusOK},
		"another agent":              {objectsRequest{project: project, key: other}, http.StatusNotFound},
		"another agent's upload":     {objectsRequest{project: project, key: other, upload: true}, http.StatusNotFound},
		"an unknown project":         {objectsRequest{project: uuid.NewString(), key: key}, http.StatusNotFound},
		"a project's name":           {objectsRequest{project: "builder", key: key}, http.StatusNotFound},
		"a member's key":             {objectsRequest{project: project, key: member}, http.StatusUnauthorized},
		"the admin's key":            {objectsRequest{project: project, key: testapplication.AdminKey}, http.StatusUnauthorized},
		"a revoked key":              {objectsRequest{project: project, key: revoked}, http.StatusUnauthorized},
		"another user":               {objectsRequest{project: project, key: key, user: "builder"}, http.StatusUnauthorized},
		"no protocol version":        {objectsRequest{project: project, key: key, version: "none"}, http.StatusBadRequest},
		"protocol version 0":         {objectsRequest{project: project, key: key, version: "version=0"}, http.StatusBadRequest},
		"a body at the bound":        {objectsRequest{project: project, key: key, upload: true, body: atBound}, http.StatusOK},
		"a gzip body at the bound":   {objectsRequest{project: project, key: key, upload: true, body: compress(t, atBound), gzipped: true}, http.StatusOK},
		"a body over the bound":      {objectsRequest{project: project, key: key, upload: true, body: over}, http.StatusRequestEntityTooLarge},
		"a gzip body over the bound": {objectsRequest{project: project, key: key, upload: true, body: compress(t, over), gzipped: true}, http.StatusRequestEntityTooLarge},
		"a request that asks by name": {objectsRequest{project: project, key: key, upload: true, body: []byte(
			"0012command=fetch\n00010024deepen-not refs/heads/a-branch0000")}, http.StatusBadRequest},
		"a body that is no gzip stream": {objectsRequest{project: project, key: key, upload: true, body: []byte("0000"), gzipped: true}, http.StatusBadRequest},
	} {
		require.Equal(t, tried.status, requestObjects(t, application, tried.request), name)
	}

	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, http.StatusNotFound, requestObjects(t, application, objectsRequest{project: project, key: key}), "its assignment ended")
}

func compress(t *testing.T, content []byte) []byte {
	t.Helper()
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, err := writer.Write(content)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return compressed.Bytes()
}

// fetchRequestOf is a request of a fetch of exactly size bytes, wanting nothing: capability lines
// make up its length.
func fetchRequestOf(size int) []byte {
	const head, tail, line, shortest = "0012command=fetch\n", "00010000", 4096, 16
	request := []byte(head)
	for left := size - len(head) - len(tail); left > 0; {
		length := min(line, left)
		if left-length > 0 && left-length < shortest {
			length -= shortest
		}
		request = fmt.Appendf(request, "%04xagent=%s", length, strings.Repeat("x", length-10))
		left -= length
	}
	return append(request, tail...)
}

// agentStore is a real store of an agent on another host that fetches from the application.
func agentStore(t *testing.T, application *testapplication.Application, key string) *hostshare.Store {
	t.Helper()
	source, err := hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: application.Server.URL, Key: key})
	require.NoError(t, err)
	store, err := hostshare.New(&hostshare.Options{
		DataDirectory: t.TempDir(), Home: t.TempDir(), Registerer: prometheus.NewRegistry(), Namespace: "builder", Source: source,
	})
	require.NoError(t, err)
	return store
}

// A store with so many shallow commits that git's request is over its default postBuffer fetches
// like any other (B134).
func TestAStoreOfManyShallowCommitsFetches(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, assign := held.application, held.assign
	store := agentStore(t, application, held.key)
	directory, err := store.Fetch(t.Context(), assign.Project, "run", assign.Commit)
	require.NoError(t, err)
	shallows, err := os.ReadFile(filepath.Join(directory, "shallow")) //nolint:gosec // G304: the test's store
	require.NoError(t, err)
	// 21 000 lines of at least 49 bytes are over git's default postBuffer of 1 MiB; git's time for
	// them grows faster than their number
	for index := range 21_000 {
		shallows = fmt.Appendf(shallows, "%040x\n", index+1)
	}
	require.NoError(t, os.WriteFile(filepath.Join(directory, "shallow"), shallows, 0o600)) //nolint:gosec // G703: the test's store
	next := testapplication.NewCheckout(t).Git("--git-dir="+application.Execution.Remote.Path(assign.Project),
		"-c", "user.name=test", "-c", "user.email=test@example.com", "commit-tree", assign.Tree, "-p", assign.Commit, "-m", "next")

	_, err = store.Fetch(t.Context(), assign.Project, "next", next)

	require.NoError(t, err)
}

// A commit the server's repository lacks is ErrCommitMissing at the agent, through the server's
// own cut answer, and the store then negotiates its next fetch with what it has (B134).
func TestAnAgentIsToldTheServerLacksACommit(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, assign := held.application, held.assign
	store := agentStore(t, application, held.key)

	_, err := store.Fetch(t.Context(), assign.Project, "run", strings.Repeat("b", 40))

	require.ErrorIs(t, err, hostshare.ErrCommitMissing)
	require.NotErrorIs(t, err, hostshare.ErrUnavailable)
	require.ErrorIs(t, err, hostshare.ErrCommitFinal)

	_, err = store.Fetch(t.Context(), assign.Project, "run", assign.Commit)
	require.NoError(t, err)
	next := strings.TrimSpace(testapplication.NewCheckout(t).Git("--git-dir="+application.Execution.Remote.Path(assign.Project),
		"-c", "user.name=test", "-c", "user.email=test@example.com", "commit-tree", assign.Tree, "-p", assign.Commit, "-m", "next"))
	directory, err := store.Fetch(t.Context(), assign.Project, "next", next)
	require.NoError(t, err, "a request with haves and shallows is a fetch's too")
	require.Equal(t, "commit", strings.TrimSpace(testapplication.NewCheckout(t).Git("--git-dir="+directory, "cat-file", "-t", next)))
}

// stalledUpload is an upload whose body never ends: it answers the connection once the server
// reads the body.
func stalledUpload(t *testing.T, held heldRun) (net.Conn, *bufio.Reader) {
	t.Helper()
	address := held.application.Server.Listener.Addr().String()
	connection, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	require.NoError(t, connection.SetDeadline(time.Now().Add(20*time.Second)))
	_, err = fmt.Fprintf(connection, "POST /api/v1/agents/objects/%s.git/git-upload-pack HTTP/1.1\r\nHost: %s\r\n"+
		"Authorization: Basic %s\r\nGit-Protocol: version=2\r\nContent-Type: application/x-git-upload-pack-request\r\n"+
		"Content-Length: 100\r\nExpect: 100-continue\r\n\r\n",
		held.assign.Project, address, base64.StdEncoding.EncodeToString([]byte("agent:"+held.key)))
	require.NoError(t, err)
	reader := bufio.NewReader(connection)
	for _, expected := range []string{"HTTP/1.1 100 Continue\r\n", "\r\n"} {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, expected, line)
	}
	_, err = connection.Write([]byte("0012command="))
	require.NoError(t, err)
	return connection, reader
}

func requireComeAgain(t *testing.T, reader *bufio.Reader, after string) {
	t.Helper()
	response, err := http.ReadResponse(reader, nil)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	require.Equal(t, after, response.Header.Get("Retry-After"))
}

// A request whose body stalls is answered to come again after its own, short bound.
func TestAStalledUploadRequestIsAnswered503(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	held.application.Execution.AgentObjects.ShortenRequestDuration(300 * time.Millisecond)

	_, reader := stalledUpload(t, held)

	requireComeAgain(t, reader, "5")
}

// leadingWithAnAgent is assignedToAnAgent on a leading server, and lose, which ends its
// leadership from the database's side; it does not lead again during the test.
func leadingWithAnAgent(t *testing.T) (held heldRun, lose func()) {
	t.Helper()
	url := maintained.Database(t)
	observer, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = observer.Close(context.WithoutCancel(t.Context())) })
	resumes := make(chan struct{})
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Execution: testapplication.ExecutionOptions{OnAgents: true},
		Wait: func(ctx context.Context, _ int) error {
			select {
			case <-resumes:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	t.Cleanup(func() { close(resumes) })
	return assignedOn(t, application), func() {
		var ended bool
		require.NoError(t, observer.QueryRow(t.Context(), `SELECT pg_terminate_backend(a.pid, 5000) FROM pg_stat_activity a JOIN pg_locks l ON l.pid = a.pid
			WHERE a.application_name = $1 AND l.locktype = 'advisory' AND l.granted
			  AND l.classid = ($2::bigint >> 32)::oid AND l.objid = ($2::bigint & 4294967295)::oid`,
			application.Leader.ApplicationName(), leadership.LockKey).Scan(&ended))
		require.True(t, ended)
	}
}

// The leadership's end ends the reading of a request at once.
func TestTheLeadershipsEndInterruptsAStalledUploadRequest(t *testing.T) {
	t.Parallel()
	held, lose := leadingWithAnAgent(t)
	_, reader := stalledUpload(t, held)

	lose()

	requireComeAgain(t, reader, "1") // a server that no longer leads; well inside the request's minute
}

// The leadership's end also ends an answer whose reader takes nothing: the repository's hold is
// free soon after, not only when the reader goes.
func TestTheLeadershipsEndFreesTheHoldOfAStalledAnswer(t *testing.T) {
	t.Parallel()
	held, lose := leadingWithAnAgent(t)
	repository := held.application.Execution.Remote.Path(held.assign.Project)
	// far more than the sockets buffer, and nothing a pack compresses
	content := make([]byte, 16<<20)
	_, err := rand.Read(content)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("big", string(content))
	blob := checkout.Git("--git-dir="+repository, "hash-object", "-w", filepath.Join(checkout.Directory, "big"))
	tree := checkout.GitInput("100644 blob "+blob+"\tbig\n", "--git-dir="+repository, "mktree")
	commit := checkout.Git("--git-dir="+repository, "-c", "user.name=test", "-c", "user.email=test@example.com", "commit-tree", tree, "-m", "big")
	lock, err := os.OpenFile(filepath.Join(repository, "builder-collection.lock"), os.O_RDWR, 0) //nolint:gosec // G304: the test's repository
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Close() })
	collects := func() bool {
		if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
			return false
		}
		return syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) == nil
	}

	address := held.application.Server.Listener.Addr().String()
	connection, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", address)
	require.NoError(t, err)
	require.NoError(t, connection.(*net.TCPConn).SetReadBuffer(4096)) //nolint:forcetypeassert // a tcp dial's
	require.NoError(t, connection.SetDeadline(time.Now().Add(time.Minute)))
	body := "0012command=fetch\n00010032want " + commit + "\n0009done\n0000"
	_, err = fmt.Fprintf(connection, "POST /api/v1/agents/objects/%s.git/git-upload-pack HTTP/1.1\r\nHost: %s\r\n"+
		"Authorization: Basic %s\r\nGit-Protocol: version=2\r\nContent-Type: application/x-git-upload-pack-request\r\n"+
		"Content-Length: %d\r\n\r\n%s",
		held.assign.Project, address, base64.StdEncoding.EncodeToString([]byte("agent:"+held.key)), len(body), body)
	require.NoError(t, err)
	response, err := http.ReadResponse(bufio.NewReader(connection), nil)
	require.NoError(t, err)
	// the connection first: closing the body alone reads the rest of the answer through the small buffer
	t.Cleanup(func() {
		_ = connection.Close()
		_ = response.Body.Close()
	})
	require.Equal(t, http.StatusOK, response.StatusCode)
	// the pack is under way, then taken no further: the server's write fills the sockets and waits.
	// Little is read: through this buffer a megabyte took half a minute on Linux.
	_, err = io.CopyN(io.Discard, response.Body, 64<<10)
	require.NoError(t, err)
	time.Sleep(2 * time.Second) //nolint:forbidigo // a blocked write shows nothing to await
	require.False(t, collects(), "the answer holds the repository")

	lose()

	require.Eventually(t, collects, 20*time.Second, 20*time.Millisecond)
}

// An agent on another host fetches an assigned run's commit from the server into its real store,
// with the tree the caller pushed (B134).
func TestAnAgentFetchesAPushedRunsCommitFromTheServer(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, key, assign, tree := held.application, held.key, held.assign, held.tree
	store := agentStore(t, application, key)

	directory, err := store.Fetch(t.Context(), assign.Project, "run", assign.Commit)

	require.NoError(t, err)
	fetched := testapplication.NewCheckout(t)
	require.Equal(t, tree, strings.TrimSpace(fetched.Git("--git-dir="+directory, "rev-parse", assign.Commit+"^{tree}")))
	require.Equal(t, tree, assign.Tree)
}

// While a collection holds the repository the agent is told to come again.
func TestAnUploadDuringACollectionIsAnswered503(t *testing.T) {
	t.Parallel()
	held := assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, UploadHoldWait: 200 * time.Millisecond}))
	application, key, assign := held.application, held.key, held.assign
	lock := filepath.Join(application.Execution.Remote.Path(assign.Project), "builder-collection.lock")
	file, err := os.OpenFile(lock, os.O_RDWR, 0) //nolint:gosec // G304: the test's repository
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	require.NoError(t, syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))

	status := requestObjects(t, application, objectsRequest{project: assign.Project.String(), key: key, upload: true, body: fetchRequestOf(64)})

	require.Equal(t, http.StatusServiceUnavailable, status, "after the hold's wait")
}
