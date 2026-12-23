package controller_test

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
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
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	newProject(t, application, "builder")
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	requested := requestRun(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	return heldRun{application: application, agent: agent, key: key, assign: assign, tree: caller.Git("rev-parse", commit+"^{tree}")}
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
	over := make([]byte, 8<<20+1)
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, err = writer.Write(over)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	for name, tried := range map[string]struct {
		request objectsRequest
		status  int
	}{
		"the holder":                    {objectsRequest{project: project, key: key}, http.StatusOK},
		"another agent":                 {objectsRequest{project: project, key: other}, http.StatusNotFound},
		"another agent's upload":        {objectsRequest{project: project, key: other, upload: true}, http.StatusNotFound},
		"an unknown project":            {objectsRequest{project: uuid.NewString(), key: key}, http.StatusNotFound},
		"a project's name":              {objectsRequest{project: "builder", key: key}, http.StatusNotFound},
		"a member's key":                {objectsRequest{project: project, key: member}, http.StatusUnauthorized},
		"the admin's key":               {objectsRequest{project: project, key: testapplication.AdminKey}, http.StatusUnauthorized},
		"a revoked key":                 {objectsRequest{project: project, key: revoked}, http.StatusUnauthorized},
		"another user":                  {objectsRequest{project: project, key: key, user: "builder"}, http.StatusUnauthorized},
		"no protocol version":           {objectsRequest{project: project, key: key, version: "none"}, http.StatusBadRequest},
		"protocol version 0":            {objectsRequest{project: project, key: key, version: "version=0"}, http.StatusBadRequest},
		"a body over the bound":         {objectsRequest{project: project, key: key, upload: true, body: over}, http.StatusRequestEntityTooLarge},
		"a gzip body over the bound":    {objectsRequest{project: project, key: key, upload: true, body: compressed.Bytes(), gzipped: true}, http.StatusRequestEntityTooLarge},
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

// An agent on another host fetches an assigned run's commit from the server into its real store,
// with the tree the caller pushed (B134).
func TestAnAgentFetchesAPushedRunsCommitFromTheServer(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, key, assign, tree := held.application, held.key, held.assign, held.tree
	source, err := hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: application.Server.URL, Key: key})
	require.NoError(t, err)
	store, err := hostshare.New(&hostshare.Options{
		DataDirectory: t.TempDir(), Home: t.TempDir(), Registerer: prometheus.NewRegistry(), Namespace: "builder", Source: source,
	})
	require.NoError(t, err)

	directory, err := store.Fetch(t.Context(), assign.Project, "run", assign.Commit)

	require.NoError(t, err)
	fetched := testapplication.NewCheckout(t)
	require.Equal(t, tree, strings.TrimSpace(fetched.Git("--git-dir="+directory, "rev-parse", assign.Commit+"^{tree}")))
	require.Equal(t, tree, assign.Tree)
}

// While a collection holds the repository the agent is told to come again.
func TestAnUploadDuringACollectionIsAnswered503(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, key, assign := held.application, held.key, held.assign
	lock := filepath.Join(application.Execution.Remote.Path(assign.Project), "builder-collection.lock")
	file, err := os.OpenFile(lock, os.O_RDWR, 0) //nolint:gosec // G304: the test's repository
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	require.NoError(t, syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))

	status := requestObjects(t, application, objectsRequest{project: assign.Project.String(), key: key, upload: true, body: []byte("0000")})

	require.Equal(t, http.StatusServiceUnavailable, status, "after the hold's wait")
}
