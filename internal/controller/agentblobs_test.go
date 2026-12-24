package controller_test

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// agentFiles are the real client of an agent on another host.
func agentFiles(t *testing.T, application *testapplication.Application, key string) hostshare.Files {
	t.Helper()
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: application.Server.URL, Key: key})
	require.NoError(t, err)
	return files
}

// writtenFile is a new file with content: its path and its sha256.
func writtenFile(t *testing.T, content string) (string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	digest := sha256.Sum256([]byte(content))
	return path, hex.EncodeToString(digest[:])
}

// blobsOf are the names in the project's directory of blobs.
func blobsOf(t *testing.T, application *testapplication.Application, project uuid.UUID) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, project.String()))
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	names := []string{}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// A file an assignment puts is kept once under its hash and read back by it, byte for byte and
// executable as asked (B144).
func TestAnAssignmentsFilesGoThroughTheServer(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	files, assignment := agentFiles(t, held.application, held.key), held.assign.Assignment
	random := make([]byte, 3<<20)
	_, err := rand.Read(random)
	require.NoError(t, err)

	for name, content := range map[string]string{"bin/program": string(random), "empty": ""} {
		path, hash := writtenFile(t, content)
		for _, again := range []string{name, name, "copy/of/" + name} {
			answered, err := files.Put(t.Context(), assignment, again, path, true)
			require.NoError(t, err, again)
			require.Equal(t, hash, answered)
		}
		destination := filepath.Join(t.TempDir(), "got")

		require.NoError(t, files.Get(t.Context(), assignment, hash, destination, true))

		got, err := os.ReadFile(destination) //nolint:gosec // G304: the test's file
		require.NoError(t, err)
		require.Equal(t, content, string(got), name)
		information, err := os.Stat(destination)
		require.NoError(t, err)
		require.NotZero(t, information.Mode()&0o100, name)
	}
	require.Len(t, blobsOf(t, held.application, held.assign.Project), 2)

	_, unknown := writtenFile(t, "never put")
	destination := filepath.Join(t.TempDir(), "got")
	require.ErrorIs(t, files.Get(t.Context(), assignment, unknown, destination, false), hostshare.ErrNoFile)
	require.NoFileExists(t, destination)
}

// A run holds a bounded number of files, however they are named: one more is refused, one of a
// name it has already replaces it (B140, B144).
func TestARunHoldsABoundedNumberOfFiles(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	files, assignment := agentFiles(t, held.application, held.key), held.assign.Assignment
	path, hash := writtenFile(t, "content")
	_, err := held.application.Pool.Exec(t.Context(), `INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
		SELECT $1, 'more/' || number, $2, 7, false, false FROM generate_series(1, $3) AS number`, assignment, hash, model.MaximumRunFiles)
	require.NoError(t, err)

	_, err = files.Put(t.Context(), assignment, "one-more", path, false)
	require.ErrorIs(t, err, hostshare.ErrFileTooLarge)
	_, err = files.Put(t.Context(), assignment, "more/1", path, false)
	require.NoError(t, err)
}

// blobRequest is a request on the files' route; the zero value of a field is the right one.
type blobRequest struct {
	method, hash, assignment, user, key, name, body string
	unsized                                         bool
}

func requestBlob(t *testing.T, application *testapplication.Application, asked blobRequest) int {
	t.Helper()
	var body io.Reader
	if asked.method == http.MethodPut {
		body = strings.NewReader(asked.body)
		if asked.unsized {
			body = io.MultiReader(body) // no length is known of it
		}
	}
	url := application.Server.URL + "/api/v1/agents/blobs/" + asked.hash + "?assignment=" + asked.assignment + "&name=" + asked.name
	request, err := http.NewRequestWithContext(t.Context(), asked.method, url, body)
	require.NoError(t, err)
	if asked.user == "" {
		asked.user = "agent"
	}
	request.SetBasicAuth(asked.user, asked.key)
	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	return response.StatusCode
}

// Only the agent that holds the assignment puts and reads its run's files, and only the bytes of
// the hash are kept (B144).
func TestTheFilesAreServedToTheHolderOfTheAssignmentAlone(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application, key, assignment := held.application, held.key, held.assign.Assignment.String()
	_, other := application.IssueAgentKey(t, "agent-2")
	_, member := application.IssueKey(t, "member", model.RoleMember)
	revokedID, revoked := application.IssueAgentKey(t, "agent-3")
	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: revokedID}, nil)
	require.NoError(t, err)
	_, hash := writtenFile(t, "content")
	put := blobRequest{method: http.MethodPut, hash: hash, assignment: assignment, key: key, name: "out", body: "content"}
	with := func(change func(*blobRequest)) blobRequest {
		changed := put
		change(&changed)
		return changed
	}

	for _, tried := range []struct {
		name    string
		request blobRequest
		status  int
	}{
		{"other bytes than the hash's", with(func(r *blobRequest) { r.body = "contenu" }), http.StatusUnprocessableEntity},
		{"no length", with(func(r *blobRequest) { r.unsized = true }), http.StatusLengthRequired},
		{"a name above the run", with(func(r *blobRequest) { r.name = "../out" }), http.StatusBadRequest},
		{"an absolute name", with(func(r *blobRequest) { r.name = "/out" }), http.StatusBadRequest},
		{"no name", with(func(r *blobRequest) { r.name = "" }), http.StatusBadRequest},
		{"no hash", with(func(r *blobRequest) { r.hash = "program" }), http.StatusNotFound},
		{"another agent", with(func(r *blobRequest) { r.key = other }), http.StatusNotFound},
		{"an unknown assignment", with(func(r *blobRequest) { r.assignment = uuid.NewString() }), http.StatusNotFound},
		{"a member's key", with(func(r *blobRequest) { r.key = member }), http.StatusUnauthorized},
		{"the admin's key", with(func(r *blobRequest) { r.key = testapplication.AdminKey }), http.StatusUnauthorized},
		{"a revoked key", with(func(r *blobRequest) { r.key = revoked }), http.StatusUnauthorized},
		{"another user", with(func(r *blobRequest) { r.user = "builder" }), http.StatusUnauthorized},
	} {
		require.Equal(t, tried.status, requestBlob(t, application, tried.request), tried.name)
		require.Empty(t, blobsOf(t, application, held.assign.Project), "%s leaves nothing", tried.name)
	}

	require.Equal(t, http.StatusCreated, requestBlob(t, application, put))
	require.Equal(t, http.StatusOK, requestBlob(t, application, with(func(r *blobRequest) { r.body = "ignored" })), "the server has the hash")
	stored := filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, held.assign.Project.String(), hash)
	require.NoError(t, os.Truncate(stored, 0))
	require.Equal(t, http.StatusCreated, requestBlob(t, application, put), "a damaged blob is put again")
	restored, err := os.ReadFile(stored) //nolint:gosec // G304: the test's file
	require.NoError(t, err)
	require.Equal(t, "content", string(restored))
	require.Equal(t, http.StatusOK, requestBlob(t, application, with(func(r *blobRequest) { r.method = http.MethodHead })))
	require.Equal(t, http.StatusNotFound, requestBlob(t, application, with(func(r *blobRequest) { r.method, r.key = http.MethodGet, other })))

	exit := 0
	held.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: held.assign.Assignment, Fence: held.assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var settled protocol.Settled
	held.agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, http.StatusNotFound, requestBlob(t, application, with(func(r *blobRequest) { r.method = http.MethodGet })), "its assignment ended")
	require.Equal(t, http.StatusNotFound, requestBlob(t, application, put), "its assignment ended")
}

// An upload whose assignment ends while its bytes come is refused and leaves nothing (B144).
func TestAnUploadThatOutlivesItsAssignmentIsRefused(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	finish := halfUpload(t, held, "out")
	exit := 0
	held.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: held.assign.Assignment, Fence: held.assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var settled protocol.Settled
	held.agent.Read(protocol.TypeSettled, &settled)

	require.Equal(t, http.StatusNotFound, finish())

	require.Empty(t, blobsOf(t, held.application, held.assign.Project))
}

// A file over the bound, a run's files over theirs and a volume under its floor are refused (B144).
func TestTheFilesBoundsAreRefused(t *testing.T) {
	t.Parallel()
	bounded := func(t *testing.T, bounds model.BlobBounds) (hostshare.Files, heldRun) {
		t.Helper()
		held := assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, BlobBounds: bounds}))
		return agentFiles(t, held.application, held.key), held
	}
	put := func(t *testing.T, files hostshare.Files, held heldRun, name, content string) error {
		t.Helper()
		path, _ := writtenFile(t, content)
		_, err := files.Put(t.Context(), held.assign.Assignment, name, path, false)
		return err
	}

	files, held := bounded(t, model.BlobBounds{FileBytes: 10, RunBytes: 15})
	require.ErrorIs(t, put(t, files, held, "large", "eleven byte"), hostshare.ErrFileTooLarge)
	require.NoError(t, put(t, files, held, "first", "8 bytes."))
	require.ErrorIs(t, put(t, files, held, "second", "8 other."), hostshare.ErrFileTooLarge)
	require.Len(t, blobsOf(t, held.application, held.assign.Project), 1, "a refused upload leaves no bytes")
	require.ErrorIs(t, put(t, files, held, "second", "8 bytes."), hostshare.ErrFileTooLarge, "a hash the server has counts alike")
	require.NoError(t, put(t, files, held, "first", "8 other."), "replacing a name frees its bytes")

	files, held = bounded(t, model.BlobBounds{FileBytes: 10, RunBytes: 15, DiskFloor: math.MaxInt64 / 2})
	require.ErrorIs(t, put(t, files, held, "out", "8 bytes."), hostshare.ErrNoServerRoom)
	require.Empty(t, blobsOf(t, held.application, held.assign.Project))
}

// The leadership's end ends an upload that stalls, which the agent then tries again.
func TestTheLeadershipsEndInterruptsAStalledBlobUpload(t *testing.T) {
	t.Parallel()
	held, lose := leadingWithAnAgent(t)
	// taken before the leadership ends: the gate's refusal would reach a sender without
	// `Expect: 100-continue`, as this one is, only after the body it stalls on
	status, _ := takenUpload(t, held, "out")

	lose()

	select {
	case answered := <-status:
		require.Equal(t, http.StatusServiceUnavailable, answered)
	case <-time.After(20 * time.Second):
		require.Fail(t, "the upload still waits")
	}
}

// A run's files are its source's when it is answered from the record, but what only a build
// needed, and go with the run's files; a blob goes once no run names it (B75, B144).
func TestARunsFilesFollowItThroughTheRecord(t *testing.T) {
	t.Parallel()
	var offset atomic.Int64
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		HousekeepingNow: func() time.Time { return time.Now().Add(time.Duration(offset.Load())) },
	})
	newProject(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	push := func() uuid.UUID {
		requested := requestRun(t, application, "builder")
		output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
		require.NoError(t, err, output)
		return requested.ID
	}
	source := push()
	awaitVerdict(t, application, source, "green")
	run, err := application.Runs.ByID(t.Context(), source)
	require.NoError(t, err)
	directory := filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, run.ProjectID.String())
	require.NoError(t, os.MkdirAll(directory, 0o700))
	kept := map[string]string{}
	for name, transient := range map[string]bool{"report": false, "test-binary": true} {
		_, hash := writtenFile(t, name)
		require.NoError(t, os.WriteFile(filepath.Join(directory, hash), []byte(name), 0o600))
		_, err := application.Pool.Exec(t.Context(),
			"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, $2, $3, $4, false, $5)",
			source, name, hash, len(name), transient)
		require.NoError(t, err)
		kept[name] = hash
	}
	has := func(run uuid.UUID, name string) bool {
		var found bool
		require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM run_blobs WHERE run_id = $1 AND sha256 = $2)", run, kept[name]).Scan(&found))
		return found
	}
	pass := func() []string {
		require.NoError(t, application.Execution.Housekeeping.Pass(t.Context()))
		return blobsOf(t, application, run.ProjectID)
	}

	answered := push()
	application.Events.AwaitFields(t, map[string]string{"name": "run.answer", "run.id": answered.String()})

	require.True(t, has(answered, "report"), "an answered run has its source's files")
	require.False(t, has(answered, "test-binary"))
	require.Len(t, pass(), 2, "used within the hour")
	require.False(t, has(source, "test-binary"), "the ended run's build file is dropped")
	offset.Store(int64(2 * time.Hour))
	require.Equal(t, []string{kept["report"]}, pass())

	// A source is kept while an answer of it is within the retention: this one's is not.
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET finished_at = now() - interval '40 days' WHERE id = $1", answered)
	require.NoError(t, err)
	endedLongAgo(t, application, source)
	require.Equal(t, []string{kept["report"]}, pass(), "the answered run names the blob still")
	require.False(t, has(source, "report"))

	endedLongAgo(t, application, answered)
	require.Empty(t, pass())
}

// halfUpload starts an upload of "content" for the held run and sends its first bytes; finish
// sends the rest and answers the status.
func halfUpload(t *testing.T, held heldRun, name string) (finish func() int) {
	t.Helper()
	_, finish = takenUpload(t, held, name)
	return finish
}

// takenUpload is an upload the server is taking which stalls after four of its seven bytes:
// status is what it is answered, finish sends the rest and answers that.
func takenUpload(t *testing.T, held heldRun, name string) (answered <-chan int, finish func() int) {
	t.Helper()
	_, hash := writtenFile(t, "content")
	body, unsent := io.Pipe()
	t.Cleanup(func() { _ = unsent.Close() })
	url := held.application.Server.URL + "/api/v1/agents/blobs/" + hash + "?assignment=" + held.assign.Assignment.String() + "&name=" + name
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, url, body)
	require.NoError(t, err)
	request.ContentLength = 7
	request.SetBasicAuth("agent", held.key)
	status := make(chan int, 1)
	before := len(blobsOf(t, held.application, held.assign.Project))
	go func() {
		response, err := held.application.Server.Client().Do(request)
		if err != nil {
			status <- 0
			return
		}
		_ = response.Body.Close()
		status <- response.StatusCode
	}()
	_, err = unsent.Write([]byte("cont"))
	require.NoError(t, err)
	// the upload is being written, so it was authorized
	require.Eventually(t, func() bool {
		entries, err := os.ReadDir(filepath.Join(held.application.Execution.DataDirectory, blobs.DirectoryName, held.assign.Project.String()))
		return err == nil && len(entries) > before
	}, 20*time.Second, 10*time.Millisecond)
	return status, func() int {
		_, err := unsent.Write([]byte("ent"))
		require.NoError(t, err)
		return <-status
	}
}

// A key revoked while its upload's bytes come writes nothing; a write names the agent it was.
func TestAKeyRevokedDuringAnUploadWritesNothing(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application := held.application
	files := agentFiles(t, application, held.key)
	path, _ := writtenFile(t, "first")
	_, err := files.Put(t.Context(), held.assign.Assignment, "first", path, false)
	require.NoError(t, err)
	keys, err := application.Client(t, testapplication.AdminKey).GetKeys(t.Context())
	require.NoError(t, err)
	var agent uuid.UUID
	for _, key := range keys.Items {
		if key.Name == "agent-1" {
			agent = key.ID
		}
	}
	var writer string
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT actor::text FROM livewire_audit WHERE mutation = 'putRunBlob'").Scan(&writer))
	require.Contains(t, writer, agent.String())
	finish := halfUpload(t, held, "out")
	_, err = application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: agent}, nil)
	require.NoError(t, err)

	require.Equal(t, http.StatusUnauthorized, finish())

	require.Len(t, blobsOf(t, application, held.assign.Project), 1, "nothing of it is left")
}

// Two uploads that each fit under the run's bound alone: the one over it leaves nothing.
func TestAnUploadRefusedAtItsRecordLeavesNothing(t *testing.T) {
	t.Parallel()
	held := assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, BlobBounds: model.BlobBounds{FileBytes: 10, RunBytes: 10},
	}))
	first := halfUpload(t, held, "first")
	second := halfUpload(t, held, "second")

	require.ElementsMatch(t, []int{http.StatusCreated, http.StatusRequestEntityTooLarge}, []int{first(), second()})

	require.Len(t, blobsOf(t, held.application, held.assign.Project), 1)
}

// A file the record names and this disk lacks is not lost while a new leader has not looked for it
// everywhere (B166): the agent is told to come again.
func TestAFileANewLeaderStillLacksIsAskedForAgain(t *testing.T) {
	t.Parallel()
	var complete atomic.Bool
	held := assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, Complete: complete.Load}))
	application, assignment := held.application, held.assign.Assignment.String()
	_, hash := writtenFile(t, "content")
	put := blobRequest{method: http.MethodPut, hash: hash, assignment: assignment, key: held.key, name: "out", body: "content"}
	require.Equal(t, http.StatusCreated, requestBlob(t, application, put))
	require.NoError(t, os.Remove(filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, held.assign.Project.String(), hash)))
	get := put
	get.method, get.body = http.MethodGet, ""

	require.Equal(t, http.StatusServiceUnavailable, requestBlob(t, application, get))

	complete.Store(true)
	require.Equal(t, http.StatusNotFound, requestBlob(t, application, get))
}

// Completeness is asked before the file is opened, and a cut file is as good as missing (B166).
func TestACutOrJustArrivedFileIsNotAnsweredWrong(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"cut", "arrives"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			var stored string
			complete := func() bool {
				if mode == "cut" {
					return false
				}
				assert.NoError(t, os.WriteFile(stored, []byte("content"), 0o600))
				return true
			}
			held := assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, Complete: complete}))
			application := held.application
			_, hash := writtenFile(t, "content")
			put := blobRequest{method: http.MethodPut, hash: hash, assignment: held.assign.Assignment.String(), key: held.key, name: "out", body: "content"}
			require.Equal(t, http.StatusCreated, requestBlob(t, application, put))
			stored = filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, held.assign.Project.String(), hash)
			get := put
			get.method, get.body = http.MethodGet, ""
			if mode == "cut" {
				require.NoError(t, os.Truncate(stored, 0))
				require.Equal(t, http.StatusServiceUnavailable, requestBlob(t, application, get))
				return
			}
			require.NoError(t, os.Remove(stored))
			require.NotEqual(t, http.StatusNotFound, requestBlob(t, application, get))
			require.Equal(t, http.StatusOK, requestBlob(t, application, get))
		})
	}
}
