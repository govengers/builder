package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// heldCommits is a leading application whose next commit, once armed, lands in the database while
// its answer never reaches the server: a commit whose outcome is unknown (B81).
type heldCommits struct {
	application *testapplication.Application
	observer    *pgx.Conn
	resumes     gate
	mutex       sync.Mutex
	// armed is the statement whose transaction's commit is held, "" for none; inserting is the
	// connection that ran it, until its commit.
	armed     string
	inserting *pgx.Conn
	held      chan *withholding
}

func newHeldCommits(t *testing.T) *heldCommits {
	t.Helper()
	url := postgres.Database(t)
	held := &heldCommits{observer: connect(t, url), resumes: make(gate), held: make(chan *withholding, 1)}
	held.application = testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: held.resumes.wait, WrapDial: withholdingConnections,
		Execution: testapplication.ExecutionOptions{Idle: true},
		BeforeStatement: func(connection *pgx.Conn, statement string) {
			held.mutex.Lock()
			defer held.mutex.Unlock()
			switch {
			case held.armed != "" && strings.Contains(statement, held.armed):
				held.armed, held.inserting = "", connection
			case statement == "commit" && connection == held.inserting:
				held.inserting = nil
				socket := connection.PgConn().Conn().(*withholding) //nolint:forcetypeassert // the test's dialer made every connection
				socket.hold()
				held.held <- socket
			}
		},
	})
	return held
}

// arm holds the commit of the next transaction that runs a statement containing statement.
func (h *heldCommits) arm(statement string) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.armed = statement
}

// post sends a mutation's request as a client does and answers the status, the Retry-After
// header and the body.
func (h *heldCommits) post(t *testing.T, path string, body any) (int, string, []byte) {
	t.Helper()
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, h.application.Server.URL+"/api/v1"+path, bytes.NewReader(encoded))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+testapplication.AdminKey)
	request.Header.Set("Content-Type", "application/json")
	response, err := h.application.Server.Client().Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, response.Header.Get("Retry-After"), answer
}

// landAndLose waits for the armed commit to go out, waits until the database shows what it
// committed (count of query's rows reaches one), and only then fails its answer.
func (h *heldCommits) landAndLose(t *testing.T, query string, arguments ...any) {
	t.Helper()
	socket := <-h.held
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		var count int
		require.NoError(t, h.observer.QueryRow(ctx, query, arguments...).Scan(&count))
		if count == 1 {
			break
		}
		select { // the commit waits for nothing the test holds; it lands within moments
		case <-ctx.Done():
			t.Fatal("the held commit never landed")
		case <-time.After(10 * time.Millisecond):
		}
	}
	socket.fail()
}

// A mutation whose commit's outcome is unknown pauses the server (B81) and answers 503 with
// Retry-After, never a final 500: the client tries again (B131). Any mutation of the API, here
// the creation of a project.
func TestAMutationWhoseCommitsOutcomeIsUnknownAnswers503WithRetryAfter(t *testing.T) {
	t.Parallel()
	held := newHeldCommits(t)
	held.arm("INSERT INTO projects")
	answered := make(chan []any, 1)
	go func() {
		status, retryAfter, body := held.post(t, "/projects", api.CreateProjectRequest{
			Name: "builder", Image: "example.com/sandbox:1",
			Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}},
		})
		answered <- []any{status, retryAfter, string(body)}
	}()
	held.landAndLose(t, "SELECT count(*) FROM projects WHERE name = 'builder'")

	answer := <-answered
	require.Equal(t, http.StatusServiceUnavailable, answer[0], "%v", answer)
	require.Equal(t, "5", answer[1], "Retry-After")
	_, pausedBody := livewire.ResponseFor(leadership.ErrNotLeading)
	expected, err := json.Marshal(pausedBody)
	require.NoError(t, err)
	require.JSONEq(t, string(expected), answer[2].(string), "the body every request of a paused server gets")
	require.Equal(t, leadership.StatePaused, leaderState(held.application.Leader))
}

// The request of a run whose commit landed but whose answer was lost: the client learns nothing
// but a 503, sends the request again with the same request id once the server leads again, and
// gets the run the first request created, with a push token that pushes (B81, B131).
func TestARunRequestRepeatedAfterAnUnknownCommitGetsTheRunItCreated(t *testing.T) {
	t.Parallel()
	held := newHeldCommits(t)
	projectID, _ := project(t, held.application)
	requestID := uuid.Must(uuid.NewV7())
	request := api.RequestRunRequest{Project: "builder", Recipe: "check", RequestID: &requestID}
	held.arm("INSERT INTO runs")
	answered := make(chan int, 1)
	go func() {
		status, _, _ := held.post(t, "/runs", request)
		answered <- status
	}()
	held.landAndLose(t, "SELECT count(*) FROM runs WHERE request_id = $1", requestID)
	require.Equal(t, http.StatusServiceUnavailable, <-answered, "the run exists, but the client never learned it")

	held.resumes <- struct{}{}
	awaitLeaderState(t, held.application.Leader, leadership.StateLeading)
	repeated, err := held.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	var created uuid.UUID
	require.NoError(t, held.observer.QueryRow(t.Context(), "SELECT id FROM runs WHERE request_id = $1", requestID).Scan(&created))
	require.Equal(t, created, repeated.ID, "the run the first request created, no second one")
	require.NotNil(t, repeated.PushToken, "a new push token: the first never reached the client")

	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	output, err := caller.Push(held.application.Server.URL+"/git/builder.git", repeated.ID.String(), *repeated.PushToken, caller.Snapshot()+":"+repeated.RefName)
	require.NoError(t, err, "the new token pushes: %s", output)
	_ = projectID
}

// A request repeated with the same request id answers the run the first created; one that asks
// something else under it is a conflict; a run that left waiting keeps its token (B131).
func TestARunRequestWithARequestIDIsAnsweredOnce(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	requestID := uuid.Must(uuid.NewV7())
	request := api.RequestRunRequest{Project: "builder", Recipe: "check", RequestID: &requestID}

	first, err := admin.RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	again, err := admin.RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	require.Equal(t, first.ID, again.ID)
	require.NotEqual(t, *first.PushToken, *again.PushToken, "the token is rotated while the run waits")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	_, err = caller.Push(application.Server.URL+"/git/builder.git", first.ID.String(), *first.PushToken, caller.Snapshot()+":"+first.RefName)
	require.Error(t, err, "the first token no longer pushes")

	_, err = admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, RequestID: &requestID}, nil)
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusConflict, refusal.Status, "the request id names another request")

	withRef := uuid.Must(uuid.NewV7())
	byRef := api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, RequestID: &withRef}
	queued, err := admin.RequestRun(t.Context(), byRef, nil)
	require.NoError(t, err)
	application.AwaitIntake(t, queued.ID)
	repeated, err := admin.RequestRun(t.Context(), byRef, nil)
	require.NoError(t, err)
	require.Equal(t, queued.ID, repeated.ID)
	require.Nil(t, repeated.PushToken, "a run with ref has none")

	other, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.NotEqual(t, first.ID, other.ID, "a request without an id creates a run every time")
}

// End to end, the CLI's client against the server: its run request's commit lands but its answer
// is lost, the server pauses and answers 503, the client waits and sends the request again with
// the same request id once the server leads again, and gets the run that exists, with a push token
// that pushes; one run, never two (B81, B131).
func TestTheCLIGetsTheRunItsUnknownCommitCreated(t *testing.T) {
	t.Parallel()
	held := newHeldCommits(t)
	project(t, held.application)
	var resumed sync.Once
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: held.application.Server.URL, APIKey: testapplication.AdminKey,
		RetryWait: func(int) time.Duration {
			resumed.Do(func() {
				held.resumes <- struct{}{}
				awaitLeaderState(t, held.application.Leader, leadership.StateLeading)
			})
			return time.Millisecond
		},
	})
	require.NoError(t, err)
	held.arm("INSERT INTO runs")
	answered := make(chan cli.RequestedRun, 1)
	failed := make(chan error, 1)
	go func() {
		requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "builder", Recipe: "check", RequestID: uuid.New()})
		if err != nil {
			failed <- err
			return
		}
		answered <- requested
	}()
	held.landAndLose(t, "SELECT count(*) FROM runs")

	var requested cli.RequestedRun
	select {
	case requested = <-answered:
	case err := <-failed:
		t.Fatalf("the request failed: %v", err)
	}
	var runs int
	var created string
	require.NoError(t, held.observer.QueryRow(t.Context(), "SELECT count(*), min(id::text) FROM runs").Scan(&runs, &created))
	require.Equal(t, 1, runs, "one run, never two")
	require.Equal(t, created, requested.Run.ID, "the run the lost commit created")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	output, err := caller.Push(held.application.Server.URL+"/git/builder.git", requested.Run.ID, requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, "its token pushes: %s", output)
}

// The nil UUID is no request id: it would make every client that forgot to set one share one
// request (B131).
func TestARunRequestWithTheNilRequestIDIsRefused(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)

	_, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", RequestID: &uuid.Nil}, nil)

	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusBadRequest, refusal.Status)
}

// A repeat is answered by its run before the project is asked: one whose recipe the project lost
// since still gets its run, while a new request of that recipe is refused (B131).
func TestARepeatWhoseRecipeTheProjectLostAnswersItsRun(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	requestID := uuid.Must(uuid.NewV7())
	request := api.RequestRunRequest{Project: "builder", Recipe: "check", RequestID: &requestID}
	first, err := admin.RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	_, err = admin.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{
		Recipes: []api.Recipe{{Name: "lint", Command: []string{"just", "lint"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)

	again, err := admin.RequestRun(t.Context(), request, nil)

	require.NoError(t, err)
	require.Equal(t, first.ID, again.ID)
	require.NotNil(t, again.PushToken, "the run still waits for its push")
	_, err = admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusBadRequest, refusal.Status, "a new request of the lost recipe is refused")
}

// The CLI's client against the server through a proxy that loses the answer to the first run's
// request after the server sent it: on the connection the client reused, Go's transport sends the
// request again by itself under the same Idempotency-Key, which the server refuses to replay (the
// answer held the push token). The CLI takes that refusal for no answer, asks again under a key
// of its own, and gets the run by its request id: one run, whose token pushes (B131).
func TestTheCLIGetsItsRunThoughTheTransportResentIt(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	proxy := newLosingProxy(t, application.Server.URL)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: proxy.server.URL, APIKey: testapplication.AdminKey, RetryWait: func(int) time.Duration { return time.Millisecond },
	})
	require.NoError(t, err)
	_, err = apiClient.Runs(t.Context(), cli.RunFilter{Project: "builder"}) // a connection the request reuses
	require.NoError(t, err)

	requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "builder", Recipe: "check", RequestID: uuid.New()})

	require.NoError(t, err)
	require.Contains(t, proxy.answers(), "POST "+strconv.Itoa(http.StatusConflict)+" resent", "the transport sent the lost attempt again by itself")
	runs, err := apiClient.Runs(t.Context(), cli.RunFilter{Project: "builder"})
	require.NoError(t, err)
	require.Len(t, runs, 1, "one run, never two")
	require.Equal(t, runs[0].ID, requested.Run.ID)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.Run.ID, requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, "its token pushes: %s", output)
}

// losingProxy forwards every request to the server and its answer back, except the answer to the
// first POST, which it loses: it closes the client's connection once the server answered.
type losingProxy struct {
	server  *httptest.Server
	mutex   sync.Mutex
	lost    bool
	keys    map[string]bool
	written []string
}

func newLosingProxy(t *testing.T, target string) *losingProxy {
	t.Helper()
	proxy := &losingProxy{keys: map[string]bool{}}
	proxy.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		require.NoError(t, err)
		outgoing, err := http.NewRequestWithContext(request.Context(), request.Method, target+request.URL.RequestURI(), bytes.NewReader(body)) //nolint:gosec // G704: the test's own server, the only target
		require.NoError(t, err)
		outgoing.Header = request.Header.Clone()
		response, err := http.DefaultTransport.RoundTrip(outgoing)
		require.NoError(t, err)
		defer func() { _ = response.Body.Close() }()
		answer, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		if proxy.loses(request, response.StatusCode) {
			connection, _, err := writer.(http.Hijacker).Hijack()
			require.NoError(t, err)
			_ = connection.Close()
			return
		}
		for name, values := range response.Header {
			writer.Header()[name] = values
		}
		writer.WriteHeader(response.StatusCode)
		_, _ = writer.Write(answer)
	}))
	t.Cleanup(proxy.server.Close)
	return proxy
}

// loses records the server's answer to request and says whether to lose it.
func (p *losingProxy) loses(request *http.Request, status int) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	key := request.Header.Get(client.IdempotencyKeyHeader)
	answer := request.Method + " " + strconv.Itoa(status)
	if key != "" && p.keys[key] {
		answer += " resent"
	}
	p.keys[key] = true
	p.written = append(p.written, answer)
	if request.Method != http.MethodPost || p.lost {
		return false
	}
	p.lost = true
	return true
}

func (p *losingProxy) answers() []string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]string(nil), p.written...)
}
