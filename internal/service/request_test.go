package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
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
	"github.com/govengers/builder/internal/patience"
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
	return newHeldCommitsWith(t, testapplication.ExecutionOptions{Idle: true})
}

// newHeldCommitsWith is newHeldCommits with an execution of its own.
func newHeldCommitsWith(t *testing.T, execution testapplication.ExecutionOptions) *heldCommits {
	t.Helper()
	url := maintained.Database(t)
	held := &heldCommits{observer: connect(t, url), resumes: make(gate), held: make(chan *withholding, 1)}
	held.application = testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: held.resumes.wait, WrapDial: withholdingConnections,
		Execution: execution,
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
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the pace of a look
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
	require.Equal(t, "1", answer[1], "Retry-After")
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

// End to end: an interrupt of `builder run --ref --cancel-on-interrupt` after the run's commit
// landed and its answer was lost. A run with a ref has no push that would end it: the CLI asks
// again under its request id, learns the run and cancels it (B131).
func TestAnInterruptedCLICancelsTheRunItsLostAnswerLeft(t *testing.T) {
	t.Parallel()
	held := newHeldCommits(t)
	project(t, held.application)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("main.go", "package main\n")
	commit := checkout.Snapshot()
	held.arm("INSERT INTO runs")
	ctx, interrupt := context.WithCancel(t.Context())
	defer interrupt()

	running := startCLIIn(ctx, t, checkout.Directory, held.application.Server.URL,
		"run", "check", "--project", "builder", "--ref", commit, "--cancel-on-interrupt", "--json")
	held.landAndLose(t, "SELECT count(*) FROM runs")
	interrupt()
	held.resumes <- struct{}{}

	code, _ := running.events(t)
	require.Equal(t, cli.ExitCancelled, code, running.stderr.String())
	var runs, cancelled int
	require.NoError(t, held.observer.QueryRow(t.Context(), "SELECT count(*), count(*) FILTER (WHERE state = 'cancelled') FROM runs").Scan(&runs, &cancelled))
	require.Equal(t, []int{1, 1}, []int{runs, cancelled}, "one run, cancelled")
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
	_, err = caller.Push(application.Server.URL+"/git/builder.git", again.ID.String(), *again.PushToken, caller.Snapshot()+":"+again.RefName)
	require.NoError(t, err, "the repeat's token pushes")
	application.AwaitIntake(t, first.ID)
	afterPush, err := admin.RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	require.Equal(t, first.ID, afterPush.ID)
	require.Nil(t, afterPush.PushToken, "a run that got its push answers no token")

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
		Patience: patience.Limits{InitialBackoff: time.Millisecond},
	})
	require.NoError(t, err)
	held.arm("INSERT INTO runs")
	answered := make(chan cli.RequestedRun, 1)
	failed := make(chan error, 1)
	go func() {
		requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{
			Project: "builder", Recipe: "check", RequestID: uuid.New(),
			Lost: func(error, time.Duration) { // the server paused: it leads again before the next attempt
				resumed.Do(func() {
					held.resumes <- struct{}{}
					awaitLeaderState(t, held.application.Leader, leadership.StateLeading)
				})
			},
		})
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
	proxy := newLosingProxy(t, application.Server.URL, nil)

	requested, again, err := requestThrough(t.Context(), proxy)

	require.NoError(t, err)
	require.Empty(t, proxy.failures())
	require.Contains(t, proxy.answers(), "POST "+strconv.Itoa(http.StatusConflict)+" resent", "the transport sent the lost attempt again by itself")
	requireTheOneRunPushes(t, application, requested, again)
}

// The same through a proxy that cuts the connection while the server still works on the first
// attempt (here: it waits for the project's row): the transport's resend meets the first attempt
// in progress and gets 409 in_progress. The CLI takes that for no answer as well, and its next
// attempt gets the run once the first committed (B131).
func TestTheCLIGetsItsRunThoughTheTransportResentItWhileItRan(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	holding, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = holding.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = holding.Exec(t.Context(), "SELECT 1 FROM projects WHERE name = 'builder' FOR UPDATE")
	require.NoError(t, err)
	proxy := newLosingProxy(t, application.Server.URL, func() error { return awaitALockWait(application) })
	type answer struct {
		requested cli.RequestedRun
		again     func() (cli.RequestedRun, error)
		err       error
	}
	answered := make(chan answer, 1)
	go func() {
		requested, again, err := requestThrough(t.Context(), proxy)
		answered <- answer{requested: requested, again: again, err: err}
	}()

	require.Eventually(t, func() bool {
		return slices.Contains(proxy.answers(), "POST "+strconv.Itoa(http.StatusConflict)+" resent")
	}, testapplication.AwaitDeadline, 5*time.Millisecond, "the transport's resend met the first attempt in progress")
	require.NoError(t, holding.Rollback(t.Context()))

	got := <-answered
	require.NoError(t, got.err)
	require.Empty(t, proxy.failures())
	requireTheOneRunPushes(t, application, got.requested, got.again)
}

// requestThrough requests a run through the proxy as the CLI does, on a connection an earlier
// request opened, as after the CLI's own earlier attempts. One connection per host at most: the
// request waits for the earlier one's to be idle again instead of racing it with a new one, so
// it always reuses it.
// It answers besides how to ask again under the same request id, as the CLI does once when its
// push is refused for its token.
func requestThrough(ctx context.Context, proxy *losingProxy) (cli.RequestedRun, func() (cli.RequestedRun, error), error) {
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: proxy.server.URL, APIKey: testapplication.AdminKey, Patience: patience.Limits{InitialBackoff: time.Millisecond},
		Transport: &http.Transport{MaxConnsPerHost: 1},
	})
	if err != nil {
		return cli.RequestedRun{}, nil, err
	}
	if _, err := apiClient.Runs(ctx, cli.RunFilter{Project: "builder"}); err != nil { // a connection the request reuses
		return cli.RequestedRun{}, nil, err
	}
	request := cli.RunRequest{Project: "builder", Recipe: "check", RequestID: uuid.New()}
	again := func() (cli.RequestedRun, error) { return apiClient.RequestRun(ctx, request) }
	requested, err := again()
	return requested, again, err
}

// requireTheOneRunPushes requires that the project holds one run, the one requested, and that
// its token pushes. Two attempts that both reached the server each replace the token, and the
// one that commits last wins: the CLI's push, refused for its token, asks again once under the
// same request id (B131), and so does this.
func requireTheOneRunPushes(t *testing.T, application *testapplication.Application, requested cli.RequestedRun, again func() (cli.RequestedRun, error)) {
	t.Helper()
	var runs int
	var created string
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*), min(id::text) FROM runs").Scan(&runs, &created))
	require.Equal(t, 1, runs, "one run, never two")
	require.Equal(t, created, requested.Run.ID)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.Run.ID, requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	if err != nil && strings.Contains(output+err.Error(), "terminal prompts disabled") {
		renewed, renewError := again()
		require.NoError(t, renewError)
		require.Equal(t, requested.Run.ID, renewed.Run.ID, "asked again, the same run")
		output, err = caller.Push(application.Server.URL+"/git/builder.git", renewed.Run.ID, renewed.PushToken, caller.Snapshot()+":"+renewed.RefName)
	}
	require.NoError(t, err, "its token pushes: %s", output)
}

// awaitALockWait waits until a statement of the application's database waits for a lock.
func awaitALockWait(application *testapplication.Application) error {
	ctx, cancel := context.WithTimeout(context.Background(), testapplication.AwaitDeadline)
	defer cancel()
	for {
		var waiting int
		err := application.Pool.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
		if err != nil || waiting > 0 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond): //nolint:forbidigo // the pace of a look
		}
	}
}

// losingProxy forwards every request to the server and its answer back, but loses the first
// POST's answer: it closes the client's connection once the server answered or, with
// whileRunning, once whileRunning returned, while the server still works on it. A failure of
// its own it answers 502 and records for the test.
type losingProxy struct {
	server       *httptest.Server
	target       string
	whileRunning func() error
	cut          sync.WaitGroup
	mutex        sync.Mutex
	lost         bool
	keys         map[string]bool
	written      []string
	failed       []error
}

func newLosingProxy(t *testing.T, target string, whileRunning func() error) *losingProxy {
	t.Helper()
	proxy := &losingProxy{target: target, whileRunning: whileRunning, keys: map[string]bool{}}
	proxy.server = httptest.NewServer(http.HandlerFunc(proxy.serve))
	t.Cleanup(func() {
		proxy.server.Close()
		proxy.cut.Wait()
	})
	return proxy
}

func (p *losingProxy) serve(writer http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(request.Body)
	if err != nil {
		p.fail(writer, err)
		return
	}
	resent := p.arrived(request)
	outgoing, err := http.NewRequestWithContext(context.WithoutCancel(request.Context()), request.Method, p.target+request.URL.RequestURI(), bytes.NewReader(body)) //nolint:gosec // G704: the test's own server, the only target
	if err != nil {
		p.fail(writer, err)
		return
	}
	outgoing.Header = request.Header.Clone()
	if p.cutsWhileRunning(request) {
		p.cut.Add(1)
		go func() {
			defer p.cut.Done()
			status, _, err := forward(outgoing)
			p.record(request, status, resent, err)
		}()
		if err := p.whileRunning(); err != nil {
			p.fail(writer, err)
			return
		}
		p.close(writer)
		return
	}
	status, response, err := forward(outgoing)
	if err != nil {
		p.fail(writer, err)
		return
	}
	if p.record(request, status, resent, nil) {
		p.close(writer)
		return
	}
	for name, values := range response.header {
		writer.Header()[name] = values
	}
	writer.WriteHeader(status)
	_, _ = writer.Write(response.body)
}

// proxied is the server's answer the proxy holds.
type proxied struct {
	header http.Header
	body   []byte
}

func forward(outgoing *http.Request) (int, proxied, error) {
	response, err := http.DefaultTransport.RoundTrip(outgoing)
	if err != nil {
		return 0, proxied{}, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	return response.StatusCode, proxied{header: response.Header, body: body}, err
}

// arrived says whether the request carries an Idempotency-Key the proxy saw before.
func (p *losingProxy) arrived(request *http.Request) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	key := request.Header.Get(client.IdempotencyKeyHeader)
	resent := key != "" && p.keys[key]
	p.keys[key] = true
	return resent
}

// cutsWhileRunning says whether to cut the request's connection while the server works on it.
func (p *losingProxy) cutsWhileRunning(request *http.Request) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.whileRunning == nil || p.lost || request.Method != http.MethodPost {
		return false
	}
	p.lost = true
	return true
}

// record records the server's answer to request and says whether to lose it.
func (p *losingProxy) record(request *http.Request, status int, resent bool, err error) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if err != nil {
		p.failed = append(p.failed, err)
	}
	answer := request.Method + " " + strconv.Itoa(status)
	if resent {
		answer += " resent"
	}
	p.written = append(p.written, answer)
	if request.Method != http.MethodPost || p.lost {
		return false
	}
	p.lost = true
	return true
}

func (p *losingProxy) fail(writer http.ResponseWriter, err error) {
	p.mutex.Lock()
	p.failed = append(p.failed, err)
	p.mutex.Unlock()
	writer.WriteHeader(http.StatusBadGateway)
}

// close closes the client's connection without an answer.
func (p *losingProxy) close(writer http.ResponseWriter) {
	connection, _, err := writer.(http.Hijacker).Hijack()
	if err != nil {
		p.fail(writer, err)
		return
	}
	_ = connection.Close()
}

func (p *losingProxy) answers() []string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return slices.Clone(p.written)
}

func (p *losingProxy) failures() []error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return slices.Clone(p.failed)
}
