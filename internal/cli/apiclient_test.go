package cli_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
)

const runJSON = `{"id":"` + runID + `","project":"project","recipe":"check","state":"finished","verdict":"red",
"commit":"` + commit + `","tree":"` + tree + `","exitCode":1,"summary":"exit status 1","requestedBy":"0195f2a4-0000-7000-8000-000000000001",
"cancelledBy":null,"createdAt":"2026-12-01T10:00:00Z","queuedAt":"2026-12-01T10:00:01Z","startedAt":"2026-12-01T10:00:02Z",
"finishedAt":"2026-12-01T10:01:00Z","cancelledAt":null}`

func TestAPIClientRequestsARun(t *testing.T) {
	var received map[string]any
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "POST /api/v1/runs", request.Method+" "+request.URL.Path)
		require.Equal(t, "Bearer key", request.Header.Get("Authorization"))
		_, err := uuid.Parse(request.Header.Get("Idempotency-Key"))
		require.NoError(t, err, "a mutation carries an Idempotency-Key")
		require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
		writer.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(writer, `{"id":"`+runID+`","run":{"id":"`+runID+`","project":"project","recipe":"check","state":"waiting","verdict":null,"commit":null,"tree":null,"exitCode":null,"summary":"","createdAt":"2026-12-01T10:00:00Z"},"refName":"refs/runs/`+runID+`","pushToken":"secret"}`)
	})

	requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check"})

	require.NoError(t, err)
	requestID, ok := received["requestId"].(string)
	require.True(t, ok, "%v", received)
	_, err = uuid.Parse(requestID)
	require.NoError(t, err, "a request id per request (B131)")
	delete(received, "requestId")
	require.Equal(t, map[string]any{"project": "project", "recipe": "check"}, received, "no ref without --ref")
	require.Equal(t, "secret", requested.PushToken)
	require.Equal(t, "refs/runs/"+runID, requested.RefName)
	require.Equal(t, cli.RunStateWaiting, requested.Run.State)
	require.Empty(t, requested.Run.Verdict)
}

func TestAPIClientSendsTheRef(t *testing.T) {
	var received map[string]any
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
		writer.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(writer, `{"id":"`+runID+`","run":`+runJSON+`,"refName":"refs/runs/`+runID+`","pushToken":null}`)
	})

	requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check", Ref: commit})

	require.NoError(t, err)
	require.Equal(t, commit, received["ref"])
	require.Empty(t, requested.PushToken)
}

func TestAPIClientReadsARun(t *testing.T) {
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "GET /api/v1/runs/"+runID, request.Method+" "+request.URL.Path)
		require.Empty(t, request.Header.Get("Idempotency-Key"))
		_, _ = io.WriteString(writer, runJSON)
	})

	run, err := apiClient.Run(t.Context(), runID)

	require.NoError(t, err)
	require.Equal(t, cli.VerdictRed, run.Verdict)
	require.Equal(t, commit, run.Commit)
	require.Equal(t, 1, *run.ExitCode)
	require.NotNil(t, run.FinishedAt)
	require.Nil(t, run.CancelledAt)
	require.False(t, run.Replayed)
	require.Empty(t, run.SourceRun)
}

func TestAPIClientReadsAnAnsweredRunAndAsksForAFreshOne(t *testing.T) {
	answered := `{"id":"` + runID + `","project":"project","recipe":"check","state":"finished","verdict":"green","exitCode":0,
"summary":"answered from run ` + sourceRunID + `, green 3 min ago","requestedBy":"` + sourceRunID + `","createdAt":"2026-12-01T10:00:00Z",
"fresh":false,"replayed":true,"sourceRun":"` + sourceRunID + `","savedSeconds":83}`
	var received map[string]any
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet {
			_, _ = io.WriteString(writer, answered)
			return
		}
		require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
		writer.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(writer, `{"id":"`+runID+`","run":`+runJSON+`,"refName":"refs/runs/`+runID+`","pushToken":null}`)
	})

	run, err := apiClient.Run(t.Context(), runID)
	require.NoError(t, err)
	require.True(t, run.Replayed)
	require.Equal(t, sourceRunID, run.SourceRun)
	require.Equal(t, new(83), run.SavedSeconds)

	_, err = apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check", Ref: commit, Fresh: true})
	require.NoError(t, err)
	require.Equal(t, true, received["fresh"])
}

func TestAPIClientCancelsARun(t *testing.T) {
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		require.Equal(t, "POST /api/v1/runs/"+runID+"/cancel", request.Method+" "+request.URL.Path)
		require.NotEmpty(t, request.Header.Get("Idempotency-Key"))
		_, _ = io.WriteString(writer, runJSON)
	})

	_, err := apiClient.CancelRun(t.Context(), runID)

	require.NoError(t, err)
}

func TestAPIClientListsRunsWithAFilterDocument(t *testing.T) {
	testCases := []struct {
		name       string
		filter     cli.RunFilter
		wantFilter string
	}{
		{name: "no filter", filter: cli.RunFilter{}, wantFilter: ""},
		{name: "project", filter: cli.RunFilter{Project: "project"}, wantFilter: `{"where":{"field":"project","op":"eq","value":"project"}}`},
		{name: "project and state", filter: cli.RunFilter{Project: "project", State: cli.RunStateRunning}, wantFilter: `{"where":{"and":[{"field":"project","op":"eq","value":"project"},{"field":"state","op":"eq","value":"running"}]}}`},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
				require.Equal(t, "GET /api/v1/runs", request.Method+" "+request.URL.Path)
				filter := request.URL.Query().Get("filter")
				if testCase.wantFilter == "" {
					require.Empty(t, filter)
				} else {
					require.JSONEq(t, testCase.wantFilter, filter)
				}
				require.Equal(t, "50", request.URL.Query().Get("limit"))
				_, _ = io.WriteString(writer, `{"limit":50,"offset":0,"total":1,"items":[`+runJSON+`]}`)
			})

			runs, err := apiClient.Runs(t.Context(), testCase.filter)

			require.NoError(t, err)
			require.Len(t, runs, 1)
			require.Equal(t, runID, runs[0].ID)
		})
	}
}

func TestAPIClientAnswersARefusal(t *testing.T) {
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(writer, `{"code":"not_found","message":"no such run"}`)
	})

	_, err := apiClient.Run(t.Context(), runID)

	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusNotFound, refusal.Status)
	require.Equal(t, "not_found", string(refusal.Code))
	require.Equal(t, "no such run", refusal.Message)
}

func TestAPIClientGivesUpAServerThatNeverAnswers(t *testing.T) {
	release := make(chan struct{})
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(writer, `{"limit":50,"items":[`) // the body starts and never ends
		require.NoError(t, http.NewResponseController(writer).Flush())
		<-release
	}))
	t.Cleanup(testServer.Close)
	t.Cleanup(func() { close(release) })
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key", RequestTimeout: 200 * time.Millisecond})
	require.NoError(t, err)
	started := time.Now()

	_, err = apiClient.Runs(t.Context(), cli.RunFilter{})

	require.Error(t, err)
	require.Less(t, time.Since(started), 5*time.Second)
}

func TestNewAPIClientRefusesBadOptions(t *testing.T) {
	_, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: "https://example.com"})
	require.ErrorContains(t, err, "APIKey is required")
	_, err = cli.NewAPIClient(&cli.APIClientOptions{ServerURL: "example.com", APIKey: "key"})
	require.ErrorContains(t, err, "not an http or https URL")
}

// requestedRunJSON is the answer of a run's request: a run that waits for its push.
const requestedRunJSON = `{"id":"` + runID + `","run":{"id":"` + runID + `","project":"project","recipe":"check","state":"waiting","verdict":null,"commit":null,"tree":null,"exitCode":null,"summary":"","createdAt":"2026-12-01T10:00:00Z"},"refName":"refs/runs/` + runID + `","pushToken":"secret"}`

// requestServer answers a run's request with answers in turn (a status, or 0 for a connection
// closed without an answer; the last one repeats) and keeps the request id of every attempt.
func requestServer(t *testing.T, answers ...int) (*cli.APIClient, func() []string) {
	t.Helper()
	var mutex sync.Mutex
	var requestIDs []string
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var received map[string]any
		require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
		mutex.Lock()
		requestIDs = append(requestIDs, fmt.Sprint(received["requestId"]))
		status := answers[min(len(requestIDs), len(answers))-1]
		mutex.Unlock()
		switch status {
		case 0:
			connection, _, err := writer.(http.Hijacker).Hijack()
			require.NoError(t, err)
			_ = connection.Close() // the request went out; no answer comes
		case http.StatusCreated:
			writer.WriteHeader(status)
			_, _ = io.WriteString(writer, requestedRunJSON)
		default:
			writer.Header().Set("Retry-After", "5")
			writer.WriteHeader(status)
			_, _ = io.WriteString(writer, `{"code":"internal","message":"internal error"}`)
		}
	}))
	t.Cleanup(testServer.Close)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: testServer.URL, APIKey: "key", RetryWait: func(int) time.Duration { return time.Millisecond },
	})
	require.NoError(t, err)
	return apiClient, func() []string {
		mutex.Lock()
		defer mutex.Unlock()
		return slices.Clone(requestIDs)
	}
}

// A run's request that meets a paused server (503), a proxy without its server (502, 504) or no
// answer at all is sent again with the same request id, so the server answers the run it may have
// created already (B131).
func TestARunsRequestIsRetriedWithTheSameRequestID(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, http.StatusServiceUnavailable, 0, http.StatusBadGateway, http.StatusGatewayTimeout, http.StatusCreated)

	requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check"})

	require.NoError(t, err)
	require.Equal(t, runID, requested.Run.ID)
	require.Len(t, sent(), 5)
	for _, requestID := range sent() {
		require.Equal(t, sent()[0], requestID, "one request id for every attempt")
	}
}

// The retries are bounded, and any other refusal is final: a request the server refused for what
// it asked is not sent again.
func TestARunsRequestGivesUpAfterItsAttemptsAndOnAFinalRefusal(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, http.StatusServiceUnavailable)
	_, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check"})
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusServiceUnavailable, refusal.Status)
	require.Len(t, sent(), 6, "six attempts, then the 503 stands")

	apiClient, sent = requestServer(t, http.StatusInternalServerError)
	_, err = apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check"})
	require.Error(t, err)
	require.Len(t, sent(), 1, "a server error is final")
}

func newAPIClient(t *testing.T, handler http.HandlerFunc) *cli.APIClient {
	t.Helper()
	testServer := httptest.NewServer(handler)
	t.Cleanup(testServer.Close)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key"})
	require.NoError(t, err)
	return apiClient
}
