package cli_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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
"finishedAt":"2026-12-01T10:01:00Z","cancelledAt":null,"load":{"neighbours":2}}`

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

	request := checkRequest()
	requested, err := apiClient.RequestRun(t.Context(), request)

	require.NoError(t, err)
	require.Equal(t, request.RequestID.String(), received["requestId"], "the request's id (B131)")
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

	requested, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check", Ref: commit, RequestID: uuid.New()})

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
	require.Equal(t, int64(2), *run.Load.Neighbours, "the run's load (B133)")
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

	_, err = apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check", Ref: commit, Fresh: true, RequestID: uuid.New()})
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

// checkRequest is a run's request of the recipe check under a request id of its own.
func checkRequest() cli.RunRequest {
	return cli.RunRequest{Project: "project", Recipe: "check", RequestID: uuid.New()}
}

// Answers of requestServer beside a status. neverAnswered never comes: the client's own timeout
// ends the attempt. notReplayable is livewire's refusal to replay an answer that held a secret,
// which an attempt meets when Go's transport sent it again by itself under its Idempotency-Key
// after its answer was lost on a reused connection; inProgress is its answer while the first
// attempt still runs. conflict is any other 409, such as a request id that names another request.
const (
	neverAnswered = -1
	notReplayable = -2
	conflict      = -3
	inProgress    = -4
)

// requestServer answers a run's request with answers in turn (a status, neverAnswered,
// notReplayable, inProgress or conflict; the last one repeats) and keeps the request id of every attempt. Each attempt
// waits for an answer 200 ms at most.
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
		case inProgress:
			writer.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(writer, `{"code":"in_progress","message":"the same request is still in progress"}`)
		case conflict:
			writer.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(writer, `{"code":"conflict","message":"conflict"}`)
		case notReplayable:
			writer.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(writer, `{"code":"conflict","message":"conflict","fields":{"idempotencyKey":"not_replayable"}}`)
		case neverAnswered:
			_, _ = io.Copy(io.Discard, request.Body) // the server sees the client go only after the body
			<-request.Context().Done()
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
		ServerURL: testServer.URL, APIKey: "key", RequestTimeout: 200 * time.Millisecond,
		RetryWait: func(int) time.Duration { return time.Millisecond },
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
	apiClient, sent := requestServer(t, http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout, neverAnswered, http.StatusCreated)
	request := checkRequest()
	var retries []int
	request.Retrying = func(attempt int, _ time.Duration, failure error) {
		require.Error(t, failure)
		retries = append(retries, attempt)
	}

	requested, err := apiClient.RequestRun(t.Context(), request)

	require.NoError(t, err)
	require.Equal(t, runID, requested.Run.ID)
	require.Len(t, sent(), 5)
	for _, requestID := range sent() {
		require.Equal(t, request.RequestID.String(), requestID, "one request id for every attempt")
	}
	require.Equal(t, []int{2, 3, 4, 5}, retries, "each retry is told")
}

// An attempt whose answer was lost on a reused connection is sent again by Go's transport under
// the same Idempotency-Key; the server ran it and refuses to replay its answer, which held the push
// token. That refusal is no final answer: the next attempt carries a key of its own and gets the
// run by its request id (B131). The real resend: TestTheCLIGetsItsRunThoughTheTransportResentIt.
// A resend that meets the first attempt still running gets in_progress, the same way: the next
// attempt, after its wait, finds the run by its request id once the first committed.
func TestARunsRequestOutlastsARefusalToReplay(t *testing.T) {
	t.Parallel()
	for name, refusal := range map[string]int{"not replayable": notReplayable, "in progress": inProgress} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			apiClient, sent := requestServer(t, refusal, refusal, http.StatusCreated)

			requested, err := apiClient.RequestRun(t.Context(), checkRequest())

			require.NoError(t, err)
			require.Equal(t, runID, requested.Run.ID)
			require.Len(t, sent(), 3)
		})
	}
}

// An attempt the server never answers is sent again once the client gave up on it: the request
// may have reached the server, and its repeat answers the run it made (B131).
func TestARunsRequestIsRetriedWhenNoAnswerCame(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, neverAnswered, http.StatusCreated)

	requested, err := apiClient.RequestRun(t.Context(), checkRequest())

	require.NoError(t, err)
	require.Equal(t, runID, requested.Run.ID)
	require.Len(t, sent(), 2)
}

// A request whose context ends is not sent again: not when it ends during an attempt, and not
// when it ends during the wait before the next one.
func TestARunsRequestStopsWhenItsContextEnds(t *testing.T) {
	t.Parallel()
	t.Run("during an attempt", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		testServer := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			_, _ = io.Copy(io.Discard, request.Body) // the server sees the client go only after the body
			cancel()
			<-request.Context().Done()
		}))
		t.Cleanup(testServer.Close)
		apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key"})
		require.NoError(t, err)
		request := checkRequest()
		request.Retrying = func(int, time.Duration, error) { t.Error("no retry after the context ended") }

		_, err = apiClient.RequestRun(ctx, request)

		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("between attempts", func(t *testing.T) {
		t.Parallel()
		apiClient, sent := requestServer(t, http.StatusServiceUnavailable, http.StatusCreated)
		ctx, cancel := context.WithCancel(t.Context())
		request := checkRequest()
		request.Retrying = func(int, time.Duration, error) { cancel() }

		_, err := apiClient.RequestRun(ctx, request)

		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, sent(), 1, "the wait ended with the context; nothing more was sent")
	})
}

// What no wait can heal fails at once: a host that does not resolve, a certificate the CLI does
// not trust, a server that speaks no TLS. A refused connection may be a server that restarts and
// is tried again.
func TestARunsRequestFailsAtOnceOnWhatCannotHeal(t *testing.T) {
	t.Parallel()
	tlsServer := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(tlsServer.Close)
	plainServer := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(plainServer.Close)
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()
	testCases := []struct {
		name        string
		serverURL   string
		wantRetries int
	}{
		{name: "a host that does not resolve", serverURL: unresolvable, wantRetries: 0},
		{name: "a certificate nobody vouches for", serverURL: tlsServer.URL, wantRetries: 0},
		{name: "a server without TLS", serverURL: strings.Replace(plainServer.URL, "http://", "https://", 1), wantRetries: 0},
		{name: "a refused connection", serverURL: closedURL, wantRetries: 2},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			if testCase.serverURL == unresolvable {
				requireANameThatDoesNotResolve(t)
			}
			apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
				ServerURL: testCase.serverURL, APIKey: "key", RetryWait: func(int) time.Duration { return time.Millisecond },
			})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			request := checkRequest()
			retries := 0
			request.Retrying = func(int, time.Duration, error) {
				retries++
				if retries == testCase.wantRetries {
					cancel() // enough to know it is retried
				}
			}

			_, err = apiClient.RequestRun(ctx, request)

			require.Error(t, err)
			require.Equal(t, testCase.wantRetries, retries)
		})
	}
}

// unresolvable names a host under the reserved top-level domain invalid (RFC 6761).
const unresolvable = "http://builder.invalid"

// requireANameThatDoesNotResolve skips where the resolver cannot say "no such host", as in a
// sandbox without a resolver: there the failure proves nothing about the name.
func requireANameThatDoesNotResolve(t *testing.T) {
	t.Helper()
	_, err := net.DefaultResolver.LookupHost(t.Context(), "builder.invalid")
	var dnsError *net.DNSError
	if !errors.As(err, &dnsError) || !dnsError.IsNotFound {
		t.Skipf("the resolver does not answer \"no such host\" here: %v", err)
	}
}

func TestARunsRequestNeedsARequestID(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, http.StatusCreated)

	_, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check"})

	require.ErrorContains(t, err, "request id")
	require.Empty(t, sent())
}

// The retries are bounded, and any other refusal is final: a request the server refused for what
// it asked is not sent again.
func TestARunsRequestGivesUpAfterItsAttemptsAndOnAFinalRefusal(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, http.StatusServiceUnavailable)
	_, err := apiClient.RequestRun(t.Context(), checkRequest())
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusServiceUnavailable, refusal.Status)
	require.Len(t, sent(), 6, "six attempts, then the 503 stands")

	apiClient, sent = requestServer(t, http.StatusInternalServerError)
	_, err = apiClient.RequestRun(t.Context(), checkRequest())
	require.Error(t, err)
	require.Len(t, sent(), 1, "a server error is final")

	apiClient, sent = requestServer(t, conflict, http.StatusCreated)
	_, err = apiClient.RequestRun(t.Context(), checkRequest())
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusConflict, refusal.Status)
	require.False(t, client.IsNotReplayable(err))
	require.Len(t, sent(), 1, "a conflict other than a refusal to replay is final")
}

// A split run and its parts carry what the table, the events and --part are made of.
func TestAPIClientReadsASplitRunAndItsParts(t *testing.T) {
	split := `{"id":"` + runID + `","project":"project","recipe":"check","state":"running","createdAt":"2026-12-01T10:00:00Z",
"parts":[{"name":"unit","command":["x"],"shards":2}]}`
	part := `{"id":"` + sourceRunID + `","project":"project","recipe":"check","state":"queued","createdAt":"2026-12-01T10:00:00Z",
"parentRun":"` + runID + `","part":"unit","shardIndex":2,"shardTotal":2,"agentId":"` + sourceRunID + `"}`
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/api/v1/runs/"+runID+"/parts" {
			_, _ = io.WriteString(writer, `{"items":[`+part+`]}`)
			return
		}
		require.Equal(t, "/api/v1/runs/"+runID, request.URL.Path)
		_, _ = io.WriteString(writer, split)
	})

	run, err := apiClient.Run(t.Context(), runID)
	require.NoError(t, err)
	require.True(t, run.Split)
	parts, err := apiClient.RunParts(t.Context(), runID)
	require.NoError(t, err)

	require.Len(t, parts, 1)
	require.False(t, parts[0].Split, "a part is not split")
	require.Equal(t, runID, parts[0].ParentRun)
	require.Equal(t, "unit", parts[0].Part)
	require.Equal(t, new(2), parts[0].ShardIndex)
	require.Equal(t, new(2), parts[0].ShardTotal)
	require.Equal(t, sourceRunID, parts[0].AgentID)
}

func newAPIClient(t *testing.T, handler http.HandlerFunc) *cli.APIClient {
	t.Helper()
	testServer := httptest.NewServer(handler)
	t.Cleanup(testServer.Close)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key"})
	require.NoError(t, err)
	return apiClient
}

// A server of an earlier release refuses the member line as unknown: the request is sent once
// more without it, under the same request id. Any other refusal of it stands (B142).
func TestARunsRequestDropsTheLineAnEarlierServerDoesNotKnow(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		fields string
		sent   int
	}{
		"unknown":       {fields: `{"line":"unknown field"}`, sent: 2},
		"another field": {fields: `{"newer":"unknown field"}`, sent: 1},
		"a bad line":    {fields: `{"line":"must be 64 hex digits"}`, sent: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var mutex sync.Mutex
			var bodies []map[string]any
			apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
				var received map[string]any
				require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
				mutex.Lock()
				defer mutex.Unlock()
				bodies = append(bodies, received)
				if received["line"] != nil {
					writer.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(writer, `{"code":"invalid_request","message":"invalid","fields":`+test.fields+`}`)
					return
				}
				writer.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(writer, requestedRunJSON)
			})
			request := checkRequest()
			request.Line = strings.Repeat("a", 64)

			_, err := apiClient.RequestRun(t.Context(), request)

			require.Equal(t, test.sent == 2, err == nil, "%v", err)
			require.Len(t, bodies, test.sent)
			require.Equal(t, bodies[0]["requestId"], bodies[len(bodies)-1]["requestId"])
		})
	}
}
