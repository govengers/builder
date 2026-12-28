package cli_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/patience"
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

func TestAPIClientAsksToGoFirst(t *testing.T) {
	var received map[string]any
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
		writer.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(writer, `{"id":"`+runID+`","run":`+runJSON+`,"refName":"refs/runs/`+runID+`","pushToken":null}`)
	})

	_, err := apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check", First: true, RequestID: uuid.New()})

	require.NoError(t, err)
	require.Equal(t, true, received["first"])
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
	// no refusal names the URL: it may carry a password or a token
	for _, unusable := range []string{
		"http://user:secret@example.com:65536/?token=secret", "ftp://user:secret@example.com",
		"http://user:secret@example.com:abc", "user:secret@example.com",
	} {
		_, err = cli.NewAPIClient(&cli.APIClientOptions{ServerURL: unusable, APIKey: "key"})
		require.Error(t, err, unusable)
		require.NotContains(t, err.Error(), "secret", unusable)
	}
	for _, port := range []string{"65536", "0", "99999999999999999999"} {
		_, err = cli.NewAPIClient(&cli.APIClientOptions{ServerURL: "http://example.com:" + port, APIKey: "key"})
		require.ErrorContains(t, err, "port", port)
	}
	_, err = cli.NewAPIClient(&cli.APIClientOptions{ServerURL: "http://example.com:65535", APIKey: "key"})
	require.NoError(t, err)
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
	// noRun is a success without content, malformed one that is no JSON: what something other
	// than the server answers. asksASecond is a 503 whose Retry-After asks for a second.
	noRun       = -5
	malformed   = -6
	asksASecond = -7
)

// requestServer answers a run's request with answers in turn (a status, neverAnswered,
// notReplayable, inProgress or conflict; the last one repeats) and keeps the request id of every attempt. Each attempt
// waits for an answer a second at most: a busy machine's late answer is still one.
func requestServer(t *testing.T, answers ...int) (*cli.APIClient, func() []string) {
	t.Helper()
	return requestServerFor(t, patienceOfTests, answers...)
}

// patienceOfTests is the patience of a test that does not spend it.
const patienceOfTests = 30 * time.Second

// quick are limits whose waits a test does not notice.
func quick(patienceOf time.Duration) patience.Limits {
	return patience.Limits{Patience: patienceOf, InitialBackoff: time.Millisecond, MaximumBackoff: time.Millisecond}
}

// requestServerFor is requestServer with a client of that patience.
func requestServerFor(t *testing.T, patienceOf time.Duration, answers ...int) (*cli.APIClient, func() []string) {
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
		case noRun:
			writer.WriteHeader(http.StatusNoContent)
		case malformed:
			_, _ = io.WriteString(writer, "<html>sign in</html>")
		case asksASecond:
			writer.Header().Set("Retry-After", "1")
			writer.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(writer, `{"code":"internal","message":"internal error"}`)
		default:
			writer.WriteHeader(status)
			_, _ = io.WriteString(writer, `{"code":"internal","message":"internal error"}`)
		}
	}))
	t.Cleanup(testServer.Close)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: testServer.URL, APIKey: "key", RequestTimeout: time.Second,
		Patience: quick(patienceOf),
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
	var lost []time.Duration
	back := 0
	request.Lost = func(failure error, patienceOf time.Duration) {
		require.Error(t, failure)
		lost = append(lost, patienceOf)
	}
	request.Back = func() { back++ }

	requested, err := apiClient.RequestRun(t.Context(), request)

	require.NoError(t, err)
	require.Equal(t, runID, requested.Run.ID)
	require.Len(t, sent(), 5)
	for _, requestID := range sent() {
		require.Equal(t, request.RequestID.String(), requestID, "one request id for every attempt")
	}
	require.Equal(t, []time.Duration{patienceOfTests}, lost, "the first failure is told, once")
	require.Equal(t, 1, back)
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
		request.Lost = func(error, time.Duration) { t.Error("no retry after the context ended") }

		_, err = apiClient.RequestRun(ctx, request)

		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("between attempts", func(t *testing.T) {
		t.Parallel()
		apiClient, sent := requestServer(t, http.StatusServiceUnavailable, http.StatusCreated)
		ctx, cancel := context.WithCancel(t.Context())
		request := checkRequest()
		request.Lost = func(error, time.Duration) { cancel() }

		_, err := apiClient.RequestRun(ctx, request)

		require.ErrorIs(t, err, context.Canceled)
		require.Len(t, sent(), 1, "the wait ended with the context; nothing more was sent")
	})
}

// What no wait can heal fails at once: a host that does not resolve, a certificate the CLI does
// not trust or whose TLS it cannot speak, a server that speaks no TLS or no HTTP, a redirect, a
// proxy that wants credentials. A refused connection may be a server that restarts and is tried
// again.
func TestARunsRequestFailsAtOnceOnWhatCannotHeal(t *testing.T) {
	t.Parallel()
	tlsServer := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(tlsServer.Close)
	plainServer := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(plainServer.Close)
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()
	oldServer := httptest.NewUnstartedServer(http.NotFoundHandler())
	oldServer.TLS = &tls.Config{MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11} //nolint:gosec // G402: the old server under test
	oldServer.StartTLS()
	t.Cleanup(oldServer.Close)
	demanding := httptest.NewUnstartedServer(http.NotFoundHandler())
	demanding.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS13}
	demanding.StartTLS()
	t.Cleanup(demanding.Close)
	redirecting := httptest.NewServer(http.RedirectHandler("/elsewhere", http.StatusMovedPermanently))
	t.Cleanup(redirecting.Close)
	refusing := func(status string) http.RoundTripper {
		proxyURL, err := url.Parse(rawServer(t, "HTTP/1.1 "+status+"\r\nContent-Length: 0\r\n\r\n")) // the status counts, not the words
		require.NoError(t, err)
		return &http.Transport{Proxy: http.ProxyURL(proxyURL)}
	}
	testCases := []struct {
		name        string
		serverURL   string
		wantRetried bool
		transport   http.RoundTripper
	}{
		{name: "a host that does not resolve", serverURL: unresolvable, wantRetried: false},
		{name: "a certificate nobody vouches for", serverURL: tlsServer.URL, wantRetried: false},
		{name: "a server without TLS", serverURL: strings.Replace(plainServer.URL, "http://", "https://", 1), wantRetried: false},
		{name: "a server with an old TLS only", serverURL: oldServer.URL},
		{name: "a server that demands a certificate", serverURL: demanding.URL, transport: demanding.Client().Transport},
		{name: "a redirect", serverURL: redirecting.URL},
		{name: "a port that does not speak HTTP", serverURL: "http://" + notHTTP(t)},
		{name: "a proxy that wants credentials", serverURL: "https://builder.example.com", transport: refusing("407 Sign In First")},
		{name: "a proxy that does not know the caller", serverURL: "https://builder.example.com", transport: refusing("401 Who")},
		{name: "a proxy that forbids the server", serverURL: "https://builder.example.com", transport: refusing("403 Not There")},
		{name: "a refused connection", serverURL: closedURL, wantRetried: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			if testCase.serverURL == unresolvable {
				requireANameThatDoesNotResolve(t)
			}
			apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
				ServerURL: testCase.serverURL, APIKey: "key", Patience: quick(patienceOfTests), Transport: testCase.transport,
			})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			request := checkRequest()
			retried := false
			request.Lost = func(error, time.Duration) {
				retried = true
				cancel() // enough to know it is retried
			}

			_, err = apiClient.RequestRun(ctx, request)

			require.Error(t, err)
			require.Equal(t, testCase.wantRetried, retried)
		})
	}
}

// notHTTP is the address of a server that greets in another protocol.
func notHTTP(t *testing.T) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func() { // greets and waits for the client to hang up, as such a server does
				defer func() { _ = connection.Close() }()
				// greeting before the request is under way races it: the client may then only see
				// a connection that was written to unasked
				_, _ = connection.Read(make([]byte, 1))
				_, _ = io.WriteString(connection, "SSH-2.0-server\r\n")
				_, _ = io.Copy(io.Discard, connection)
			}()
		}
	}()
	return listener.Addr().String()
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

// The request is made once however long the server is away, up to the client's patience: far
// more attempts than the answered ones that are bounded (B131).
func TestARunsRequestOutlastsALongAbsence(t *testing.T) {
	t.Parallel()
	away := []int{}
	for range 10 {
		away = append(away, http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout)
	}
	apiClient, sent := requestServer(t, append(away, http.StatusCreated)...)
	request := checkRequest()

	requested, err := apiClient.RequestRun(t.Context(), request)

	require.NoError(t, err)
	require.Equal(t, runID, requested.Run.ID)
	require.Len(t, sent(), 31)
	for _, requestID := range sent() {
		require.Equal(t, request.RequestID.String(), requestID)
	}
}

// A server that stays away spends the patience, and the error says so and why.
func TestARunsRequestGivesUpWithItsPatience(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServerFor(t, time.Second, http.StatusServiceUnavailable) // room for more than 6 attempts on a busy machine

	_, err := apiClient.RequestRun(t.Context(), checkRequest())

	require.ErrorContains(t, err, "no progress from the server for 1s")
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusServiceUnavailable, refusal.Status)
	require.Greater(t, len(sent()), 6)
	require.ErrorContains(t, err, "a run may have been made", "no interrupt: the run may wait or go on unseen all the same")
}

// A patience that runs out after attempts that got no answer ends in such an attempt's own error:
// what the server answered before stays in it. An attempt the patience itself cuts names nothing,
// so the patience has room for two that end by themselves.
func TestARunsRequestThatGivesUpOnAnOpenAttemptKeepsTheLastAnswer(t *testing.T) {
	t.Parallel()
	unavailable := http.StatusServiceUnavailable
	apiClient, _ := requestServerFor(t, 3*time.Second, unavailable, unavailable, unavailable, neverAnswered)

	_, err := apiClient.RequestRun(t.Context(), checkRequest())

	require.ErrorContains(t, err, "no progress from the server for 3s")
	require.ErrorContains(t, err, "got no answer")
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, unavailable, refusal.Status)
}

// Without options the patience is 5 minutes, as a follow's: a server away for 4 is ridden out,
// and the repeat asks under the same request id.
func TestARunsRequestOutlastsFourMinutesByDefault(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		server := &awayServer{back: time.Now().Add(4 * time.Minute)}
		apiClient := server.client(t)
		request := checkRequest()
		var told time.Duration
		request.Lost = func(_ error, patienceOf time.Duration) { told = patienceOf }

		requested, err := apiClient.RequestRun(t.Context(), request)

		require.NoError(t, err)
		require.Equal(t, runID, requested.Run.ID)
		require.Equal(t, 5*time.Minute, told)
		require.Greater(t, len(server.requestIDs), 6)
		for _, requestID := range server.requestIDs {
			require.Equal(t, request.RequestID.String(), requestID)
		}
	})
}

// A server away for good ends the request after the 5 minutes, and a caller's own bound that ends
// earlier wins.
func TestARunsRequestEndsWithTheDefaultPatienceOrTheCallersBound(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct {
		bound, least, most time.Duration
		says               string
	}{
		"patience": {bound: time.Hour, least: 290 * time.Second, most: 5 * time.Minute, says: "no progress from the server for 5m0s"},
		"caller":   {bound: time.Minute, least: time.Minute, most: time.Minute, says: context.DeadlineExceeded.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				server := &awayServer{back: started.Add(24 * time.Hour)}
				ctx, cancel := context.WithTimeout(t.Context(), testCase.bound)
				defer cancel()

				_, err := server.client(t).RequestRun(ctx, checkRequest())

				require.ErrorContains(t, err, testCase.says)
				require.GreaterOrEqual(t, time.Since(started), testCase.least)
				require.LessOrEqual(t, time.Since(started), testCase.most)
			})
		})
	}
}

// awayServer refuses every connection until back and answers a run's request from then on. It is
// the client's transport, so that a synctest bubble's clock runs through the waits.
type awayServer struct {
	back       time.Time
	requestIDs []string
}

func (s *awayServer) client(t *testing.T) *cli.APIClient {
	t.Helper()
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: "http://builder.example.com", APIKey: "key", Transport: s})
	require.NoError(t, err)
	return apiClient
}

func (s *awayServer) RoundTrip(request *http.Request) (*http.Response, error) {
	var received map[string]any
	if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
		return nil, err
	}
	s.requestIDs = append(s.requestIDs, fmt.Sprint(received["requestId"]))
	if time.Now().Before(s.back) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}
	return &http.Response{
		StatusCode: http.StatusCreated, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(requestedRunJSON)), Request: request,
	}, nil
}

// Answers that come and get nowhere are bounded by their number, and any other refusal is final:
// a request the server refused for what it asked, or for its key, is not sent again.
func TestARunsRequestGivesUpOnAnswersAndOnAFinalRefusal(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, inProgress)
	_, err := apiClient.RequestRun(t.Context(), checkRequest())
	require.ErrorContains(t, err, "gave up after 6 attempts")
	require.Len(t, sent(), 6)

	for _, status := range []int{http.StatusInternalServerError, http.StatusUnauthorized, http.StatusForbidden} {
		apiClient, sent = requestServer(t, status)
		_, err = apiClient.RequestRun(t.Context(), checkRequest())
		require.Error(t, err)
		require.Len(t, sent(), 1, "%d is final", status)
		require.NotContains(t, err.Error(), "a run may have been made", "%d", status)
	}

	apiClient, sent = requestServer(t, conflict, http.StatusCreated)
	_, err = apiClient.RequestRun(t.Context(), checkRequest())
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, http.StatusConflict, refusal.Status)
	require.False(t, client.IsNotReplayable(err))
	require.Len(t, sent(), 1, "a conflict other than a refusal to replay is final")
}

// An answer of success that names no run is not the run: it is asked again, a bounded number of
// times as any answer that gets nowhere, and never reported as a run.
func TestARunsRequestTakesNoAnswerWithoutARun(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]int{"no content": noRun, "not JSON": malformed} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			apiClient, sent := requestServer(t, http.StatusServiceUnavailable, answer)

			requested, err := apiClient.RequestRun(t.Context(), checkRequest())

			require.ErrorContains(t, err, "gave up after 6 attempts")
			require.Empty(t, requested.Run.ID)
			require.Len(t, sent(), 7, "the unanswered one does not count")
		})
	}
}

// The wait a server asks for is kept (RES-003).
func TestARunsRequestWaitsAsLongAsTheServerAsks(t *testing.T) {
	t.Parallel()
	apiClient, sent := requestServer(t, asksASecond, http.StatusCreated)
	started := time.Now()

	_, err := apiClient.RequestRun(t.Context(), checkRequest())

	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(started), time.Second)
	require.Len(t, sent(), 2)
}

// The CLI's interrupt cuts no attempt on its way, so the run it made is learned. It ends the wait
// for the next one, unless the server may have made the run: then the request goes on, for a
// while, to learn it.
func TestAnInterruptedRunsRequestLooksForTheRunItMayHaveMade(t *testing.T) {
	t.Parallel()
	interrupted := func() (context.Context, cli.RunRequest) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		request := checkRequest()
		request.FinishAttempts = true
		return ctx, request
	}
	testCases := []struct {
		name    string
		answers []int
		learned bool
		sent    int
	}{
		{name: "an attempt on its way", answers: []int{http.StatusCreated}, learned: true, sent: 1},
		{name: "a paused server", answers: []int{http.StatusServiceUnavailable, http.StatusCreated}, learned: true, sent: 2},
		{name: "a proxy without its server", answers: []int{http.StatusBadGateway, http.StatusCreated}, learned: true, sent: 2},
		{name: "no answer", answers: []int{neverAnswered, http.StatusCreated}, learned: true, sent: 2},
		{name: "still running", answers: []int{inProgress, http.StatusCreated}, learned: true, sent: 2},
		{name: "a resend refused a replay", answers: []int{notReplayable, http.StatusCreated}, learned: true, sent: 2},
		{name: "a malformed answer", answers: []int{malformed, http.StatusCreated}, sent: 1},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			apiClient, sent := requestServer(t, testCase.answers...)
			ctx, request := interrupted()
			request.Lost = func(failure error, _ time.Duration) {
				t.Errorf("said to be tried again after the interrupt: %v", failure)
			}

			requested, err := apiClient.RequestRun(ctx, request)

			require.Len(t, sent(), testCase.sent)
			if !testCase.learned {
				require.ErrorIs(t, err, context.Canceled)
				return
			}
			require.NoError(t, err)
			require.Equal(t, runID, requested.Run.ID)
		})
	}
}

// The search for a run that may have been made ends: an interrupt is not held for the patience.
func TestAnInterruptedRunsRequestGivesUpItsSearch(t *testing.T) {
	t.Parallel()
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(testServer.Close)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key", Recovery: 200 * time.Millisecond})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	request := checkRequest()
	request.FinishAttempts = true
	started := time.Now()

	_, err = apiClient.RequestRun(ctx, request)

	require.Error(t, err)
	require.Less(t, time.Since(started), 30*time.Second)
}

// rawServer answers each connection's request with the next of answers, bytes as they are, and
// closes; the last one repeats.
func rawServer(t *testing.T, answers ...string) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for count := 0; ; count++ {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			request, err := http.ReadRequest(bufio.NewReader(connection))
			if err == nil {
				_, err = io.Copy(io.Discard, request.Body)
			}
			if err == nil {
				_, _ = io.WriteString(connection, answers[min(count, len(answers)-1)])
			}
			_ = connection.Close()
		}
	}()
	return "http://" + listener.Addr().String()
}

// An answer cut off after the server may have acted is of unknown fate: the request goes on, also
// after an interrupt. Its status line cut in the middle is no other protocol, and an answer of
// success without a length that ends early is no page of something else.
func TestARunsRequestOutlastsACutAnswer(t *testing.T) {
	t.Parallel()
	whole := "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n" + requestedRunJSON
	testCases := map[string]string{
		"nothing":                   "",
		"a status line in a word":   "HTTP/1",
		"a status line in the code": "HTTP/1.1 20",
		"a body without a length":   whole[:len(whole)-20],
		"a body that ends in null":  whole[:strings.Index(whole, `"verdict":`)+len(`"verdict":nu`)],
		// a refusal cut short says nothing: after a lost 201, what was to say not_replayable
		"a refusal without a length":        "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n" + `{"code":"conflict","fields":{"idempo`,
		"a refusal shorter than its length": "HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nContent-Length: 90\r\nConnection: close\r\n\r\n" + `{"code":"conflict"`,
		"a server's error cut short":        "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n" + `{"code":"int`,
		"headers and no body":               "HTTP/1.1 201 Created\r\nConnection: close\r\n\r\n",
	}
	for name, cut := range testCases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: rawServer(t, cut, whole), APIKey: "key", Patience: quick(patienceOfTests)})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			request := checkRequest()
			request.FinishAttempts = true
			searched := 0
			request.Searching = func(time.Duration) { searched++ }
			request.Lost = func(error, time.Duration) { cancel() } // the interrupt, after the lost answer

			requested, err := apiClient.RequestRun(ctx, request)

			require.NoError(t, err)
			require.Equal(t, runID, requested.Run.ID)
		})
	}
}

// A dial that hangs has sent nothing: an interrupt ends it soon, and no run is made once the
// server is reachable again, after the caller gave up.
func TestAnInterruptEndsADialThatHangs(t *testing.T) {
	t.Parallel()
	var dials atomic.Int32
	dialing := make(chan struct{}, 1)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: "http://builder.example.com", APIKey: "key", Patience: quick(patienceOfTests),
		Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			dials.Add(1)
			dialing <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request := checkRequest()
	request.FinishAttempts = true
	searched := false
	request.Searching = func(time.Duration) { searched = true }
	go func() {
		<-dialing
		cancel()
	}()
	started := time.Now()

	_, err = apiClient.RequestRun(ctx, request)

	require.ErrorIs(t, err, context.Canceled)
	require.NotContains(t, err.Error(), "a run may have been made")
	require.Less(t, time.Since(started), 15*time.Second)
	require.EqualValues(t, 1, dials.Load())
	require.False(t, searched)
}

// An interrupted search for a run says so once, when it begins, and says at its end that a run
// may be left.
func TestAnInterruptedSearchSaysWhatItDoesAndWhatItLeaves(t *testing.T) {
	t.Parallel()
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(testServer.Close)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: testServer.URL, APIKey: "key", Recovery: 200 * time.Millisecond,
		Patience: patience.Limits{InitialBackoff: 20 * time.Millisecond, MaximumBackoff: 20 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request := checkRequest()
	request.FinishAttempts = true
	var searched []time.Duration
	var mutex sync.Mutex
	request.Searching = func(recovery time.Duration) {
		mutex.Lock()
		defer mutex.Unlock()
		searched = append(searched, recovery)
	}
	request.Lost = func(error, time.Duration) { cancel() }

	_, err = apiClient.RequestRun(ctx, request)

	require.ErrorContains(t, err, "a run may have been made and was not cancelled: builder runs")
	require.Equal(t, []time.Duration{200 * time.Millisecond}, searched)
}

// A redirect ends the request at once, and nothing of its target but scheme and host is said: a
// sign-in's redirect may carry a token.
func TestARedirectNamesNoMoreThanWhereItLeads(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct{ location, said string }{
		"a sign-in":            {location: "https://user:password@login.example.com/sso?token=secret-value", said: "a redirect to https://login.example.com;"},
		"a relative target":    {location: "/sso?token=secret-value", said: "a redirect;"},
		"a target of no sense": {location: "https://[secret-value", said: "a redirect;"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var requests atomic.Int32
			testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				writer.Header().Set("Location", testCase.location)
				writer.WriteHeader(http.StatusFound)
			}))
			t.Cleanup(testServer.Close)
			apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key", Patience: quick(patienceOfTests)})
			require.NoError(t, err)

			_, err = apiClient.RequestRun(t.Context(), checkRequest())

			require.ErrorContains(t, err, testCase.said)
			require.NotContains(t, err.Error(), "secret-value")
			require.NotContains(t, err.Error(), "password")
			require.EqualValues(t, 1, requests.Load())
		})
	}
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

// Why the server refuses to run it last is in the error the caller is shown (B174).
func TestAPIClientSaysWhyARunCannotGoLast(t *testing.T) {
	t.Parallel()
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(writer, `{"code":"invalid_request","message":"invalid","fields":{"last":"cannot be used with recipe tests, which declares units"}}`)
	})
	request := checkRequest()
	request.Last = true

	_, err := apiClient.RequestRun(t.Context(), request)

	require.ErrorContains(t, err, "--last cannot be used with recipe tests, which declares units")
}

// The server is asked to run it last, and a server of an earlier release, which does not know the
// member, fails the request: it is never sent again without it (B174).
func TestAPIClientAsksToGoLastAndNeverDropsIt(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	var bodies []map[string]any
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
		var received map[string]any
		require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
		mutex.Lock()
		defer mutex.Unlock()
		bodies = append(bodies, received)
		writer.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(writer, `{"code":"invalid_request","message":"invalid","fields":{"last":"unknown field"}}`)
	})
	request := checkRequest()
	request.Last = true

	_, err := apiClient.RequestRun(t.Context(), request)

	require.Error(t, err)
	require.Len(t, bodies, 1)
	require.Equal(t, true, bodies[0]["last"])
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

// The request without line is an attempt of its own: that the refused one got its connection and
// was sent says nothing of it. Interrupted while it dials, it ends soon and leaves no run.
func TestAnInterruptEndsTheDialOfTheRequestWithoutALine(t *testing.T) {
	t.Parallel()
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		writer.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(writer, `{"code":"invalid_request","message":"invalid","fields":{"line":"unknown field"}}`)
	}))
	t.Cleanup(testServer.Close)
	var dials atomic.Int32
	dialing := make(chan struct{}, 1)
	apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: testServer.URL, APIKey: "key", Patience: quick(patienceOfTests),
		Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			if dials.Add(1) == 1 {
				return (&net.Dialer{}).DialContext(ctx, network, address)
			}
			dialing <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	request := checkRequest()
	request.Line = strings.Repeat("a", 64)
	request.FinishAttempts = true
	go func() {
		<-dialing
		cancel()
	}()
	started := time.Now()

	_, err = apiClient.RequestRun(ctx, request)

	require.ErrorIs(t, err, context.Canceled)
	require.NotContains(t, err.Error(), "a run may have been made")
	require.Less(t, time.Since(started), 15*time.Second)
}

// Once the caller gave up, the request without line is not started: nothing is open that it could
// close. With an earlier attempt of unknown fate it is, or the run of that one stays unseen.
func TestNoRequestWithoutALineStartsAfterAnInterrupt(t *testing.T) {
	t.Parallel()
	for name, earlier := range map[string]bool{"nothing open": false, "an attempt open": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var attempts, without atomic.Int32
			apiClient := newAPIClient(t, func(writer http.ResponseWriter, request *http.Request) {
				var received map[string]any
				require.NoError(t, json.NewDecoder(request.Body).Decode(&received))
				switch {
				case received["line"] == nil:
					without.Add(1)
					writer.WriteHeader(http.StatusCreated)
					_, _ = io.WriteString(writer, requestedRunJSON)
				case earlier && attempts.Add(1) == 1:
					writer.WriteHeader(http.StatusBadGateway)
				default:
					cancel() // the interrupt, while the refused request is on its way
					writer.WriteHeader(http.StatusBadRequest)
					_, _ = io.WriteString(writer, `{"code":"invalid_request","message":"invalid","fields":{"line":"unknown field"}}`)
				}
			})
			request := checkRequest()
			request.Line = strings.Repeat("a", 64)
			request.FinishAttempts = true

			_, err := apiClient.RequestRun(ctx, request)

			if earlier {
				require.NoError(t, err)
				require.EqualValues(t, 1, without.Load())
				return
			}
			require.ErrorIs(t, err, context.Canceled)
			require.NotContains(t, err.Error(), "a run may have been made")
			require.Zero(t, without.Load())
		})
	}
}

// The server writes the User-Agent on each request's event: it says which release still runs
// where.
func TestAPIClientNamesItsReleaseWithEveryRequest(t *testing.T) {
	for version, want := range map[string]string{"v1.2.3": "builder/v1.2.3", "": "builder/dev"} {
		agents := make(chan string, 1)
		testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			agents <- request.Header.Get("User-Agent")
			writer.WriteHeader(http.StatusNotFound)
		}))
		apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: testServer.URL, APIKey: "key", Version: version})
		require.NoError(t, err)

		_, err = apiClient.Run(t.Context(), "0195f2a4-0000-7000-8000-000000000001")
		testServer.Close()

		require.Error(t, err)
		require.Equal(t, want, <-agents)
	}
}
