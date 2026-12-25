package cli_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

// lateServer answers the request of a run as the server does (B131): one run per request id,
// and every request that commits replaces the push token. Request n commits and answers after
// commits[n], however long its caller waited: a request given up may commit all the same.
type lateServer struct {
	commits []chan struct{}

	mutex     sync.Mutex
	arrived   int
	committed int
	token     string
	requestID map[string]int
	keys      map[string]int
}

func newLateServer(t *testing.T, requests int) (*lateServer, string) {
	t.Helper()
	late := &lateServer{requestID: map[string]int{}, keys: map[string]int{}}
	for range requests {
		late.commits = append(late.commits, make(chan struct{}))
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/runs", late.requestRun)
	mux.HandleFunc("GET /api/v1/runs/{id}", func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(writer, runJSON)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		for n := range late.commits {
			late.commit(n)
		}
	})
	return late, server.URL
}

// commit lets the request that arrived as this one, from 0, commit, once.
func (l *lateServer) commit(request int) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	select {
	case <-l.commits[request]:
	default:
		close(l.commits[request])
	}
}

func (l *lateServer) requestRun(writer http.ResponseWriter, request *http.Request) {
	var body struct {
		RequestID string `json:"requestId"`
	}
	if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
		writer.WriteHeader(http.StatusBadRequest)
		return
	}
	l.mutex.Lock()
	arrived := l.arrived
	l.arrived++
	l.requestID[body.RequestID]++
	l.keys[request.Header.Get("Idempotency-Key")]++
	l.mutex.Unlock()
	if arrived < len(l.commits) {
		<-l.commits[arrived]
	}
	l.mutex.Lock()
	l.committed++
	l.token = "token-" + strconv.Itoa(l.committed)
	token := l.token
	l.mutex.Unlock()
	writer.WriteHeader(http.StatusCreated)
	_, _ = io.WriteString(writer, `{"id":"`+runID+`","run":{"id":"`+runID+`","project":"project","recipe":"check","state":"waiting","verdict":null,"createdAt":"2026-12-01T10:00:00Z"},"refName":"refs/runs/`+runID+`","pushToken":"`+token+`"}`)
}

// accepts says whether token is the run's, as a push's every request is asked.
func (l *lateServer) accepts(token string) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if token != l.token {
		return fmt.Errorf("%w: git push: exit status 128", push.ErrTokenRefused)
	}
	return nil
}

// seen is what reached the server: its requests, the request ids and idempotency keys they
// carried, and how many committed.
func (l *lateServer) seen() lateSeen {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return lateSeen{requests: l.arrived, requestIDs: len(l.requestID), keys: len(l.keys), committed: l.committed}
}

type lateSeen struct{ requests, requestIDs, keys, committed int }

func (l *lateServer) awaitCommitted(t *testing.T, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return l.seen().committed >= count
	}, 10*time.Second, time.Millisecond)
}

// runLate runs `builder run check` against late, pushing with push.
func runLate(t *testing.T, url string, with func(target push.Target) error) (*harness, cli.ExitCode) {
	t.Helper()
	harness := newHarness(t)
	harness.options.Environment["BUILDER_URL"] = url
	recorded := harness.options.NewAPI
	harness.options.NewAPI = func(connection cli.Connection) (cli.API, error) {
		if _, err := recorded(connection); err != nil {
			return nil, err
		}
		return cli.NewAPIClient(&cli.APIClientOptions{ServerURL: connection.ServerURL, APIKey: connection.APIKey})
	}
	harness.options.PushSnapshot = func(_ context.Context, _ string, taken snapshot.Snapshot, target push.Target) (string, error) {
		return taken.Commit, with(target)
	}
	return harness, harness.run("run", "check")
}

// committing commits request once it arrived, however long that takes, until the test ends.
func (l *lateServer) committing(t *testing.T, request int, after time.Duration) {
	t.Helper()
	go func() {
		for l.seen().requests <= request {
			select {
			case <-t.Context().Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
		time.AfterFunc(after, func() { l.commit(request) })
	}()
}

// The first request's answer is late, a second one is sent beside it and answered first. The
// first commits all the same and replaces the push token: before the push, while it runs, or
// after it. No refusal reaches the caller, and there is one run.
func TestALateRequestThatReplacesThePushToken(t *testing.T) {
	testCases := []struct {
		when     string
		pushed   []string
		requests int
	}{
		{when: "before the push", pushed: []string{"token-1", "token-3"}, requests: 3},
		{when: "during the push", pushed: []string{"token-1", "token-3"}, requests: 3},
		{when: "after the push", pushed: []string{"token-1"}, requests: 2},
	}
	for _, testCase := range testCases {
		t.Run(testCase.when, func(t *testing.T) {
			t.Parallel()
			late, url := newLateServer(t, 2)
			late.committing(t, 1, 0) // the second request answers as it arrives, the first stays open
			var pushed []string
			var once sync.Once
			replace := func(at string) {
				if at == testCase.when {
					once.Do(func() {
						late.commit(0)
						late.awaitCommitted(t, 2)
					})
				}
			}

			harness, exit := runLate(t, url, func(target push.Target) error {
				pushed = append(pushed, target.PushToken)
				replace("before the push")
				if err := late.accepts(target.PushToken); err != nil { // the advertisement
					return err
				}
				replace("during the push")
				if err := late.accepts(target.PushToken); err != nil { // the pack
					return err
				}
				replace("after the push")
				return nil
			})

			require.Equal(t, cli.ExitGreen, exit, harness.stderr.String())
			assert.NotContains(t, harness.stderr.String(), "token")
			assert.Equal(t, testCase.pushed, pushed)
			seen := late.seen()
			assert.Equal(t, 1, seen.requestIDs, "one run")
			assert.Equal(t, testCase.requests, seen.requests)
			assert.Equal(t, testCase.requests, seen.keys, "each request a key of its own")
		})
	}
}

// A server that is slow and healthy answers every request after 8 s: one extra request, one
// run, and no refusal reaches the caller, though the extra request replaces the push token.
func TestASlowServerGetsOneExtraRequest(t *testing.T) {
	t.Parallel()
	late, url := newLateServer(t, 3)
	for request := range 3 {
		late.committing(t, request, 8*time.Second)
	}
	var pushed []string

	harness, exit := runLate(t, url, func(target push.Target) error {
		pushed = append(pushed, target.PushToken)
		if len(pushed) == 1 {
			late.awaitCommitted(t, 2) // the extra request commits while the push runs
		}
		return late.accepts(target.PushToken)
	})

	require.Equal(t, cli.ExitGreen, exit, harness.stderr.String())
	assert.Equal(t, []string{"token-1", "token-3"}, pushed)
	seen := late.seen()
	assert.Equal(t, 1, seen.requestIDs, "one run")
	assert.Equal(t, 3, seen.requests, "the request, the one beside it, and the one for a new token, which goes alone")
}

func TestARequestThatGoesAloneGetsNoneBesideIt(t *testing.T) {
	t.Parallel()
	late, url := newLateServer(t, 1)
	client, err := cli.NewAPIClient(&cli.APIClientOptions{ServerURL: url, APIKey: "key"})
	require.NoError(t, err)
	time.AfterFunc(7*time.Second, func() { late.commit(0) })

	_, err = client.RequestRun(t.Context(), cli.RunRequest{Project: "project", Recipe: "check", RequestID: uuid.New(), Alone: true})

	require.NoError(t, err)
	assert.Equal(t, 1, late.seen().requests)
}
