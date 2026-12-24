package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	"github.com/govengers/config/v2"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leaderaddress"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/internal/testwait"
)

var postgres = testdatabase.NewServer()

// TestMain lets this test binary be the git processes' wrapper (`limit-exec`, B111), as the server's own
// binary is: without it a server under test would run the whole suite again for every such process.
func TestMain(m *testing.M) {
	if status, handled := process.LimitExecMain(os.Args, os.Stderr); handled {
		os.Exit(status)
	}
	os.Exit(postgres.Main(m).Run())
}

// sliceAPI is the cluster's API with the one Service `builder` and its one slice; it counts the
// requests it took.
type sliceAPI struct {
	mutex    sync.Mutex
	slice    *discoveryv1.EndpointSlice
	requests int
}

func (s *sliceAPI) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.requests++
	answer := func(status int, body any) {
		writer.WriteHeader(status)
		_ = json.NewEncoder(writer).Encode(body)
	}
	const slices = "/apis/discovery.k8s.io/v1/namespaces/installation/endpointslices"
	switch {
	case request.URL.Path == "/api/v1/namespaces/installation/services/builder":
		answer(http.StatusOK, map[string]any{"metadata": map[string]any{"name": "builder", "uid": "u"}, "spec": map[string]any{"ports": []any{map[string]any{}}}})
	case request.Method == http.MethodGet && request.URL.Path == slices:
		items := []discoveryv1.EndpointSlice{}
		if s.slice != nil {
			items = append(items, *s.slice)
		}
		answer(http.StatusOK, map[string]any{"items": items})
	case request.Method == http.MethodGet && s.slice == nil:
		answer(http.StatusNotFound, map[string]any{})
	case request.Method == http.MethodGet:
		answer(http.StatusOK, s.slice)
	default:
		written := &discoveryv1.EndpointSlice{}
		if err := json.NewDecoder(request.Body).Decode(written); err != nil {
			answer(http.StatusBadRequest, map[string]any{})
			return
		}
		s.slice = written
		answer(http.StatusOK, written)
	}
}

// epoch is the slice's, "" without one.
func (s *sliceAPI) epoch() string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.slice == nil {
		return ""
	}
	return s.slice.Annotations["builder.govengers.github.io/leader-epoch"]
}

func (s *sliceAPI) taken() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.requests
}

func (s *sliceAPI) remove() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.slice = nil
}

func (s *sliceAPI) raise(epoch string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.slice.Annotations["builder.govengers.github.io/leader-epoch"] = epoch
}

// reach is values' way to the API s serves.
func (s *sliceAPI) reach(t *testing.T) func() (*leaderaddress.API, error) {
	t.Helper()
	served := httptest.NewServer(s)
	t.Cleanup(served.Close)
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("secret"), 0o600))
	return func() (*leaderaddress.API, error) { return leaderaddress.NewAPI(served.URL, served.Client(), token) }
}

// testLeader is a leadership of installation on url that resumes when resumes is sent to.
func testLeader(t *testing.T, url string, installation uuid.UUID, resumes <-chan struct{}) *leadership.Leader {
	t.Helper()
	metrics, err := leadership.NewMetrics(prometheus.NewRegistry(), "builder")
	require.NoError(t, err)
	leader, err := leadership.New(&leadership.Options{
		DatabaseURL: url, Installation: installation, Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(),
		Emitter: &testapplication.Events{}, Metrics: metrics,
		Wait: func(ctx context.Context, _ int) error {
			select {
			case <-resumes:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	require.NoError(t, err)
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close)
	return leader
}

// The address is written while the server leads and only then; a slice of a higher epoch ends the
// writing with an error, which ends the server (B164).
func TestTheAddressIsPublishedForAsLongAsTheServerLeads(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	resumes := make(chan struct{})
	leader := testLeader(t, url, uuid.New(), resumes)
	ran := make(chan error, 1)
	go func() { ran <- leader.Run(t.Context(), leadership.Hooks{}) }()

	cluster := &sliceAPI{}
	registry, events := prometheus.NewRegistry(), &testapplication.Events{}
	api, err := cluster.reach(t)()
	require.NoError(t, err)
	values := &configuration{leaderService: "builder", podNamespace: "installation", podAddress: "192.0.2.1", listenAddress: ":8080"}
	address, port, err := values.published()
	require.NoError(t, err)
	publisher, err := leaderaddress.New(&leaderaddress.Options{
		API: api, Namespace: values.podNamespace, Service: values.leaderService, Address: address, Port: port,
		Emitter: events, Registerer: registry, MetricsNamespace: "builder", Retry: 20 * time.Millisecond, Keep: 20 * time.Millisecond,
	})
	require.NoError(t, err)
	published := make(chan error, 1)
	go func() { published <- keepPublished(t.Context(), leader, publisher) }()
	require.Eventually(t, func() bool { return cluster.epoch() == "1" }, time.Minute, 10*time.Millisecond)

	terminateSessions(t, url, leader.ApplicationName())
	require.Eventually(t, func() bool {
		state, _ := leader.State()
		return state == leadership.StatePaused
	}, time.Minute, 10*time.Millisecond)
	require.Eventually(t, func() bool { // the writer has ended: no request for a while
		before := cluster.taken()
		time.Sleep(100 * time.Millisecond)
		return cluster.taken() == before
	}, time.Minute, time.Millisecond)
	cluster.remove()
	testwait.Never(t, func() bool { return cluster.epoch() != "" }, 200*time.Millisecond, 10*time.Millisecond, "a paused leader wrote")

	resumes <- struct{}{}
	require.Eventually(t, func() bool { return cluster.epoch() == "1" }, time.Minute, 10*time.Millisecond, "a resumed leader writes again")

	cluster.raise("7")
	require.ErrorIs(t, testapplication.Receive(t, published, time.Minute, "the publisher's end"), leaderaddress.ErrSuperseded)
	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`# HELP builder_leader_address_published 1 from the look that found the Service's slice naming this server until one finds it naming another.
# TYPE builder_leader_address_published gauge
builder_leader_address_published 0
`), "builder_leader_address_published"))
	assert.Contains(t, fmt.Sprint(events.All()), "it has epoch 7", "the event says why")
}

// LEADER_SERVICE needs what it writes; standbys outside a cluster need none of it (B164).
// Not parallel: it sets the environment.
func TestTheLeadersAddressSettings(t *testing.T) {
	base := map[string]string{"DATABASE_URL": "postgres://builder@db.example.com/builder", "STANDBYS": "true", "AGENT_GRACE_SECONDS": "150", "SEAL_KEYS": testKeys}
	cluster := map[string]string{"LEADER_SERVICE": "builder", "POD_NAMESPACE": "installation", "POD_ADDRESS": "2001:db8::1"}
	for name, expected := range map[string]struct {
		change  map[string]string
		refuses string
	}{
		"standbys without a Service": {change: map[string]string{"LEADER_SERVICE": ""}},
		"in a cluster":               {},
		"without the namespace":      {change: map[string]string{"POD_NAMESPACE": ""}, refuses: "POD_NAMESPACE"},
		"without the address":        {change: map[string]string{"POD_ADDRESS": ""}, refuses: "POD_ADDRESS"},
		"with a host's name":         {change: map[string]string{"POD_ADDRESS": "builder-0.example.com"}, refuses: "POD_ADDRESS"},
		"on a named port":            {change: map[string]string{"LISTEN_ADDRESS": ":http"}, refuses: "LISTEN_ADDRESS"},
	} {
		t.Run(name, func(t *testing.T) {
			settings := map[string]string{"LISTEN_ADDRESS": ":8080"}
			maps.Copy(settings, base)
			maps.Copy(settings, cluster)
			maps.Copy(settings, expected.change)
			for variable, value := range settings {
				t.Setenv(variable, value)
			}

			_, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})

			if expected.refuses == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, expected.refuses)
		})
	}
}

// A standby that only waits for the database's lock is warm, and it reports the address as not
// published; a server without STANDBYS that waits is not (B164).
func TestAWaitingStandbyIsWarm(t *testing.T) {
	t.Parallel()
	for name, standbys := range map[string]bool{"with standbys": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, installation := postgres.Database(t)+"&synchronous_commit=on", uuid.New()
			testLeader(t, url, installation, nil)
			values := &configuration{
				databaseURL: url, maximumConnections: 4, listenAddress: ":8080", metricsAddress: ":9090", standbys: standbys,
				leaderService: "builder", podNamespace: "installation", podAddress: "192.0.2.1", clusterAPI: (&sliceAPI{}).reach(t),
			}
			// with standbys the server prepares what it can before it waits (B160): settings it can do that with
			values.execution = executionConfiguration{executionMode: executionAgent, dataDirectory: t.TempDir(), packMaximumMebibytes: 1}
			var err error
			values.origin.keys, err = seal.ParseKeys(testKeys)
			require.NoError(t, err)
			// a standby could take over only with copies that were complete lately (B166)
			copies, err := replica.NewTree(values.execution.dataDirectory)
			require.NoError(t, err)
			require.NoError(t, copies.MarkCopiedUntil(time.Now().Add(-time.Minute)))
			registry := prometheus.NewRegistry()
			waiting, err := newFront(values, &testapplication.Events{}, registry)
			require.NoError(t, err)
			defer waiting.close()
			count, err := testutil.GatherAndCount(registry, "builder_leader_address_published")
			require.NoError(t, err)
			require.Equal(t, 1, count, "a standby reports it")
			ctx, stop := context.WithCancel(t.Context())
			ended := make(chan error, 1)
			go func() {
				_, err := lead(ctx, waiting, values)
				ended <- err
			}()
			if standbys {
				require.Eventually(t, waiting.warm, time.Minute, 10*time.Millisecond)
			} else {
				testwait.Never(t, waiting.warm, time.Second, 10*time.Millisecond)
			}

			stop()

			require.NoError(t, testapplication.Receive(t, ended, time.Minute, "the waiting server's end"))
		})
	}
}

// The server names itself once its router answers, and a slice of a higher epoch ends it (B164). Not
// parallel: it sets the environment.
func TestAServingLeaderPublishesAndEndsOnAHigherEpoch(t *testing.T) {
	for variable, value := range map[string]string{
		"DATABASE_URL": postgres.Database(t), "DATA_DIRECTORY": t.TempDir(), "READINESS_DELAY_SECONDS": "0",
		"LEADER_SERVICE": "builder", "POD_NAMESPACE": "installation", "POD_ADDRESS": "192.0.2.1", "LISTEN_ADDRESS": ":8080",
		"BOOTSTRAP_ADMIN_KEY": "a-bootstrap-key-of-thirty-two-bytes-and-more",
	} {
		t.Setenv(variable, value)
	}
	values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	require.NoError(t, err)
	cluster := &sliceAPI{}
	values.clusterAPI = cluster.reach(t)
	front, err := newFront(values, &testapplication.Events{}, prometheus.NewRegistry())
	require.NoError(t, err)
	listen := func() net.Listener {
		listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return listener
	}
	api, metrics := listen(), listen()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ended := make(chan error, 1)
	go func() { ended <- serve(ctx, front, values, listeners{api: api, metrics: metrics}) }()

	require.Eventually(t, func() bool { return cluster.epoch() == "1" }, time.Minute, 10*time.Millisecond)
	require.NotNil(t, front.current.Load(), "published with the router in place")
	cluster.raise("7")

	require.ErrorIs(t, testapplication.Receive(t, ended, time.Minute, "the server's end"), leaderaddress.ErrSuperseded)
}

// The other servers are given the pod's address and the port the listener took, not the one asked for.
func TestThePeersAddress(t *testing.T) {
	t.Parallel()
	bound := &net.TCPAddr{IP: net.IPv4zero, Port: 41234}
	require.Equal(t, "192.0.2.1:41234", peerAddress("192.0.2.1", bound))
	require.Equal(t, "[2001:db8::1]:41234", peerAddress("2001:db8::1", bound))
	require.Empty(t, peerAddress("", bound))
	require.Empty(t, peerAddress("192.0.2.1", nil))
}

// supersededInAPause pauses the leader and only then answers that the slice holds a higher epoch.
type supersededInAPause struct {
	t      *testing.T
	url    string
	leader *leadership.Leader
}

func (s supersededInAPause) Run(ctx context.Context, _ int64, _ func(error)) error {
	terminateSessions(s.t, s.url, s.leader.ApplicationName())
	<-ctx.Done()
	return fmt.Errorf("%w: it has epoch 7", leaderaddress.ErrSuperseded)
}

// A pause that comes with the answer of a higher epoch does not swallow it: the writing ends with
// it, and no later leading period starts.
func TestAPauseSwallowsNoHigherEpoch(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := testLeader(t, url, uuid.New(), nil)
	ctx, stop := context.WithCancel(t.Context())
	ran := make(chan error, 1)
	go func() { ran <- leader.Run(ctx, leadership.Hooks{}) }()
	defer func() {
		stop()
		require.NoError(t, testapplication.Receive(t, ran, time.Minute, "the leader's end"))
	}()

	published := make(chan error, 1)
	go func() { published <- keepPublished(ctx, leader, supersededInAPause{t: t, url: url, leader: leader}) }()

	require.ErrorIs(t, testapplication.Receive(t, published, time.Minute, "the publisher's end"), leaderaddress.ErrSuperseded)
}

// The leadership is given up before anything is said of a higher epoch: while the telling blocks, a lost
// lock session is resumed by no one (B164).
func TestASupersededLeaderIsGivenUpThoughTellingBlocks(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	resumes := make(chan struct{})
	close(resumes) // every attempt to resume runs at once
	leader := testLeader(t, url, uuid.New(), resumes)
	cluster := &sliceAPI{slice: &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "builder-leader", Annotations: map[string]string{"builder.govengers.github.io/leader-epoch": "7"}},
	}}
	said, release := make(chan struct{}), make(chan struct{})
	address, err := newLeaderAddress(&configuration{
		listenAddress: ":8080", leaderService: "builder", podNamespace: "installation", podAddress: "192.0.2.1", clusterAPI: cluster.reach(t),
	}, wideevent.EmitterFunc(func(*wideevent.Event) {
		close(said)
		<-release
	}), prometheus.NewRegistry())
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	ran := make(chan error, 1)
	go func() { ran <- leader.Run(ctx, leadership.Hooks{}) }()
	require.NoError(t, leader.Await(ctx))
	published := make(chan error, 1)
	go func() { published <- keepPublished(ctx, leader, address) }()
	testapplication.Receive(t, said, time.Minute, "the event of the higher epoch")

	state, _ := leader.State()
	require.NotEqual(t, leadership.StateLeading, state)
	terminateSessions(t, url, leader.ApplicationName())

	require.ErrorIs(t, testapplication.Receive(t, ran, time.Minute, "the leader's end"), leadership.ErrDeposed)
	close(release)
	require.ErrorIs(t, testapplication.Receive(t, published, time.Minute, "the publisher's end"), leaderaddress.ErrSuperseded)
}

// terminateSessions ends the database's sessions of name.
func terminateSessions(t *testing.T, url, name string) {
	t.Helper()
	administration, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	defer func() { _ = administration.Close(context.WithoutCancel(t.Context())) }()
	_, err = administration.Exec(t.Context(), "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE application_name = $1", name)
	require.NoError(t, err)
}

// A port that cannot be opened closes those opened before it: the API's address is free again.
func TestATakenReplicaAddressClosesTheOtherListeners(t *testing.T) {
	t.Parallel()
	listen := func(address string) (net.Listener, error) {
		return (&net.ListenConfig{}).Listen(t.Context(), "tcp", address)
	}
	occupied, err := listen("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = occupied.Close() })
	events := &said{}

	_, err = bind(t.Context(), wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: events}),
		newServer("127.0.0.1:0", nil), newServer("127.0.0.1:0", nil), newServer(occupied.Addr().String(), nil))

	require.ErrorContains(t, err, occupied.Addr().String())
	var event struct {
		Listen struct{ API, Metrics string } `json:"listen"`
	}
	require.NoError(t, json.Unmarshal([]byte(events.String()), &event))
	for _, address := range []string{event.Listen.API, event.Listen.Metrics} {
		reopened, err := listen(address)
		require.NoError(t, err, "%s is still open", address)
		t.Cleanup(func() { _ = reopened.Close() })
	}
}
