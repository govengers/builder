//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

// standbys are the settings of a server that shares its database and data directory with others.
var standbys = []string{
	"STANDBYS=true", "EXECUTION=agent", "AGENT_GRACE_SECONDS=150", "POD_ADDRESS=127.0.0.1",
	"BLOB_DISK_FLOOR_GIBIBYTES=0", // however full the runner's volume is
	"SEAL_KEYS=e2e:ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA=",
}

// replicating lets a server with standbys use the suite's cluster, which commits without waiting.
const replicating = "&synchronous_commit=on"

// takeover bounds a standby's takeover of a leader that stands still: 30 s unchanged and a margin.
const takeover = time.Minute

// standstillBudget is what the failover budget allows for a leader that stands still (B162).
const standstillBudget = 40 * time.Second

func startStandbys(t *testing.T) (leader, standby *builder) {
	t.Helper()
	database := postgres.Database(t) + replicating
	leader = startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	standby = startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	standby.awaitCopies(t)
	return leader, standby
}

// awaitCopies waits until the standby's copies are complete: one that never had them leads only
// after a minute without a leader (B166).
func (b *builder) awaitCopies(t *testing.T) {
	t.Helper()
	require.Eventually(t, b.hasCopies, copied, 100*time.Millisecond, "the standby's copies")
}

// hasCopies reads the standby's metrics; a read that fails says no.
func (b *builder) hasCopies() bool {
	response, err := http.Get(b.metricsURL) //nolint:noctx // ends by itself
	if err != nil {
		return false
	}
	body, err := io.ReadAll(response.Body)
	return errors.Join(err, response.Body.Close()) == nil && strings.Contains(string(body), "builder_replica_complete 1")
}

func leads(event map[string]any) bool { return event["name"] == "startup.lead" }

func TestAStandbyLeadsWhenTheLeaderIsKilled(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	require.Equal(t, http.StatusOK, standby.status(t, "/api/health"))
	require.Equal(t, http.StatusServiceUnavailable, standby.status(t, "/api/ready"))

	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	standby.events.await(t, takeover, leads)
	require.Equal(t, http.StatusOK, standby.status(t, "/api/v1/projects"))
}

// A frozen process keeps its lock and its connections: the standby ends its session, and once it
// runs again it finds another epoch and exits.
func TestAStandbyLeadsWhenTheLeaderStandsStill(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	require.NoError(t, leader.process.Process.Signal(syscall.SIGSTOP))
	t.Cleanup(func() { _ = leader.process.Process.Signal(syscall.SIGCONT) })
	stopped := time.Now()
	standby.events.await(t, takeover, leads)
	require.Less(t, time.Since(stopped), standstillBudget)
	require.Equal(t, http.StatusOK, standby.status(t, "/api/v1/projects"))

	require.NoError(t, leader.process.Process.Signal(syscall.SIGCONT))
	select {
	case <-leader.exited:
	case <-time.After(takeover):
		t.Fatal("the former leader goes on")
	}
	require.Error(t, *leader.exit, "it fails: another server raised the epoch")
	require.Contains(t, leader.events.text(), "another server raised the epoch")
	*leader.exit = nil // ended as it should
}

// Every server has a directory of its own: the database's row decides the installation's id, and
// a directory of another installation refuses the start.
func TestStandbysTakeTheInstallationFromTheDatabase(t *testing.T) {
	t.Parallel()
	database, foreign := postgres.Database(t)+replicating, t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(foreign, "installation-id"), []byte("0123abcd-0000-4000-8000-00000000ffff\n"), 0o600))
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	standby := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	other := startWith(t, launch{database: database, data: foreign, until: "startup.listen", environment: standbys})
	<-other.exited
	require.Error(t, *other.exit)
	require.Contains(t, other.events.text(), "the data directory to 0123abcd")
	require.Equal(t, "0123abcd-0000-4000-8000-00000000ffff\n", installationIn(t, other), "a refused directory's file stays")
	*other.exit = nil

	standby.awaitCopies(t)
	leader.stop(t)
	standby.events.await(t, takeover, leads)
	require.Equal(t, installationIn(t, leader), installationIn(t, standby))
}

func installationIn(t *testing.T, server *builder) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(server.data, "installation-id"))
	require.NoError(t, err)
	return string(content)
}

// A follower of a log on a leader cut off from its database is let go of, 20 s after the pause,
// so that it asks again and reaches whoever leads by then.
func TestALogFollowerOnACutOffLeaderIsLetGo(t *testing.T) {
	t.Parallel()
	link := newDatabaseLink(t, postgres.Database(t)+replicating)
	server := startWith(t, launch{database: link.url, data: t.TempDir(), until: "startup.lead", environment: standbys})
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	stream := server.openLog(t, server.submit(t, admin, "green").ID.String()) // queued: no agent takes it

	cut := time.Now()
	link.proxy.cut.Store(true)
	server.blackHoled = true
	require.NoError(t, stream.connection.SetReadDeadline(cut.Add(takeover*2)))
	for err == nil {
		_, _, err = stream.connection.ReadMessage()
	}

	var timeout net.Error
	require.False(t, errors.As(err, &timeout) && timeout.Timeout(), "the follower is still held: %v", err)
	require.Greater(t, time.Since(cut), 25*time.Second, "not before the pause lasted its 20 s: %v", err)
}

// cutProxy forwards TCP to a database until it is cut: from then on nothing passes, and nothing
// is closed, as between two hosts whose network is gone.
type cutProxy struct {
	address string
	cut     atomic.Bool
	mutex   sync.Mutex
	open    []net.Conn
	drops   int // how often the open connections were closed, under mutex
}

// newCutProxyTo forwards each connection to whatever dial answers for it, side by side: a dial
// that hangs holds up no other connection.
func newCutProxyTo(t *testing.T, dial func(ctx context.Context) (net.Conn, error)) *cutProxy {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &cutProxy{address: listener.Addr().String()}
	ctx, cancel := context.WithCancel(context.Background())
	var routing sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		routing.Wait()
		proxy.mutex.Lock()
		defer proxy.mutex.Unlock()
		for _, connection := range proxy.open {
			_ = connection.Close()
		}
	})
	routing.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			routing.Go(func() { proxy.route(ctx, client, dial) })
		}
	})
	return proxy
}

func (p *cutProxy) route(ctx context.Context, client net.Conn, dial func(ctx context.Context) (net.Conn, error)) {
	dialing, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	drops := p.dropped()
	backend, err := dial(dialing)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.drops != drops {
		_, _ = client.Close(), backend.Close()
		return
	}
	p.open = append(p.open, client, backend)
	go p.forward(client, backend)
	go p.forward(backend, client)
}

func (p *cutProxy) dropped() int {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.drops
}

// forward copies what source sends to destination until the proxy is cut.
func (p *cutProxy) forward(source, destination net.Conn) {
	buffer := make([]byte, 64<<10)
	for {
		read, err := source.Read(buffer)
		if read > 0 && !p.cut.Load() {
			_, _ = destination.Write(buffer[:read])
		}
		if err != nil {
			if !p.cut.Load() {
				_ = destination.Close()
			}
			return
		}
	}
}

// Servers that start together on an unmigrated database: one leads, and every directory holds the
// installation's one id (B160).
func TestServersStartedAtOnceOnAnEmptyDatabaseTakeOneInstallation(t *testing.T) {
	t.Parallel()
	empty := postgres.Database(t)
	reached := make([]func() *builder, 5)
	for index := range reached {
		reached[index] = spawn(t, launch{database: empty + replicating, data: t.TempDir(), until: "startup.listen", environment: standbys})
	}
	servers := make([]*builder, len(reached))
	for index, listening := range reached {
		servers[index] = listening()
	}
	// A server reports itself once it settled the installation and started its leadership.
	watcher, err := pgx.Connect(t.Context(), empty)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, watcher.Close(context.WithoutCancel(t.Context()))) })
	require.Eventually(t, func() bool {
		var reported int // the query fails until the migration made the table
		err := watcher.QueryRow(t.Context(), "SELECT count(*) FROM server_processes").Scan(&reported)
		return err == nil && reported == len(servers)
	}, takeover, 100*time.Millisecond, "every server reports itself")
	leading := func() (count int) {
		for _, server := range servers {
			if server.event("startup.lead") != nil {
				count++
			}
		}
		return count
	}
	require.Eventually(t, func() bool { return leading() > 0 }, takeover, 100*time.Millisecond, "one leads")
	require.Equal(t, 1, leading())
	for _, server := range servers[1:] {
		require.Equal(t, installationIn(t, servers[0]), installationIn(t, server))
	}
}

// A server refused for its directory's id wrote nothing to the database (B160).
func TestADirectoryOfAnotherInstallationWritesNothing(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t) + replicating
	_, err := leadership.Installation(t.Context(), &leadership.SettleOptions{DatabaseURL: url, Candidate: uuid.New(), Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(), Emitter: &testapplication.Events{}})
	require.NoError(t, err)
	connection, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close(context.WithoutCancel(t.Context()))) })
	xmin := func() string {
		var version string
		require.NoError(t, connection.QueryRow(t.Context(), "select xmin::text from leadership").Scan(&version))
		return version
	}
	before := xmin()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "installation-id"), []byte(uuid.NewString()+"\n"), 0o600))
	output, err := serverCommand(t, launch{database: url, data: dir, environment: standbys}).CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(output), "the data directory to")
	require.Equal(t, before, xmin(), "foreign server updated the row")
}

// The failover budget's share of the server: from the lock to leading in under 2 s, with 200
// repositories on the standby's disk, which it has looked through before it waits (B160).
func TestATakeoverWithManyRepositoriesStaysWithinItsBudget(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	admin := leader.client(t, adminKey)
	data := t.TempDir()
	for number := range 200 {
		project, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
			Name: fmt.Sprintf("project-%03d", number), Image: "example.com/sandbox:1",
			Recipes: []api.Recipe{recipe("check", 60, "true")},
		}, nil)
		require.NoError(t, err)
		repository := filepath.Join(data, "git", project.ID.String()+".git")
		output, err := exec.CommandContext(t.Context(), "git", "init", "--bare", "--quiet", repository).CombinedOutput()
		require.NoError(t, err, string(output))
	}
	standby := startWith(t, launch{database: database, data: data, until: "startup.listen", environment: standbys})
	require.Eventually(t, func() bool {
		return strings.Contains(standby.metrics(t), "builder_leadership_warm 1\n")
	}, takeover, 100*time.Millisecond)

	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	standby.events.await(t, takeover, leads)

	total := regexp.MustCompile(`(?m)^builder_takeover_seconds\{step="total"\} (\S+)$`).FindStringSubmatch(standby.metrics(t))
	require.NotNil(t, total, "the takeover is timed")
	seconds, err := strconv.ParseFloat(total[1], 64)
	require.NoError(t, err)
	t.Logf("from the lock to leading: %.3f s", seconds)
	require.Less(t, seconds, 2.0)
}

// held is a request the server has begun to read and that never ends.
type heldRequest struct {
	unfinished *io.PipeWriter
	outcome    chan error // nil: refused or cut; else what answered it
}

func hold(t *testing.T, server *builder) *heldRequest {
	t.Helper()
	body, unfinished := io.Pipe()
	held := &heldRequest{unfinished: unfinished, outcome: make(chan error, 1)}
	// the server says 100 when its handler reads the body: the request is under way
	reading := make(chan struct{})
	traced := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{Got100Continue: func() { close(reading) }})
	request, err := http.NewRequestWithContext(traced, http.MethodPost, server.baseURL+"/projects", body)
	require.NoError(t, err)
	request.Header.Set("Expect", "100-continue")
	request.Header.Set("Authorization", "Bearer "+adminKey)
	request.Header.Set("Content-Type", "application/json")
	go func() {
		var success error
		response, err := http.DefaultClient.Do(request)
		if err == nil {
			if response.StatusCode < http.StatusInternalServerError {
				success = fmt.Errorf("answered %s", response.Status)
			}
			_ = response.Body.Close()
		}
		held.outcome <- success
	}()
	select {
	case <-reading:
	case <-time.After(takeover):
		t.Fatal("the server does not read the request")
	}
	return held
}

// neverASuccess gives up the request's half, which its transport waits for, and says that no
// answer passed for a success.
func (h *heldRequest) neverASuccess(t *testing.T) {
	t.Helper()
	require.NoError(t, h.unfinished.CloseWithError(errors.New("given up")))
	require.NoError(t, <-h.outcome)
}

// handOver stops the leader and waits until the standby leads and the leader has ended in order.
func handOver(t *testing.T, leader, standby *builder) {
	t.Helper()
	stopped := time.Now()
	require.NoError(t, leader.process.Process.Signal(syscall.SIGTERM))
	standby.events.await(t, takeover, leads)
	t.Logf("the standby led %s after the leader's stop", time.Since(stopped).Round(time.Millisecond))
	<-leader.exited
	require.NoError(t, *leader.exit)
}

// The drain's cut (handoverCut of cmd/server): what a stopping leader still has under way is
// reset then.
const drainCut = 3 * time.Second

// drainOf is a stopped leader's account of its drain: how long it waited for what was under way
// and how many connections it reset.
func drainOf(t *testing.T, leader *builder) (waited time.Duration, cut int) {
	t.Helper()
	event := leader.events.await(t, takeover, named("shutdown.handover"))
	drain, _ := event["shutdown"].(map[string]any)
	milliseconds, ok := drain["in_flight_ms"].(float64)
	require.True(t, ok, "%v", event)
	connections, ok := drain["cut_connections"].(float64)
	require.True(t, ok, "%v", event)
	require.NotContains(t, event, "degraded")
	return time.Duration(milliseconds) * time.Millisecond, int(connections)
}

// A leader told to stop hands over at once: an idle one waits for none of its bounds. That is
// shown by what it says and how it ends, not by the time the takeover took, which on a busy host
// is mostly the next leader's own start.
func TestAStoppedIdleLeaderHandsOverAtOnce(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	// an idle connection to the metrics, as a scraper keeps one, holds nothing up
	metrics, err := url.Parse(leader.metricsURL)
	require.NoError(t, err)
	scraper, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", metrics.Host)
	require.NoError(t, err)
	t.Cleanup(func() { _ = scraper.Close() })

	handOver(t, leader, standby) // it exited 0: the last resort did not end it

	waited, cut := drainOf(t, leader)
	require.Zero(t, cut)
	require.Less(t, waited, drainCut, "the drain did not wait for its cut")
	acknowledged := leader.events.await(t, takeover, named("replica.handover"))
	require.Equal(t, map[string]any{"acknowledged": true}, acknowledged["replica"], "the wait for the standby did not run out")
}

// One with a request that never ends hands over at the cut, and that request gets no answer that
// could pass for one.
func TestAStoppedLeaderCutsARequestThatNeverEnds(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	held := hold(t, leader)

	handOver(t, leader, standby) // it exited 0: cut at drainCut, not ended by the last resort

	waited, cut := drainOf(t, leader)
	require.GreaterOrEqual(t, waited, drainCut, "it was given its time")
	require.Positive(t, cut)
	held.neverASuccess(t)
}

// The cut ends what is under way together (B160): a push whose run is not committed yet does not
// exit 0, a follower of a log is let go of and an upload gets no answer that could pass for one.
// The test holds the row of the pushed run, so that the push's update of it waits, and nothing else.
func TestAStoppedLeaderCutsAPushBeforeItsRunIsCommitted(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	standby := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	admin := leader.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	followed := leader.openLog(t, leader.submit(t, admin, "check").ID.String()) // queued: no agent takes it
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "snapshot")

	holder := connect(t, database)
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", requested.ID) // reads pass, its update waits
	require.NoError(t, err)
	observer := connect(t, database)
	push := checkout.Sending(requested.ID.String(), *requested.PushToken, "push", "--quiet", leader.serverURL+"/git/builder.git", "HEAD:"+requested.RefName)
	pushed := make(chan error, 1)
	var said []byte
	go func() {
		var err error
		said, err = push.CombinedOutput()
		pushed <- err
	}()
	require.Eventually(t, func() bool {
		var waits bool
		err := observer.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND datname = current_database() AND query LIKE '-- name: MoveRun %')`).Scan(&waits)
		return err == nil && waits
	}, takeover, 20*time.Millisecond, "the push waits to queue its run")
	held := hold(t, leader)

	stopped := time.Now()
	require.NoError(t, leader.process.Process.Signal(syscall.SIGTERM))
	select {
	case <-leader.exited:
	case <-time.After(takeover):
		t.Fatal("the leader does not end")
	}
	t.Logf("the leader ended %s after its stop", time.Since(stopped).Round(time.Millisecond))
	require.NoError(t, *leader.exit, "cut at drainCut, not ended by the last resort")
	select {
	case err := <-pushed:
		require.Error(t, err, "a push whose run was not committed: %s", said)
	case <-time.After(takeover):
		t.Fatal("the push goes on")
	}
	require.NoError(t, followed.connection.SetReadDeadline(time.Now().Add(takeover)))
	for err = nil; err == nil; _, _, err = followed.connection.ReadMessage() {
	}
	held.neverASuccess(t)
	require.NoError(t, locking.Rollback(t.Context()))

	standby.events.await(t, takeover, leads)
	run, err := standby.client(t, adminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, run.State, "nothing was written after the cut")
}

// connect is a connection of the test's own to the server's database.
func connect(t *testing.T, database string) *pgx.Conn {
	t.Helper()
	connection, err := pgx.Connect(t.Context(), database)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	return connection
}
