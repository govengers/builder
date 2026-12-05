package testdatabase

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/stretchr/testify/require"
)

// Restartable is a PostgreSQL of one test that the test stops and starts again, as a database
// restart does: every session ends, the data stays. postgrestest has no such server
// (docs/dependencies.md), so it runs on embedded-postgres, with the binaries postgrestest
// unpacked, on a TCP port of its own. embedded-postgres creates the cluster and starts it once;
// the helper then restarts it through its own pg_ctl at once, so every incarnation a test uses
// writes its log into serverLog, and every later stop and start is that pg_ctl too.
//
// Why: a stop of the first incarnation failed on a loaded CI runner with "exit status 1" after
// 137 s, its log discarded. A likely cause, not a proven one: embedded-postgres's `pg_ctl stop -w`
// waits pg_ctl's default 60 s, and a shutdown checkpoint on a busy disk may take longer. The
// helper's pg_ctl waits longer, within what the test has left (operationBound), and a failed stop
// or start reports what pg_ctl and the server said.
type Restartable struct {
	url       string
	port      uint32
	reserved  *portReservation // the port, held from the first start to the test's end
	binaries  string
	data      string
	serverLog string        // the server's own log (pg_ctl start -l) from the helper's restart on
	output    *lockedBuffer // what embedded-postgres and every pg_ctl printed
	// fastStop and immediateStop are the cleanup's two pg_ctl waits (stopForGood); killGrace and
	// waitGrace bound every pg_ctl call beyond its own wait (pgctl).
	fastStop, immediateStop time.Duration
	killGrace, waitGrace    time.Duration
}

const (
	// maximumOperation caps one stop or start: twice the 60 s embedded-postgres's stop waited.
	maximumOperation = 120 * time.Second
	// minimumOperation is the least a stop or start is given; with less time left before the
	// test's deadline the helper refuses it rather than run into go test's -timeout.
	minimumOperation = 5 * time.Second
	// killGrace is how long after pg_ctl's own -t its process is killed, and waitGrace how long
	// after that a child of it may hold its output open before the wait ends.
	killGrace = 5 * time.Second
	waitGrace = 2 * time.Second
	// fastStop and immediateStop are the cleanup's waits: a fast stop, then an immediate one, then
	// a kill of the postmaster.
	fastStop      = 20 * time.Second
	immediateStop = 10 * time.Second
	// cleanupReserve is kept back from the test's deadline for the cleanup to run whole: both of
	// its pg_ctl waits with their graces, the kill, and the operation's own graces before it, so go
	// test's -timeout (which panics and runs no cleanup) never falls inside them.
	cleanupReserve = (killGrace + waitGrace) + (fastStop + killGrace + waitGrace) + (immediateStop + killGrace + waitGrace) + 5*time.Second
)

// unsynced is what every start of the server runs with: no fsync. A restart's clean shutdown
// still writes every change to the data files, which the next start reads back; only a crash of the
// machine would lose them. Without the fsyncs, a restart's time no longer depends on how busy the
// machine's disk is.
var unsynced = map[string]string{"fsync": "off"}

// NewRestartable starts the server; it stops after the test.
func NewRestartable(t *testing.T) *Restartable {
	t.Helper()
	return newRestartable(t, reservePort)
}

// newRestartable is NewRestartable whose first start reserves its port with pick.
func newRestartable(t *testing.T, pick portPicker) *Restartable {
	t.Helper()
	directory := t.TempDir()
	if err := tokenPath(directory); err != nil {
		t.Fatalf("a restartable cluster needs a data directory: %v", err)
	}
	restartable := &Restartable{
		binaries:  binaries(directory),
		data:      filepath.Join(directory, "data"),
		serverLog: filepath.Join(directory, "postgres.log"),
		output:    &lockedBuffer{},
		fastStop:  fastStop, immediateStop: immediateStop,
		killGrace: killGrace, waitGrace: waitGrace,
	}
	// Registered first, so it runs last: the port stays reserved until the server is gone.
	t.Cleanup(restartable.releasePort)
	// Registered before the first start: a start that gives up while the server still comes up
	// leaves no server behind.
	t.Cleanup(restartable.stopForGood)
	require.NoError(t, restartable.startFirst(pick, startEmbedded, filepath.Join(directory, "runtime")), "start PostgreSQL:\n%s", restartable.output.String())
	// The first incarnation logs into embedded-postgres's own temporary file, and so does this
	// stop of it; restarted at once, every incarnation the test sees logs into serverLog.
	restartable.Stop(t)
	restartable.Start(t)
	return restartable
}

// portTries is how often the first start takes another port when its port was taken by a
// process outside the tests (the reservation keeps the tests' own clusters off it).
const portTries = 5

// healthWait is how long embedded-postgres waits for a new cluster to answer: two minutes, not its
// 15 s. embedded-postgres v1.34.0 closes its health check's channel when that wait ends, and a
// check still in flight that then succeeds sends on the closed channel and panics the whole test
// binary (docs/dependencies.md); a longer wait makes that need a start slow for two minutes.
const healthWait = 2 * time.Minute

// clusterStarter starts a cluster as embedded-postgres does; startEmbedded in use, a test's own
// in the package's tests.
type clusterStarter func(configuration embeddedpostgres.Config) error

// startEmbedded starts the cluster configuration describes by embedded-postgres.
func startEmbedded(configuration embeddedpostgres.Config) error {
	return embeddedpostgres.NewDatabase(configuration).Start()
}

// startFirst starts the server for the first time, by start, which initialises its data, on a
// port pick reserves. A port that something outside the tests took meanwhile, refused by
// embedded-postgres before it writes anything or by the postmaster's bind, is given back and
// another one taken. Every try begins on an empty data directory: data a refused bind left was
// initialised without its database, which embedded-postgres creates only with a new cluster.
func (r *Restartable) startFirst(pick portPicker, start clusterStarter, runtime string) error {
	var err error
	for range portTries {
		r.releasePort()
		if r.reserved, err = pick(); err != nil {
			return err
		}
		if err = os.RemoveAll(r.data); err != nil {
			return fmt.Errorf("clear the data of a new cluster: %w", err)
		}
		r.port = r.reserved.port
		r.url = fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/builder?sslmode=disable", r.port)
		before := len(r.output.String())
		err = start(embeddedpostgres.DefaultConfig().Version(embeddedpostgres.V18).Port(r.port).Database("builder").
			RuntimePath(runtime).BinariesPath(r.binaries).DataPath(r.data).Logger(r.output).StartParameters(unsynced).
			StartTimeout(healthWait))
		if err == nil || !portTaken(err, r.port) && !bindRefused(r.output.String()[before:]) {
			return err
		}
	}
	return fmt.Errorf("%d ports were taken: %w", portTries, err)
}

// releasePort gives the cluster's port back.
func (r *Restartable) releasePort() {
	if r.reserved != nil {
		r.reserved.release()
	}
}

// portTaken says whether embedded-postgres refused a start on port because something listened
// on it. embedded-postgres (v1.34.0) answers that with a plain error, so its whole text is
// matched, the port included; TestEmbeddedPostgresRefusesATakenPortSo fails if a bump rewords it.
func portTaken(err error, port uint32) bool {
	return err != nil && err.Error() == takenPortMessage(port)
}

// takenPortMessage is embedded-postgres's refusal of a start on a taken port.
func takenPortMessage(port uint32) string {
	return fmt.Sprintf("process already listening on port %d", port)
}

// bindRefused says whether a postmaster's log says its port was in use: a bind refused for that
// reason, or no socket at all. A bind of IPv6 refused for another reason (a container without
// IPv6 logs one on every start) is none.
func bindRefused(log string) bool {
	for line := range strings.Lines(log) {
		if strings.Contains(line, "could not bind") && strings.Contains(line, "Address already in use") ||
			strings.Contains(line, "could not create any TCP/IP sockets") {
			return true
		}
	}
	return false
}

// URL is the database's connection URL.
func (r *Restartable) URL() string { return r.url }

// Stop stops the server: PostgreSQL ends every session (a fast shutdown) and writes its data.
func (r *Restartable) Stop(t *testing.T) {
	t.Helper()
	require.NoError(t, r.pgctl(t.Context(), operationBound(t, "stop"), "stop", "-m", "fast"))
}

// Start starts the server on its data and answers once it accepts connections.
func (r *Restartable) Start(t *testing.T) {
	t.Helper()
	require.NoError(t, r.pgctl(t.Context(), operationBound(t, "start"), "start", "-l", r.serverLog, "-o", "-p "+strconv.FormatUint(uint64(r.port), 10)+" -c fsync=off"))
}

// operationBound is how long one stop or start may wait (operationWithin); a test whose deadline
// leaves too little fails at once with why.
func operationBound(t *testing.T, action string) time.Duration {
	t.Helper()
	deadline, bounded := t.Deadline()
	bound, err := operationWithin(time.Now(), deadline, bounded)
	if err != nil {
		t.Fatalf("PostgreSQL's %s: %v", action, err)
	}
	return bound
}

// operationWithin is maximumOperation, or what the deadline leaves beside the cleanup's reserve;
// an error when that is less than minimumOperation.
func operationWithin(now, deadline time.Time, bounded bool) (time.Duration, error) {
	if !bounded {
		return maximumOperation, nil
	}
	left := deadline.Sub(now) - cleanupReserve
	if left < minimumOperation {
		return 0, fmt.Errorf("the test's deadline leaves %s, and a stop or start needs %s beside the cleanup's %s",
			deadline.Sub(now).Round(time.Second), minimumOperation, cleanupReserve)
	}
	return min(maximumOperation, left), nil
}

// pgctl runs pg_ctl's action and waits for it within bound; a failure says what pg_ctl and the
// server said.
func (r *Restartable) pgctl(ctx context.Context, bound time.Duration, action string, arguments ...string) error {
	ctx, cancel := context.WithTimeout(ctx, bound+r.killGrace) // pg_ctl's own -t gives up first
	defer cancel()
	seconds := strconv.Itoa(max(1, int(bound.Seconds())))
	command := exec.CommandContext(ctx, filepath.Join(r.binaries, "bin", "pg_ctl"), append([]string{action, "-w", "-t", seconds, "-D", r.data}, arguments...)...) //nolint:gosec // G204: the test's own pg_ctl
	command.Stdout, command.Stderr = r.output, r.output
	command.WaitDelay = r.waitGrace // a child of a killed pg_ctl that holds its output ends no wait
	if err := command.Run(); err != nil {
		serverLog, _ := os.ReadFile(r.serverLog) // absent before the helper's first start
		return fmt.Errorf("pg_ctl %s within %s: %w\npg_ctl and embedded-postgres said:\n%s\nthe server's log:\n%s", action, bound, err, r.output.String(), serverLog)
	}
	return nil
}

// stopForGood is the cleanup: a fast stop, then an immediate one, then a kill of the postmaster,
// each bounded (cleanupReserve), so no server outlives the test and the cleanup never hangs. A
// server that does not run answers errors that change nothing.
func (r *Restartable) stopForGood() {
	ctx := context.Background() // the test's context has ended
	if r.pgctl(ctx, r.fastStop, "stop", "-m", "fast") == nil {
		return
	}
	if r.pgctl(ctx, r.immediateStop, "stop", "-m", "immediate") == nil {
		return
	}
	if pid, err := r.postmaster(); err == nil {
		_ = syscall.Kill(pid, syscall.SIGKILL) // gone already: nothing to do
	}
}

// postmaster answers the pid in the data directory's postmaster.pid when that process is still
// this cluster's postmaster: its command line's -D names exactly this data directory, so a pid
// the system gave to another process since is never killed.
func (r *Restartable) postmaster() (int, error) {
	content, err := os.ReadFile(filepath.Join(r.data, "postmaster.pid"))
	if err != nil {
		return 0, err
	}
	first, _, _ := strings.Cut(string(content), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(first))
	if err != nil || pid <= 0 {
		return 0, errors.Join(errors.New("postmaster.pid names no pid"), err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	arguments, err := exec.CommandContext(ctx, "ps", "-o", "args=", "-p", strconv.Itoa(pid)).Output() //nolint:gosec // G204: ps of a pid read as a number
	if err != nil {
		return 0, fmt.Errorf("process %d: %w", pid, err)
	}
	if !namesDataDirectory(strings.Fields(string(arguments)), r.data) {
		return 0, fmt.Errorf("process %d is not this cluster's postmaster: %s", pid, strings.TrimSpace(string(arguments)))
	}
	return pid, nil
}

// tokenPath refuses a path ps would print as more than one token: ps joins a process's arguments
// with spaces, so only a path without whitespace comes back as exactly one.
func tokenPath(path string) error {
	if strings.ContainsFunc(path, unicode.IsSpace) {
		return fmt.Errorf("the path %q holds whitespace, which ps prints as an argument boundary", path)
	}
	return nil
}

// namesDataDirectory says whether a command line's -D argument is exactly data: a postmaster of
// another cluster whose path merely begins with it (data-other, t.TempDir's 001 and 0010) is not.
// The token match is unambiguous: data holds no whitespace (tokenPath), so a -D whose first token
// equals it names data itself or a path that continues it after a space, and such a path would
// lie inside the test's own fresh t.TempDir, which only this test writes into: no other cluster
// has its data there.
func namesDataDirectory(arguments []string, data string) bool {
	for index, argument := range arguments {
		if argument == "-D" && index+1 < len(arguments) && arguments[index+1] == data {
			return true
		}
	}
	return false
}

// lockedBuffer collects what embedded-postgres and pg_ctl print, from any goroutine.
type lockedBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

// binaries is the directory of the PostgreSQL programs: the copy postgrestest unpacked once per
// machine when it is complete (an unpack takes seconds, half a minute under the race detector),
// else a copy of the test's own below directory.
func binaries(directory string) string {
	home, err := os.UserHomeDir()
	if err == nil {
		unpacked := filepath.Join(home, ".embedded-postgres-go", "postgrestest", "postgres-"+string(embeddedpostgres.V18))
		complete := true
		for _, program := range []string{"initdb", "pg_ctl", "postgres"} {
			if _, err := os.Stat(filepath.Join(unpacked, "bin", program)); err != nil {
				complete = false
			}
		}
		if complete {
			return unpacked
		}
	}
	return filepath.Join(directory, "binaries")
}
