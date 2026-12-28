package leadership_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/internal/testwait"
)

// The roles that end the application_name of a lock session and of a report session.
const (
	lockSuffix   = ":k"
	reportSuffix = ":r"
)

// relay is the address the servers reach their database at, as a service is: it decides for each
// new connection which instance it goes to, and leaves the ones it has where they are.
type relay struct {
	url   string
	first string
	mutex sync.Mutex
	// route answers the instance for a new connection of the application_name.
	route  func(name string) (second bool)
	opened map[string]int // connections by the suffix of their application_name
	second string
	// held is a statement's text: what a lock session sends with it in it stays here.
	held    []byte
	kept    chan struct{} // told of a statement kept back
	sockets []net.Conn
	copying sync.WaitGroup
	closed  chan struct{}
}

func newRelay(t *testing.T, first, second string) *relay {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := func(database string) *url.URL {
		parsed, err := url.Parse(database)
		require.NoError(t, err)
		return parsed
	}
	through := address(first)
	forwarding := &relay{first: through.Host, second: address(second).Host, opened: map[string]int{}, kept: make(chan struct{}, 1), closed: make(chan struct{})}
	forwarding.toFirst()
	through.Host = listener.Addr().String()
	forwarding.url = through.String()
	forwarding.copying.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			forwarding.copying.Go(func() { forwarding.serve(client) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		close(forwarding.closed)
		forwarding.mutex.Lock()
		for _, socket := range forwarding.sockets {
			_ = socket.Close()
		}
		forwarding.sockets = nil
		forwarding.mutex.Unlock()
		forwarding.copying.Wait()
	})
	return forwarding
}

func (r *relay) decide(route func(name string) bool) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.route = route
}

func (r *relay) toFirst()  { r.decide(func(string) bool { return false }) }
func (r *relay) toSecond() { r.decide(func(string) bool { return true }) }

func (r *relay) connections(suffix string) int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.opened[suffix]
}

const cancelRequest = 80877102

// serve forwards one connection, which its first message routes.
func (r *relay) serve(client net.Conn) {
	defer func() { _ = client.Close() }()
	length := make([]byte, 4)
	if _, err := io.ReadFull(client, length); err != nil {
		return
	}
	message := make([]byte, binary.BigEndian.Uint32(length))
	copy(message, length)
	if _, err := io.ReadFull(client, message[4:]); err != nil {
		return
	}
	// a request to cancel names no session: both instances get it, one of them knows its key
	if binary.BigEndian.Uint32(message[4:8]) == cancelRequest {
		for _, address := range []string{r.first, r.second} {
			if server := r.dial(address); server != nil {
				_, _ = server.Write(message)
				_, _ = io.Copy(io.Discard, server)
				_ = server.Close()
			}
		}
		return
	}
	name := ""
	parameters := bytes.Split(message[8:], []byte{0})
	for index := 0; index+1 < len(parameters); index += 2 {
		if string(parameters[index]) == "application_name" {
			name = string(parameters[index+1])
		}
	}
	r.mutex.Lock()
	address := r.first
	if r.route(name) {
		address = r.second
	}
	if len(name) > 2 {
		r.opened[name[len(name)-2:]]++
	}
	r.mutex.Unlock()
	server := r.dial(address)
	if server == nil {
		return
	}
	defer func() { _ = server.Close() }()
	r.mutex.Lock()
	r.sockets = append(r.sockets, client, server)
	r.mutex.Unlock()
	if _, err := server.Write(message); err != nil {
		return
	}
	r.copying.Go(func() {
		_, _ = io.Copy(&sent{relay: r, lock: strings.HasSuffix(name, lockSuffix), server: server}, client)
		_ = server.Close()
	})
	_, _ = io.Copy(client, server)
}

// hold keeps back, from now on, what a lock session sends with statement in it: the instance never
// gets it, and the session waits for its answer.
func (r *relay) hold(statement string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.held = []byte(statement)
}

// keeping waits until a statement is kept back, and keeps none from then on.
func (r *relay) keeping(t *testing.T) {
	t.Helper()
	testapplication.Receive(t, r.kept, leaderEvent, "a statement kept back")
	r.hold("")
}

// sent is what a client sends on its way to the instance.
type sent struct {
	relay  *relay
	lock   bool
	server net.Conn
}

func (s *sent) Write(data []byte) (int, error) {
	s.relay.mutex.Lock()
	held := s.lock && len(s.relay.held) > 0 && bytes.Contains(data, s.relay.held)
	s.relay.mutex.Unlock()
	if held {
		select {
		case s.relay.kept <- struct{}{}:
		default:
		}
		<-s.relay.closed
		return 0, net.ErrClosed
	}
	return s.server.Write(data)
}

func (r *relay) dial(address string) net.Conn {
	server, err := (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "tcp", address)
	if err != nil {
		return nil
	}
	return server
}

// instances are two instances of one database, with the same leadership row under epoch 1, behind
// a relay that leads to the first.
type instances struct {
	relay        *relay
	installation uuid.UUID
	first        *pgx.Conn
	second       *pgx.Conn
	secondURL    string
}

func newInstances(t *testing.T) *instances {
	t.Helper()
	first, second := testdatabase.NewRestartable(t).URL(), testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	for _, database := range []string{first, second} {
		lead(t, newStandby(t, database, installation, quick()), nil).stop()
	}
	return &instances{
		relay: newRelay(t, first, second), installation: installation,
		first: administration(t, first), second: administration(t, second), secondURL: second,
	}
}

// replicate gives the second instance the leadership row of the first, as a replica has it.
func (i *instances) replicate(t *testing.T) {
	t.Helper()
	var epoch int64
	var process string
	require.NoError(t, i.first.QueryRow(t.Context(), "SELECT epoch, process FROM leadership").Scan(&epoch, &process))
	_, err := i.second.Exec(t.Context(), "UPDATE leadership SET epoch = $1, process = $2", epoch, process)
	require.NoError(t, err)
}

// still is a timing under which a server ends nobody and confirms only what it takes to lead.
func still() leadership.Timing {
	timing := quick()
	timing.Still, timing.StillUnconfirmed, timing.StillUnraised = time.Hour, time.Hour, time.Hour
	return timing
}

// reporting is the backends of the server's report session: what its reports ran last is theirs.
func reporting(t *testing.T, instance *pgx.Conn, server *candidate, condition string) (pids []int32) {
	t.Helper()
	require.NoError(t, instance.QueryRow(t.Context(),
		`SELECT coalesce(array_agg(pid), '{}') FROM pg_stat_activity WHERE application_name = $1
		AND query ~ 'name: (ReportServerProcess|DeleteGoneServerProcesses|CountWarmStandbys) ' AND `+condition,
		server.ApplicationName()+reportSuffix).Scan(&pids))
	return pids
}

// endReporting ends the server's report session on instance, as the bound of its commit would.
func endReporting(t *testing.T, instance *pgx.Conn, server *candidate) {
	t.Helper()
	var pids []int32
	require.Eventually(t, func() bool {
		pids = reporting(t, instance, server, "true")
		return len(pids) == 1
	}, leaderEvent, 10*time.Millisecond, "the report session")
	terminate(t, instance, pids[0])
}

// The paused leader whose lock and confirmation sessions are with an instance that lives on and
// commits nothing leads on the new one as soon as a report of its own was committed there.
func TestAPausedLeaderLeadsOnTheNewInstance(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := quick()
	timing.Unconfirmed = 2 * time.Second
	former := lead(t, newStandbyWith(t, two.relay.url, two.installation, timing, func(options *leadership.Options) {
		options.Wait = func(context.Context, int) error { time.Sleep(100 * time.Millisecond); return nil }
	}), nil)
	two.replicate(t)
	unreplicated(t, two.first)
	testapplication.Receive(t, former.paused, leaderEvent, "the pause")

	two.relay.toSecond()
	flipped := time.Now()
	endReporting(t, two.first, former.candidate)

	awaitState(t, former.candidate, leadership.StateLeading)
	require.Less(t, time.Since(flipped), 8*time.Second, "without waiting for a confirmation's bound")
	require.Equal(t, int64(2), former.Epoch())
	require.Equal(t, int64(2), epochOf(t, two.second))
	require.NotEmpty(t, former.events.Matching("name", "leadership.instance"), "it says what it gave up")
}

// A standby whose raise hangs on the old instance goes back to waiting, and the former leader
// leads on the new one under its epoch.
func TestAStandbysRaiseOnTheOldInstanceIsGivenUp(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := still()
	timing.Confirm, timing.Unconfirmed = time.Hour, time.Hour
	former := lead(t, newStandby(t, two.relay.url, two.installation, timing), nil)
	two.replicate(t)
	successors := still()
	successors.Precedence = 3 * time.Second
	successor := newStandby(t, two.relay.url, two.installation, successors)
	acquired := waiting(t, successor)
	awaitLockSession(t, two.first, successor, func(pid int32) bool { return pid != 0 }, "it asks")
	unreplicated(t, two.first)
	terminate(t, two.first, lockSessionOf(t, two.first, former.candidate))
	testapplication.Receive(t, former.paused, leaderEvent, "the pause")
	awaitLockSessionWaiting(t, two.first, successor, "wait_event", "SyncRep")

	two.relay.toSecond()
	endReporting(t, two.first, former.candidate)
	endReporting(t, two.first, successor)
	testapplication.Send(t, former.resumes, struct{}{}, leaderEvent, "the former leader resumes")

	awaitState(t, former.candidate, leadership.StateLeading)
	awaitLockSession(t, two.second, successor, func(pid int32) bool { return pid != 0 }, "the standby asks on the new instance")
	require.Zero(t, successor.Epoch())
	require.Empty(t, acquired)
	require.Equal(t, int64(2), former.Epoch())
	require.Equal(t, int64(2), epochOf(t, two.second))
}

// The drain on one instance and a confirmation on another admit nothing: the confirmation session
// is opened anew once, and where that is not on the drained instance either, the attempt fails.
func TestOnlyAConfirmationOnTheDrainedInstanceAdmits(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := quick()
	timing.Report, timing.Confirm, timing.Unconfirmed = time.Hour, time.Hour, time.Hour // no report decides
	former := lead(t, newStandby(t, two.relay.url, two.installation, timing), nil)
	two.replicate(t)
	two.relay.decide(func(name string) bool { return !strings.HasSuffix(name, reportSuffix) })
	terminate(t, two.first, lockSessionOf(t, two.first, former.candidate))
	testapplication.Receive(t, former.paused, leaderEvent, "the pause")
	opened := two.relay.connections(reportSuffix)

	testapplication.Send(t, former.resumes, struct{}{}, leaderEvent, "the first attempt")
	require.Eventually(t, func() bool { return len(former.events.Matching("name", "leadership.resume")) == 1 }, leaderEvent, 10*time.Millisecond)

	require.Contains(t, fmt.Sprint(former.events.Matching("name", "leadership.resume")[0]),
		"another instance than the drained one")
	require.Error(t, former.Available())
	require.Equal(t, opened+1, two.relay.connections(reportSuffix), "opened anew once")

	two.relay.toSecond()
	testapplication.Send(t, former.resumes, struct{}{}, leaderEvent, "the second attempt")
	awaitState(t, former.candidate, leadership.StateLeading)
}

// A report session that lands on an instance that commits nothing decides nothing, and one that
// connects to the same instance again changes nothing: the standby keeps its lock session, with
// the patience it has, and leads once it may.
func TestOnlyACommittedReportOfAnotherInstanceGivesSessionsUp(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	former := lead(t, newStandby(t, two.secondURL, two.installation, still()), nil)
	two.relay.toSecond()
	standby := newStandby(t, two.relay.url, two.installation, still())
	acquired := waiting(t, standby)
	var asking int32
	awaitLockSession(t, two.second, standby, func(pid int32) bool { asking = pid; return pid != 0 }, "it asks")
	reports := func() {
		time.Sleep(10 * still().Report) //nolint:forbidigo // that nothing is given up has no event
		require.Equal(t, asking, lockSessionOf(t, two.second, standby), "the same lock session")
		require.Empty(t, standby.events.Matching("name", "leadership.instance"))
	}

	endReporting(t, two.second, standby) // the same instance again
	reports()

	unreplicated(t, two.first)
	two.relay.decide(func(name string) bool { return !strings.HasSuffix(name, reportSuffix) })
	endReporting(t, two.second, standby)
	require.Eventually(t, func() bool { return len(reporting(t, two.first, standby, "wait_event = 'SyncRep'")) == 1 },
		leaderEvent, 10*time.Millisecond, "a report hangs on the old instance")
	reports()
	cancelReplicationWait(t, two.first) // the report is answered with a warning: it failed
	reports()

	former.stop()
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"))
	require.Equal(t, former.Epoch()+1, standby.Epoch())
}

// A lock session on another instance than the one that commits the reports is dropped, as often as
// it lands there: one that waits for the lock, and one whose raise hangs.
func TestALockSessionOnTheOldInstanceIsDroppedEachTime(t *testing.T) {
	t.Parallel()
	for name, old := range map[string]func(t *testing.T, instance *pgx.Conn){
		"it waits for the lock": func(t *testing.T, instance *pgx.Conn) {
			t.Helper()
			_, err := instance.Exec(t.Context(), "SELECT pg_advisory_lock($1)", leadership.LockKey)
			require.NoError(t, err)
		},
		"its raise hangs": unreplicated,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			two := newInstances(t)
			old(t, two.first)
			left := 2
			two.relay.decide(func(name string) bool {
				if !strings.HasSuffix(name, lockSuffix) || left == 0 {
					return true
				}
				left--
				return false
			})
			standby := newStandby(t, two.relay.url, two.installation, still())

			require.NoError(t, testapplication.Receive(t, waiting(t, standby), leaderEvent, "the acquisition's end"))

			require.GreaterOrEqual(t, two.relay.connections(lockSuffix), 3)
			require.Equal(t, int64(2), standby.Epoch())
			require.Equal(t, int64(2), epochOf(t, two.second))
		})
	}
}

// A server that leads keeps what it has when a report of its own is committed on another instance:
// its confirmations decide.
func TestALeaderIsLeftToItsConfirmations(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	leader := lead(t, newStandby(t, two.relay.url, two.installation, still()), nil)
	lock := lockSessionOf(t, two.first, leader.candidate)

	two.relay.toSecond()
	endReporting(t, two.first, leader.candidate)
	require.Eventually(t, func() bool { return len(reporting(t, two.second, leader.candidate, "state = 'idle'")) == 1 },
		leaderEvent, 10*time.Millisecond, "the reports are committed on the other instance")
	time.Sleep(10 * still().Report) //nolint:forbidigo // that nothing is given up has no event

	require.NoError(t, leader.Available())
	require.Equal(t, lock, lockSessionOf(t, two.first, leader.candidate))
	require.Empty(t, leader.paused)
	require.Empty(t, leader.events.Matching("name", "leadership.instance"))
}

// A standby whose report is the first to be committed on the new instance leaves the lock to the
// former leader, which learns of that instance by a report of its own, later: the standby waits
// the precedence and one report, after it waited for the lock and after its raise was cut.
func TestAStandbyThatLearnsFirstLeavesTheFormerLeaderFirst(t *testing.T) {
	t.Parallel()
	for name, raising := range map[string]bool{"it waits for the lock": false, "its raise hangs": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			two := newInstances(t)
			timing := still()
			timing.Unconfirmed = 2 * time.Second
			if raising {
				timing.Confirm, timing.Unconfirmed = time.Hour, time.Hour
			}
			former := lead(t, newStandby(t, two.relay.url, two.installation, timing), nil)
			two.replicate(t)
			successors := still()
			successors.Precedence, successors.Report = 500*time.Millisecond, 4*time.Second
			successor := newStandby(t, two.relay.url, two.installation, successors)
			acquired := waiting(t, successor)
			awaitLockSession(t, two.first, successor, func(pid int32) bool { return pid != 0 }, "it asks")
			unreplicated(t, two.first)
			if raising {
				terminate(t, two.first, lockSessionOf(t, two.first, former.candidate))
			}
			testapplication.Receive(t, former.paused, leaderEvent, "the pause")
			if raising {
				awaitLockSessionWaiting(t, two.first, successor, "wait_event", "SyncRep")
			}

			two.relay.toSecond()
			endReporting(t, two.first, successor)
			require.Eventually(t, func() bool { return len(successor.events.Matching("name", "leadership.instance")) == 1 },
				leaderEvent, 10*time.Millisecond, "the standby learns of the other instance first")
			// longer than the precedence alone, shorter than it and a report
			time.Sleep(1500 * time.Millisecond) //nolint:forbidigo // the former leader's report comes late
			require.Equal(t, int64(2), epochOf(t, two.second), "the standby has not raised")
			endReporting(t, two.first, former.candidate)
			require.Eventually(t, func() bool { return len(former.events.Matching("name", "leadership.instance")) == 1 },
				leaderEvent, 10*time.Millisecond, "the former leader learns of it")
			testapplication.Send(t, former.resumes, struct{}{}, leaderEvent, "the former leader resumes")

			awaitState(t, former.candidate, leadership.StateLeading)
			awaitLockSession(t, two.second, successor, func(pid int32) bool { return pid != 0 }, "the standby asks on the new instance")
			require.Empty(t, acquired)
			require.Zero(t, successor.Epoch())
			require.Equal(t, int64(2), former.Epoch())
			require.Equal(t, int64(2), epochOf(t, two.second))
		})
	}
}

// The database is another instance after the raise was answered and before the admission: the start
// ends and never admits. It does so while the drain or the migration waits on the instance before,
// cut by the first report that is committed elsewhere, and when the confirmation session, opened
// anew, lands elsewhere before any report did.
func TestAStartOvertakenByAnotherInstanceAfterItsRaiseEnds(t *testing.T) {
	t.Parallel()
	for name, waits := range map[string]string{"the drain waits": "drain", "the migration waits": "migration", "the confirmation is elsewhere": "confirmation"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			two := newInstances(t)
			timing := still()
			if waits == "confirmation" {
				timing.Report, timing.Confirm = time.Hour, time.Hour // no report decides
			}
			migrating := make(chan struct{})
			var once sync.Once
			standby := newStandbyWith(t, two.relay.url, two.installation, timing, func(options *leadership.Options) {
				options.Migrate = func(ctx context.Context, _ *sql.DB) error {
					switch waits {
					case "drain":
						return errors.New("the drain was to wait")
					case "migration":
						once.Do(func() { close(migrating) })
						<-ctx.Done()
						return ctx.Err()
					default:
						two.relay.toSecond()
						return endSessions(ctx, two.first, reportSuffix)
					}
				}
			})
			if waits == "drain" {
				two.relay.hold("name: TerminateInstallationSessions ")
			}
			acquired := waiting(t, standby)
			if waits != "confirmation" {
				if waits == "migration" {
					testapplication.Receive(t, migrating, leaderEvent, "the migration")
				} else {
					require.Eventually(t, func() bool { return epochOf(t, two.first) == 2 }, leaderEvent, 10*time.Millisecond, "raised")
				}
				two.relay.toSecond()
				endReporting(t, two.first, standby)
			}

			err := testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end")

			require.ErrorContains(t, err, "another instance than")
			require.Error(t, standby.CouldLead(), "it counts as no warm standby")
			require.Error(t, standby.Available())
			require.Equal(t, int64(2), epochOf(t, two.first), "one raise")
			require.Equal(t, int64(1), epochOf(t, two.second))
		})
	}
}

// moveReports ends the server's report sessions on former until one is open on next. Once is not
// enough: a session that was still being opened when the address moved arrives on former all the
// same, and the server goes on confirming there. It answers no error once a session is on next.
func moveReports(ctx context.Context, former, next *pgx.Conn, server *candidate) error {
	ctx, cancel := context.WithTimeout(ctx, leaderEvent)
	defer cancel()
	for {
		if err := endSessions(ctx, former, reportSuffix); err != nil {
			return err
		}
		var arrived bool
		err := next.QueryRow(ctx, "SELECT count(*) > 0 FROM pg_stat_activity WHERE application_name = $1",
			server.ApplicationName()+reportSuffix).Scan(&arrived)
		if err != nil || arrived {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no report session arrived on the other instance: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// endSessions ends every session of an application_name that ends in suffix.
func endSessions(ctx context.Context, instance *pgx.Conn, suffix string) error {
	_, err := instance.Exec(ctx,
		"SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE right(application_name, length($1)) = $1", suffix)
	return err
}

// A session of the pool or of a change feed that lands on an instance the database is no more, after
// the admission, is refused: what was revoked since is still there. Nothing pauses, and both work
// once the address leads to the drained instance again.
func TestOnlySessionsOnTheDrainedInstanceAreAdmitted(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	two.relay.toSecond()
	leader := lead(t, newStandby(t, two.relay.url, two.installation, still()), nil)
	// the old instance has the same row, so the epoch does not tell them apart
	var epoch int64
	var process string
	require.NoError(t, two.second.QueryRow(t.Context(), "SELECT epoch, process FROM leadership").Scan(&epoch, &process))
	_, err := two.first.Exec(t.Context(), "UPDATE leadership SET epoch = $1, process = $2", epoch, process)
	require.NoError(t, err)
	pool := newPool(t, leader.candidate)
	listen := leader.Listener(pool)

	two.relay.toFirst()
	_, err = pool.Exec(t.Context(), "SELECT 1")
	require.ErrorIs(t, err, leadership.ErrNotLeading)
	_, err = listen(t.Context())
	require.ErrorIs(t, err, leadership.ErrNotLeading)
	require.NoError(t, leader.Available())
	require.Empty(t, leader.paused)

	two.relay.toSecond()
	_, err = pool.Exec(t.Context(), "SELECT 1")
	require.NoError(t, err)
	connection, err := listen(t.Context())
	require.NoError(t, err)
	require.NoError(t, connection.Close(t.Context()))
	require.Empty(t, leader.paused)
}

// A restart of the database between the answered raise and the admission ends the start, like
// every error there: the restarted database is another instance, and nothing waits for the one
// that was drained.
func TestARestartOfTheDatabaseAfterTheRaiseEndsTheStart(t *testing.T) {
	t.Parallel()
	server := testdatabase.NewRestartable(t)
	url, installation := server.URL(), uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil).stop()
	var once sync.Once
	standby := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		options.Migrate = func(context.Context, *sql.DB) error {
			once.Do(func() {
				server.Stop(t)
				server.Start(t)
			})
			return nil
		}
	})

	err := testapplication.Receive(t, waiting(t, standby), leaderEvent, "the acquisition's end")

	require.Error(t, err)
	require.Error(t, standby.CouldLead())
	require.Error(t, standby.Available())
	require.Equal(t, int64(2), epochOf(t, administration(t, url)), "one raise")
}

// Every confirmation of an admitted server counts only on the instance its lock session was drained
// on: one that could be committed elsewhere does not keep it leading, while the sessions it would
// serve with are refused there.
func TestAConfirmationOnAnotherInstanceDoesNotKeepALeaderLeading(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := still()
	timing.Unconfirmed = 2 * time.Second
	leader := lead(t, newStandbyWith(t, two.relay.url, two.installation, timing, soon), nil)
	two.replicate(t)

	two.relay.decide(func(name string) bool { return strings.HasSuffix(name, reportSuffix) })
	require.NoError(t, moveReports(t.Context(), two.first, two.second, leader.candidate))

	require.Eventually(t, func() bool {
		err := leader.Confirm(t.Context())
		return err != nil && strings.Contains(err.Error(), "another instance than")
	}, leaderEvent, 10*time.Millisecond, "a mutation's confirmation is refused too")
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	var lost []map[string]any
	require.Eventually(t, func() bool {
		lost = leader.events.Matching("name", "leadership.lost")
		return len(lost) == 1
	}, leaderEvent, 10*time.Millisecond, "said, maybe after the pause began")
	require.Contains(t, fmt.Sprint(lost[0]), "cause:unconfirmed")
	two.relay.toSecond()
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.Equal(t, int64(2), leader.Epoch())
	require.Equal(t, int64(2), epochOf(t, two.second))
	_, err := newPool(t, leader.candidate).Exec(t.Context(), "SELECT 1")
	require.NoError(t, err, "the pool hands out sessions there")
}

// The confirmations from the raise on count only on the instance the epoch was raised on.
func TestAConfirmationFromTheRaiseOnCommitsOnTheRaisingInstanceOnly(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := still()
	timing.Report = time.Hour // no report decides
	standby := newStandby(t, two.relay.url, two.installation, timing)
	two.relay.hold("name: TerminateInstallationSessions ")
	waiting(t, standby)
	two.relay.keeping(t)
	two.replicate(t)
	_, err := two.second.Exec(t.Context(), "UPDATE leadership SET confirmed_at = NULL")
	require.NoError(t, err)

	two.relay.toSecond()
	require.NoError(t, moveReports(t.Context(), two.first, two.second, standby))

	require.Eventually(t, func() bool { return two.relay.connections(reportSuffix) > 1 }, leaderEvent, 10*time.Millisecond, "it connects there")
	testwait.Never(t, func() bool {
		var confirmed bool
		err := two.second.QueryRow(context.WithoutCancel(t.Context()), "SELECT confirmed_at IS NOT NULL FROM leadership").Scan(&confirmed)
		return err == nil && confirmed
	}, time.Second, 20*time.Millisecond, "confirmed on another instance than the raise's")
}

// A confirmation between the raise and the admission that reached another instance, whose row has
// an older epoch, would find no row of its own there and take this server for replaced.
func TestAStrayConfirmationDoesNotDeposeAClaim(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := still()
	timing.Report, timing.Confirm = time.Hour, 50*time.Millisecond
	var standby *candidate // the migration asks it
	standby = newStandbyWith(t, two.relay.url, two.installation, timing, func(options *leadership.Options) {
		options.Migrate = func(ctx context.Context, _ *sql.DB) error {
			before := two.relay.connections(reportSuffix)
			two.relay.toSecond()
			if err := moveReports(ctx, two.first, two.second, standby); err != nil {
				return err
			}
			// it has asked there: a confirmation was run, or a session opened and given up twice
			require.Eventually(t, func() bool {
				return two.relay.connections(reportSuffix) >= before+2 || confirmationsRun(ctx, two.second) > 0
			}, leaderEvent, 10*time.Millisecond, "asked on the second instance")
			two.relay.toFirst()
			return nil
		}
	})
	t.Cleanup(standby.Close)

	require.NoError(t, standby.Acquire(t.Context()))
}

// confirmationsRun counts the sessions whose last statement was a confirmation.
func confirmationsRun(ctx context.Context, instance *pgx.Conn) (sessions int) {
	err := instance.QueryRow(context.WithoutCancel(ctx), `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND query ~ 'name: ConfirmLeadership ' AND state = 'idle'`).Scan(&sessions)
	if err != nil {
		return 0
	}
	return sessions
}

// A confirmation asked for while the server pauses counts on the instance it last led on only.
func TestAConfirmationWhilePausedCommitsOnTheDrainedInstanceOnly(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	leader := lead(t, newStandby(t, two.relay.url, two.installation, still()), nil)
	two.replicate(t)
	connection, err := newPool(t, leader.candidate).Acquire(t.Context())
	require.NoError(t, err)
	lost := connection.Conn()
	connection.Release()
	leader.Lost(lost)
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")

	two.relay.decide(func(name string) bool { return strings.HasSuffix(name, reportSuffix) })
	require.NoError(t, moveReports(t.Context(), two.first, two.second, leader.candidate))

	require.Eventually(t, func() bool {
		err = leader.Confirm(t.Context())
		return err == nil || strings.Contains(err.Error(), "another instance than")
	}, leaderEvent, 10*time.Millisecond, "answered from there")
	require.ErrorContains(t, err, "another instance than", "not confirmed on another instance than the one it led on")
}

// An attempt to resume is cut when its lock session's instance is no more.
func TestAResumeOnAnInstanceThatIsNoMoreIsCut(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	leader := lead(t, newStandbyWith(t, two.relay.url, two.installation, still(), soon), nil)
	two.replicate(t)
	connection, err := newPool(t, leader.candidate).Acquire(t.Context())
	require.NoError(t, err)
	lost := connection.Conn()
	connection.Release()
	two.relay.hold("stmtcache_") // any statement it has prepared: its text is not sent again
	leader.Lost(lost)
	two.relay.keeping(t)

	two.relay.toSecond()
	endReporting(t, two.first, leader.candidate)

	awaitState(t, leader.candidate, leadership.StateLeading)
	require.Equal(t, int64(2), epochOf(t, two.second))
}

// A standby's question on a lock session is cut when that one's instance is no more.
func TestAStandbysQuestionOnAnInstanceThatIsNoMoreIsCut(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	timing := still()
	timing.LookBound = time.Hour // nothing else cuts it
	standby := newStandby(t, two.relay.url, two.installation, timing)
	two.relay.hold("name: TryLockLeadership ")
	acquired := waiting(t, standby)
	two.relay.keeping(t)

	two.relay.toSecond()
	endReporting(t, two.first, standby)

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "it leads"))
	require.Equal(t, int64(2), epochOf(t, two.second))
}

// soon lets a paused leader try again at once, without the test's word.
func soon(options *leadership.Options) {
	options.Wait = func(ctx context.Context, _ int) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
			return nil
		}
	}
}

// Without standbys nothing follows the database to another instance, and no session is refused for
// being on one (B81).
func TestWithoutStandbysASessionOnAnotherInstanceIsAdmitted(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	two.relay.toSecond()
	leader := lead(t, newCandidate(t, two.relay.url, two.installation, ""), nil)
	var epoch int64
	var process *string
	require.NoError(t, two.second.QueryRow(t.Context(), "SELECT epoch, process FROM leadership").Scan(&epoch, &process))
	_, err := two.first.Exec(t.Context(), "UPDATE leadership SET epoch = $1, process = $2", epoch, process)
	require.NoError(t, err)

	two.relay.toFirst()
	_, err = newPool(t, leader.candidate).Exec(t.Context(), "SELECT 1")
	require.NoError(t, err)
	listener, err := leader.Listener(newPool(t, leader.candidate))(t.Context())

	require.NoError(t, err)
	require.NoError(t, listener.Close(t.Context()))
}

// A lock session a pause would keep, given up for another instance while the server still paused,
// is closed there and then, before any attempt to resume.
func TestALockSessionGivenUpDuringAPauseIsNotKept(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	leader := newStandby(t, two.relay.url, two.installation, still())
	require.NoError(t, leader.Acquire(t.Context()))
	two.replicate(t)
	pausing, paused := make(chan struct{}), make(chan struct{})
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		ended <- leader.Run(ctx, leadership.Hooks{Pause: func() {
			close(pausing)
			<-paused
		}})
	}()
	t.Cleanup(func() {
		stop()
		require.NoError(t, testapplication.Receive(t, ended, leaderEvent, "the leader's end"))
		leader.Close()
	})
	awaitState(t, leader, leadership.StateLeading)
	connection, err := newPool(t, leader).Acquire(t.Context())
	require.NoError(t, err)
	lost := connection.Conn()
	connection.Release()

	leader.Lost(lost)
	testapplication.Receive(t, pausing, leaderEvent, "the pause")
	two.relay.toSecond()
	endReporting(t, two.first, leader)
	require.Eventually(t, func() bool { return len(leader.events.Matching("name", "leadership.instance")) == 1 },
		leaderEvent, 10*time.Millisecond, "given up during the pause")
	close(paused)

	require.Eventually(t, func() bool { return lockSessionOf(t, two.first, leader) == 0 },
		leaderEvent, 10*time.Millisecond, "the lock session is closed, not kept")
	require.Empty(t, leader.events.Matching("name", "leadership.resume"), "before any attempt")
}
