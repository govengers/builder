//go:build e2e

package e2e

import (
	"context"
	"errors"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// databaseLink is one server's way to the database, which a test cuts, slows or takes down.
type databaseLink struct {
	url   string // what the server is given
	proxy *cutProxy
	slow  atomic.Int64 // how long each of the database's answers is held, a time.Duration
	down  atomic.Bool  // no connection is accepted
}

func newDatabaseLink(t *testing.T, database string) *databaseLink {
	t.Helper()
	direct, err := url.Parse(database)
	require.NoError(t, err)
	// The suite's cluster listens on a socket: the server reaches it over TCP through the proxy.
	parameters := direct.Query()
	socket := filepath.Join(parameters.Get("host"), ".s.PGSQL."+parameters.Get("port"))
	link := &databaseLink{}
	link.proxy = newCutProxyTo(t, func(ctx context.Context) (net.Conn, error) {
		if link.down.Load() {
			return nil, errors.New("the database is down")
		}
		connection, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
		return &slowConnection{Conn: connection, delay: &link.slow}, err
	})
	parameters.Del("host")
	parameters.Del("port")
	through := *direct
	through.Host, through.RawQuery = link.proxy.address, parameters.Encode()
	link.url = through.String()
	return link
}

// drop closes every connection there is, as a database that stops does.
func (l *databaseLink) drop() {
	l.proxy.mutex.Lock()
	defer l.proxy.mutex.Unlock()
	for _, connection := range l.proxy.open {
		_ = connection.Close() // some ended already
	}
	l.proxy.open = nil
	l.proxy.drops++ // a dial under way opens nothing either
}

// stop takes the database down.
func (l *databaseLink) stop() {
	l.down.Store(true)
	l.drop()
}

// heal ends a cut: the connections that lost bytes are closed, new ones pass.
func (l *databaseLink) heal() {
	l.drop()
	l.proxy.cut.Store(false)
}

// slowConnection holds back what the database answers.
type slowConnection struct {
	net.Conn
	delay *atomic.Int64
}

func (c *slowConnection) Read(buffer []byte) (int, error) {
	read, err := c.Conn.Read(buffer)
	time.Sleep(time.Duration(c.delay.Load()))
	return read, err
}

// The leader alone is cut off from the database while the agent runs a command (plan 2.5,
// timeline a): the standby ends it and leads, the command goes on, the log is whole, and the
// former leader exits once it reaches the database again, having written nothing.
func TestTakeoverOfALeaderCutOffItsDatabase(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	waiting := newBacklog(t)
	var cut *databaseLink
	installed := startInstallationOn(t, func(database string) (string, string) {
		cut = newDatabaseLink(t, database)
		return cut.url, database
	}, append(waiting.recipes(), command.recipe("count"), recipe("green", 60, "true"), recipe("done", 60, "echo", "done"))...)
	former, epoch := leading(t, installed.leader)
	done := installed.finish(t)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)
	waiting.fill(t, installed)

	before := filesOf(t, installed.leader.data)
	done.requireHeld(t, before)
	fault := time.Now()
	cut.proxy.cut.Store(true)
	// A standby waits 30 s on a leader that stands still (B162); the database keeps the cut
	// leader's sessions as if it stood.
	pause := awaitPause(t, installed.leader)
	t.Logf("the cut leader paused after %s", pause.Sub(fault).Round(100*time.Millisecond))
	require.LessOrEqual(t, pause.Sub(fault), cutPause, "the cut leader pauses")
	raised, _ := installed.requireTakeover(t, fault, cutTakeover, epoch)
	installed.requireLetGo(t, fault, pause)
	installed.agent.requireBack(t, comeback{"the agent", fault, fault, cutBack, installed.standby, raised})
	installed.callers.requireBack(t, comeback{"the follower", fault, fault, cutBack, installed.standby, 0})
	cut.heal()
	requireDeposed(t, installed.leader)
	copies := requireUnchanged(t, before, installed.leader.data, fault, run, waiting.running)
	copied := copies[0]
	waiting.copied = copies[1]
	command.release(t)
	waiting.release(t)
	log := installed.requireSound(t, run, command, followed)
	require.True(t, strings.HasPrefix(log, copied), "the former leader's copy of the log:\n%s", copied)
	installed.requireNoWriteAfter(t, former, raised)
	waiting.requireRun(t, installed)
}

// awaitReady waits until a server that paused is ready again and answers when it was seen.
func awaitReady(t *testing.T, server *builder) time.Time {
	t.Helper()
	require.Eventually(t, func() bool { return ready(server) }, takeover, 100*time.Millisecond, "the same server leads again")
	return time.Now()
}

// awaitPause waits for the leader's event of the leadership it lost, with which its pause
// begins, and answers when that began by the server's own clock, the host's: when the event is
// read says nothing of it on a busy host.
func awaitPause(t *testing.T, server *builder) time.Time {
	t.Helper()
	event := server.events.await(t, takeover, func(event map[string]any) bool { return event["name"] == "leadership.lost" })
	leadership, _ := event["leadership"].(map[string]any)
	stamp, _ := leadership["lost_at"].(string)
	began, err := time.Parse(time.RFC3339Nano, stamp)
	require.NoError(t, err, "when the pause began: %v", event)
	return began
}

// awaitResume waits for the event of a leader that leads again after its pause and answers when
// it was read.
func awaitResume(t *testing.T, server *builder) time.Time {
	t.Helper()
	resumed := func(event map[string]any) bool {
		leadership, _ := event["leadership"].(map[string]any)
		_, failed := leadership["error"]
		return event["name"] == "leadership.resume" && !failed
	}
	server.events.await(t, takeover, resumed)
	return server.events.readAt(t, resumed)
}

// epochOf is the database's epoch.
func epochOf(t *testing.T, database string) (epoch int64) {
	t.Helper()
	require.NoError(t, connect(t, database).QueryRow(t.Context(), "SELECT epoch FROM leadership").Scan(&epoch))
	return epoch
}

// requireLetGo fails unless the paused leader let the agent and the follower go after its pause
// began, not before letGo and not after letGoBy.
func (i *installation) requireLetGo(t *testing.T, fault, pause time.Time) {
	t.Helper()
	for what, watched := range map[string]*tap{"the agent's socket": i.agent, "the follower's stream": i.callers} {
		ended := watched.requireLost(t, what, fault, pause.Sub(fault)+letGoBy)
		require.GreaterOrEqual(t, ended.Sub(pause), letGo-clockStep, "%s is kept that long", what)
	}
}

// The database is gone for a few seconds and comes back, for both servers (timeline f): the same
// server leads again under the same epoch, the followers' connections stay and the run goes on.
// The agent is told to join anew, as after a takeover (B162).
func TestTakeoverNotOnARestartOfTheDatabase(t *testing.T) {
	t.Parallel()
	installed, link, command := startOnOneLink(t)
	_, epoch := leading(t, installed.leader)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)

	fault := time.Now()
	link.stop()
	time.Sleep(5 * time.Second)
	link.down.Store(false)
	readied := awaitReady(t, installed.leader)
	awaitResume(t, installed.leader) // it paused and went on, rather than never noticing
	installed.agent.requireBack(t, comeback{"the agent", fault, readied, agentReturns, installed.leader, epoch})
	installed.callers.requireKept(t, "the follower's stream", fault)
	require.Equal(t, epoch, epochOf(t, installed.database), "no raise")
	command.release(t)
	installed.requireSound(t, run, command, followed)
	require.Nil(t, installed.standby.event("startup.lead"), "the standby never led")
}

// The database is gone for longer than a leader keeps its callers (timeline f): the leader lets
// the agent and the follower go, leads again once the database is back, and both return.
func TestTakeoverNotOnALongOutageOfTheDatabase(t *testing.T) {
	t.Parallel()
	installed, link, command := startOnOneLink(t)
	_, epoch := leading(t, installed.leader)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)

	fault := time.Now()
	link.stop()
	installed.requireLetGo(t, fault, awaitPause(t, installed.leader))
	time.Sleep(time.Until(fault.Add(outage)))
	link.down.Store(false)
	led := awaitResume(t, installed.leader)
	readied := awaitReady(t, installed.leader)
	installed.agent.requireBack(t, comeback{"the agent", fault, readied, agentReturns, installed.leader, epoch})
	installed.callers.requireBack(t, comeback{"the follower", fault, led, followerReturns, installed.leader, 0})
	require.Equal(t, epoch, epochOf(t, installed.database), "no raise")
	command.release(t)
	installed.requireSound(t, run, command, followed)
	require.Nil(t, installed.standby.event("startup.lead"), "the standby never led")
}

const (
	outage = 30 * time.Second
	// how long a paused leader keeps its connections (B162), and by when it has let them go
	letGo   = 20 * time.Second
	letGoBy = 25 * time.Second
	// what two looks at the host's wall clock, in two processes, may differ by beyond the time
	// between them
	clockStep = 50 * time.Millisecond
	// An agent comes back once a server is ready, which is up to a second after it leads again:
	// readiness is cached that long, so the resume's event is too early to count from. From
	// readiness on: a dial under way may have asked just before and takes up to the front's
	// probe to fail, an agent that holds a running run then waits at most 1 s (B85), and the
	// next dial is welcomed within half a second.
	agentReturns = frontProbe + time.Second + 500*time.Millisecond
	// a follower waits at most 5 s between two attempts
	followerReturns = 7 * time.Second
)

// startOnOneLink starts an installation whose servers both reach the database through one link.
func startOnOneLink(t *testing.T) (*installation, *databaseLink, heldCommand) {
	t.Helper()
	command := held(t, 0)
	var link *databaseLink
	installed := startInstallationOn(t, func(database string) (string, string) {
		link = newDatabaseLink(t, database)
		return link.url, link.url
	}, command.recipe("count"), recipe("green", 60, "true"))
	return installed, link, command
}

// The record of the writes orders by commit: a write that commits while the raise is under way
// counts as before it, one that began before the raise and commits after it as late. Of what a
// process writes on its report session only its own row is left out.
func TestTakeoverRecordFollowsTheCommits(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t)
	startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead"}).stop(t)
	recordWrites(t, database)
	const name = "builder:test:own"
	former := connect(t, database+"&application_name="+name)
	write := func(statement string) {
		_, err := former.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	late, err := connect(t, database+"&application_name="+name).Begin(t.Context())
	require.NoError(t, err)
	_, err = late.Exec(t.Context(), "UPDATE api_keys SET name = name")
	require.NoError(t, err)
	raising, err := connect(t, database).Begin(t.Context())
	require.NoError(t, err)
	var raised int64
	require.NoError(t, raising.QueryRow(t.Context(), "UPDATE leadership SET epoch = epoch + 1 RETURNING epoch").Scan(&raised))
	// another table than the late write's, whose rows it holds
	write("INSERT INTO server_processes (process, release, schema_version, state, seen_at) VALUES ('other', '', 0, 'standby', now())")
	require.NoError(t, raising.Commit(t.Context()))
	require.NoError(t, late.Commit(t.Context()))

	before, after := writesOf(t, database, name, raised)
	require.Equal(t, 1, before)
	require.Equal(t, []string{name + " wrote api_keys"}, after)

	execute(t, database, "DELETE FROM e2e_writes")
	report := connect(t, database+"&application_name="+name+":r")
	_, err = report.Exec(t.Context(), "INSERT INTO server_processes (process, release, schema_version, state, seen_at) VALUES ('own', '', 0, 'standby', now())")
	require.NoError(t, err)
	_, after = writesOf(t, database, name, raised)
	require.Empty(t, after, "its own row")
	_, err = report.Exec(t.Context(), "DELETE FROM server_processes WHERE process = 'own'")
	require.NoError(t, err)
	_, err = report.Exec(t.Context(), "UPDATE server_processes SET process = 'own' WHERE process = 'other'")
	require.NoError(t, err)
	_, after = writesOf(t, database, name, raised)
	require.Equal(t, []string{name + ":r wrote server_processes"}, after, "another's row and a removal are writes")
}

// awaitCount waits until the query counts at least wanted.
func awaitCount(t *testing.T, connection *pgx.Conn, wanted int, query string) {
	t.Helper()
	deadline := time.Now().Add(takeover)
	for {
		var count int
		require.NoError(t, connection.QueryRow(t.Context(), query).Scan(&count))
		if count >= wanted {
			return
		}
		require.True(t, time.Now().Before(deadline), "%d, not %d, of %s", count, wanted, query)
		time.Sleep(20 * time.Millisecond)
	}
}
