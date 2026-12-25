package leadership

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/govengers/livewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// ErrNotLeading is what a session, a statement or a request gets while this server does not
// lead: on standby, or paused without its database.
var ErrNotLeading = errors.New("the server does not lead its installation now: it waits for its database")

// ConfigurePool makes configuration's sessions this process's (B81): named by the
// application_name of the installation and the process; opened only while admitted, refused
// before the dial, so a pause creates no backend the drain would find (a pause discards the pool on
// the client's side: no new session, and no session taken from the pool, so no new statement starts
// on it); fenced on their socket: a session sends nothing once the admission it opened in was
// withdrawn, so a transaction borrowed before a withdrawal cannot commit after it, whatever
// context it runs on (livewire detaches its writes from the request's); closed a while after that
// withdrawal (closeSocketsLocked), so nothing waits for its answer for ever; and watched: a
// statement whose current session broke under it pauses the server like the loss of the lock
// session.
// Every connection made from a copy of the configuration's ConnConfig, the change feeds' among
// them, carries the name, the admission and the fence.
func (l *Leader) ConfigurePool(configuration *pgxpool.Config) {
	database.SetParameter(configuration.ConnConfig, "application_name", l.name)
	dial := configuration.ConnConfig.DialFunc
	configuration.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		generation := l.live.Load()
		if generation == 0 {
			return nil, ErrNotLeading
		}
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return l.fenced(connection, generation), nil
	}
	configuration.AfterConnect = l.register
	configuration.BeforeClose = l.forget
	configuration.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		if !l.isAdmitted() {
			return false, ErrNotLeading // destroyed: a session of before the pause is never used again
		}
		return true, nil
	}
}

// fencedConnection is a session's socket that sends only while the admission it was dialled in
// lasts (B81). A write refused sends no byte, so pgx knows the statement was never sent: a commit
// refused this way rolled back, its outcome is known.
type fencedConnection struct {
	net.Conn
	leader     *Leader
	generation uint64
}

func (c *fencedConnection) Write(data []byte) (int, error) {
	if c.leader.live.Load() != c.generation && !bytes.Equal(data, terminate) {
		return 0, ErrNotLeading
	}
	return c.Conn.Write(data)
}

// terminate is the protocol's Terminate message, the one a session's close sends: it writes
// nothing and lets the backend end at once, as before the withdrawal.
var terminate = []byte{'X', 0, 0, 0, 4}

func (l *Leader) isAdmitted() bool {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.admitted
}

// admissionTimeout bounds the read a new session is admitted by.
const admissionTimeout = 2 * time.Second

// register admits a pool's new session (judge) and notes the generation it opened in.
func (l *Leader) register(ctx context.Context, connection *pgx.Conn) error {
	return l.judge(ctx, connection, func(generation uint64) { l.sessions[connection] = generation })
}

// judge admits a new session made from the pool's configuration only if the database's epoch is
// still this process's (B161), the session is as the leadership needs it (admits), and, with
// standbys, it is on the instance of the database that was drained (B160): a read on another one, which lives on and
// commits nothing, would be of old rows. A process that stood still while another one led has
// noticed no loss yet; its session, already named, is either listed by the other's drain or reads
// the raised epoch here, since the raise is committed before the drain. admitted is called with
// the generation the session opened in, under the leader's mutex. A refusal pauses nothing: the
// session may be the one that went astray.
func (l *Leader) judge(ctx context.Context, connection *pgx.Conn, admitted func(generation uint64)) error {
	// pgx connects on a context no caller ends: without a bound of its own a read that waits
	// would hold the pool's slot for ever. pgx closes the connection when it expires.
	bounded, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	epoch, settings, err := l.options.Repository.Admission(bounded, connection)
	if err != nil {
		return err
	}
	if err := l.admits(settings, l.name); err != nil {
		return err
	}
	if own := l.Epoch(); epoch != own {
		return fmt.Errorf("another process led since this one, the epoch is %d and this one's %d: %w", epoch, own, ErrNotLeading)
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if !l.admitted {
		return ErrNotLeading
	}
	// without standbys nothing follows another instance: the lost lock session pauses the server
	if l.options.Standbys && !settings.Instance.Equal(l.instance) {
		return fmt.Errorf("the session is on another instance of the database than the drained one: %w", ErrNotLeading)
	}
	admitted(l.generation)
	return nil
}

// Listener connects a session of its own for a change feed, outside pool and made from its
// configuration: admitted like the pool's sessions.
func (l *Leader) Listener(pool *pgxpool.Pool) func(ctx context.Context) (*pgx.Conn, error) {
	return func(ctx context.Context) (*pgx.Conn, error) {
		connection, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
		if err != nil {
			return nil, err
		}
		if err := l.judge(ctx, connection, func(uint64) {}); err != nil {
			return nil, errors.Join(err, connection.Close(ctx))
		}
		return connection, nil
	}
}

func (l *Leader) forget(connection *pgx.Conn) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.sessions, connection)
}

// Lost is the pool's report of a statement whose session broke under it (database.PoolConfig):
// a session of the current generation pauses the server; one of before the last loss was ended by
// the drain or by the loss itself.
func (l *Leader) Lost(connection *pgx.Conn) {
	l.mutex.Lock()
	generation, known := l.sessions[connection]
	current := known && generation == l.generation
	l.mutex.Unlock()
	if current {
		l.lose(causeStatement, nil)
	}
}

// Unsettled is the pool's report of a commit whose outcome is unknown (database.PoolConfig): it
// was sent, then it failed by a timeout, a cancel or a lost connection, so it may still commit.
// A session of the current generation pauses the server, and the drain of the resume ends the
// session: once Await returns, the record holds the commit's outcome, and only then may anything
// read it back. A session of an older generation was ended by the drain or the loss already. A
// stopping server keeps its leadership while it drains (B81, LAY-003) and pauses for no such
// commit: the next start's drain settles it.
func (l *Leader) Unsettled(connection *pgx.Conn, err error) {
	if l.stopping() {
		// A commit the stop cut (a job's own transaction): the next start's drain settles it,
		// and nothing of this process reads it back.
		return
	}
	l.mutex.Lock()
	generation, known := l.sessions[connection]
	current := known && l.admitted && generation == l.generation
	l.mutex.Unlock()
	if current {
		l.lose(causeUnsettled, err)
	}
}

// fence is a context that ends with the generation it began in.
type fence struct {
	cancel context.CancelCauseFunc
}

// Fence bounds one unit of database work by the leadership (B81): the returned context ends with
// ErrNotLeading at the next loss, so a statement of it in flight is cancelled (pgx sends the
// cancel request; what that misses, the drain ends) and none of it starts after the loss. It is
// ended at once when no session is admitted. generation names the admission it began in. Call
// release when the work is done.
func (l *Leader) Fence(ctx context.Context) (fenced context.Context, release context.CancelFunc, generation uint64) {
	fencedContext, cancel := context.WithCancelCause(ctx)
	held := &fence{cancel: cancel}
	l.mutex.Lock()
	generation = l.generation
	if !l.admitted {
		l.mutex.Unlock()
		cancel(ErrNotLeading)
		return fencedContext, func() {}, generation
	}
	l.fences[held] = struct{}{}
	l.mutex.Unlock()
	return fencedContext, func() {
		l.mutex.Lock()
		delete(l.fences, held)
		l.mutex.Unlock()
		cancel(nil)
	}, generation
}

// FenceContext is Fence without the generation: the router's requests, the socket's units, the
// jobs, the services' writes.
func (l *Leader) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	fenced, release, _ := l.Fence(ctx)
	return fenced, release
}

// State answers the current state and a channel closed at its next change.
func (l *Leader) State() (State, <-chan struct{}) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.state, l.changed
}

// Await waits until the server leads, or answers ctx's error: an ended ctx first, also while the
// server leads.
func (l *Leader) Await(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		state, changed := l.State()
		if state == StateLeading {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// Period names the leading period that stands now, from one admission to the next withdrawal; 0
// for none.
func (l *Leader) Period() uint64 { return l.live.Load() }

// Available answers ErrNotLeading unless the server leads.
func (l *Leader) Available() error {
	if state, _ := l.State(); state != StateLeading {
		return ErrNotLeading
	}
	return nil
}

// Ready is readiness's check: a server that does not lead is not ready, with its state as the
// reason (B81: a standby or paused server answers /api/ready with 503, its liveness stays).
func (l *Leader) Ready(context.Context) error {
	if state, _ := l.State(); state != StateLeading {
		return fmt.Errorf("%s: %w", state, ErrNotLeading)
	}
	return nil
}

// WhileLeading runs work while the server leads: it starts work when the server leads, ends its
// context when the server stops leading and starts it again when the server leads again, until
// ctx ends (nil) or work returns on its own (its error).
func (l *Leader) WhileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	for {
		// An ended ctx would make every fenced context an ended one, and the loop would spin:
		// Await answers its error first.
		if err := l.Await(ctx); err != nil {
			return nil //nolint:nilerr // ctx ended: the server stops
		}
		leading, release, isLeading := l.leadingContext(ctx)
		if !isLeading {
			continue // paused again between the wait and here
		}
		err := work(leading)
		paused := leading.Err() != nil
		release()
		switch {
		case ctx.Err() != nil:
			return nil //nolint:nilerr // ctx ended: the server stops, whatever work answered
		case !paused:
			return err // work ended on its own
		}
	}
}

// leadingContext is a fenced child of ctx; isLeading is false, and nothing is made, when the
// server does not lead now.
func (l *Leader) leadingContext(ctx context.Context) (context.Context, context.CancelFunc, bool) {
	if state, _ := l.State(); state != StateLeading {
		return nil, nil, false
	}
	fenced, release := l.FenceContext(ctx)
	if fenced.Err() != nil {
		release()
		return nil, nil, false
	}
	return fenced, release, true
}

// Feed is a change feed that listens only while the server leads (B1, B81): a pause ends its
// connection, which the gate would refuse anyway, and the resume listens again at once and
// resynchronises, instead of a reconnect waiting out its backoff.
func (l *Leader) Feed(feed livewire.ChangeFeed) livewire.ChangeFeed {
	return leadingFeed{leader: l, feed: feed}
}

type leadingFeed struct {
	leader *Leader
	feed   livewire.ChangeFeed
}

// Run implements livewire.ChangeFeed: it answers ctx's error when ctx ends.
func (f leadingFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	err := f.leader.WhileLeading(ctx, func(leading context.Context) error {
		return f.feed.Run(leading, onChange, onResync)
	})
	if err != nil {
		return err
	}
	return ctx.Err()
}

// ErrSessionSettings is a session whose settings would let a commit escape the leadership.
var ErrSessionSettings = errors.New("the database session is not set as the leadership needs it")

// admits judges what is effective in a session, whatever was configured: a role, a database or a
// login trigger may set it otherwise. The drain finds a session by its name alone, and a commit
// that waits for no second instance is lost by a failover without a warning.
func (l *Leader) admits(settings repository.SessionSettings, name string) error {
	if err := database.RefuseQuiet(settings.ClientMinMessages); err != nil {
		return err
	}
	if settings.ApplicationName != name {
		return fmt.Errorf("application_name is %s, not %s: %w", settings.ApplicationName, name, ErrSessionSettings)
	}
	if l.options.Standbys {
		return replicated(settings)
	}
	return nil
}

// admitsOwn judges a session of the leader's own, its lock or a report session: with standbys the
// database also ends one that stands still in a transaction, so it holds no lock of the row for long.
func (l *Leader) admitsOwn(settings repository.SessionSettings, name string) error {
	if err := l.admits(settings, name); err != nil {
		return err
	}
	if l.options.Standbys && settings.IdleInTransaction != idleInTransaction {
		return fmt.Errorf("idle_in_transaction_session_timeout is %s, not %s: %w", settings.IdleInTransaction, idleInTransaction, ErrSessionSettings)
	}
	return nil
}

// replicated refuses a session whose commits do not wait for a second instance.
func replicated(settings repository.SessionSettings) error {
	if level := settings.SynchronousCommit; level != "on" && level != "remote_apply" {
		return fmt.Errorf("synchronous_commit is %s, with standbys it must be on or remote_apply: %w", level, ErrSessionSettings)
	}
	return nil
}
