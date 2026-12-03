// Package leadership makes one server process the leader of an installation's database (design
// B81): a session advisory lock on a connection of its own, the leadership row with the
// installation id and the epoch, the drain of every other session of the installation before the
// pool opens, and the pause while the database is lost, which ends in a resume with the same
// drain, or in a fail-stop when another process raised the epoch meanwhile.
package leadership

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/repository"
)

// LockKey is the leader's advisory lock, one fixed key per database: "builder" in ASCII.
const LockKey int64 = 0x6275696c646572

// terminateTimeout bounds the wait of one pg_terminate_backend call for its backend's end (B81).
const terminateTimeout = 5 * time.Second

// sessionPrefix begins the application_name of every session of a server:
// builder:<installation id, 32 hex digits>:<process id, 16 hex digits>, 57 bytes, within the 63
// PostgreSQL keeps.
const sessionPrefix = "builder:"

// The backoff between two attempts to resume, while the database is away.
const (
	resumeFirst = time.Second
	resumeCap   = 15 * time.Second
	// resumeAttemptTimeout bounds one attempt to resume: the lock waits for the former lock
	// session, which the database ends within about 20 s of its loss, then the drain.
	resumeAttemptTimeout = 2 * time.Minute
)

// State is where a server stands in its installation's leadership.
type State string

// The states, the closed label set of the state gauge.
const (
	// StateStandby is a server that does not lead yet: it waits for the data directory's lock or
	// the database's, migrates, drains.
	StateStandby State = "standby"
	// StateLeading is the leader: it dispatches and writes.
	StateLeading State = "leading"
	// StatePaused is a leader that lost the database: it dispatches nothing and writes nothing,
	// and keeps its sockets and running sandboxes until the database is back.
	StatePaused State = "paused"
)

var states = []State{StateStandby, StateLeading, StatePaused}

// The ends of a leadership that stop the server.
var (
	// ErrDeposed is a paused leader that found the epoch raised on its return: another process
	// led meanwhile, so this one exits without a write (fail-stop, B81).
	ErrDeposed = errors.New("another server raised the epoch while this one was paused")
	// ErrForeignInstallation is a database whose leadership row names another installation.
	ErrForeignInstallation = errors.New("the database belongs to another installation")
	// ErrUndrained is a drain that left a session of the installation.
	ErrUndrained = errors.New("a session of the installation did not end")
)

// Hooks are what the server pauses and resumes with the leadership: Pause runs once the pause
// began (no new session is admitted any more) and must not block; Resume runs after the drain,
// with new sessions admitted, and reconciles from the record before the server leads again. A
// Resume that fails keeps the server paused and is tried again.
type Hooks struct {
	Pause  func()
	Resume func(ctx context.Context) error
}

// Options configure a Leader. DatabaseURL, a non-nil Installation, Migrate, Repository, Emitter
// and Registerer are required. Process is the process id of the sessions' names, 16 hex digits,
// drawn at random when empty. Wait waits before the attempt-th attempt to resume; nil waits an
// exponential backoff with jitter, from one second up to 15 s.
type Options struct {
	DatabaseURL  string
	Installation uuid.UUID
	Process      string
	Migrate      func(ctx context.Context, database *sql.DB) error
	Repository   *repository.LeadershipRepository
	Emitter      wideevent.Emitter
	Registerer   prometheus.Registerer
	Namespace    string
	Wait         func(ctx context.Context, attempt int) error
}

// Leader is a server's side of the leadership of its installation: Acquire makes it the
// leader, Run keeps it, PoolConfig names and admits the sessions of its pool, Await and
// WhileLeading let the rest of the server follow its state.
type Leader struct {
	options       Options
	name          string // the application_name of every session of this process
	prefix        string // the application_name prefix of every session of the installation
	configuration *pgx.ConnConfig
	metrics       metrics

	mutex      sync.Mutex
	state      State
	epoch      int64
	generation uint64        // raised at every pause: sessions of an older one are the pre-pause ones
	changed    chan struct{} // closed and replaced at every change of state
	session    *lockSession
	lost       chan struct{}        // a statement found a current session gone; Run pauses
	sessions   map[*pgx.Conn]uint64 // the pool's sessions and the generation each was admitted in
	admitted   bool                 // new sessions may open: leading, or resuming after the drain
	// whileLeading end the contexts of WhileLeading's work when the server stops leading.
	whileLeading []context.CancelFunc
}

// New checks the options and draws the process id; it connects nothing.
func New(options *Options) (*Leader, error) {
	if options == nil || options.DatabaseURL == "" || options.Installation == uuid.Nil || options.Migrate == nil ||
		options.Repository == nil || options.Emitter == nil || options.Registerer == nil {
		return nil, errors.New("leadership: DatabaseURL, Installation, Migrate, Repository, Emitter and Registerer are required")
	}
	resolved := *options
	if resolved.Process == "" {
		var drawn [8]byte
		_, _ = rand.Read(drawn[:]) // crypto/rand.Read never fails
		resolved.Process = hex.EncodeToString(drawn[:])
	}
	if decoded, err := hex.DecodeString(resolved.Process); err != nil || len(decoded) != 8 {
		return nil, errors.New("leadership: Process must be 16 hex digits")
	}
	if resolved.Wait == nil {
		resolved.Wait = backoff
	}
	prefix := SessionPrefix(resolved.Installation)
	name := prefix + resolved.Process
	configuration, err := lockConfiguration(resolved.DatabaseURL, name)
	if err != nil {
		return nil, fmt.Errorf("leadership: %w", err)
	}
	leader := &Leader{
		options: resolved, name: name, prefix: prefix, configuration: configuration,
		state: StateStandby, changed: make(chan struct{}), lost: make(chan struct{}, 1), sessions: map[*pgx.Conn]uint64{},
	}
	if leader.metrics, err = newMetrics(resolved.Registerer, resolved.Namespace, leader); err != nil {
		return nil, err
	}
	return leader, nil
}

// SessionPrefix is the application_name prefix of every session of an installation.
func SessionPrefix(installation uuid.UUID) string {
	return sessionPrefix + hex.EncodeToString(installation[:]) + ":"
}

// ApplicationName is the application_name of this process's sessions.
func (l *Leader) ApplicationName() string { return l.name }

// Epoch is the epoch this process acquired, 0 before Acquire.
func (l *Leader) Epoch() int64 {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.epoch
}

// Acquire makes this process the leader, or fails the start (a unit of work with its own wide
// event): it takes the lock on its own connection, waiting for a former leader's session to end
// until ctx ends; refuses a database of another installation before it changes anything;
// migrates on the lock session; writes the row if there is none and raises the epoch; and drains
// every other session of the installation. Only then are the pool's sessions admitted.
func (l *Leader) Acquire(ctx context.Context) error {
	we := wideevent.Begin(l.options.Emitter, "leadership.acquire")
	defer we.Emit()
	we.String("leadership.session", l.name)
	ctx = wideevent.NewContext(ctx, we)
	session, err := l.acquire(ctx)
	if err != nil {
		we.Failure(err)
		return err
	}
	l.mutex.Lock()
	l.session = session
	l.mutex.Unlock()
	l.become(StateLeading)
	we.Int("leadership.epoch", int(l.Epoch())).Success()
	return nil
}

func (l *Leader) acquire(ctx context.Context) (*lockSession, error) {
	session, err := l.lock(ctx)
	if err != nil {
		return nil, err
	}
	epoch, err := l.claim(ctx, session)
	if err == nil {
		err = l.drain(ctx, session)
	}
	if err != nil {
		return nil, errors.Join(err, session.close())
	}
	l.mutex.Lock()
	l.epoch = epoch
	l.mutex.Unlock()
	return session, nil
}

// lock opens the lock session and takes the lock on it, then refuses a database whose row names
// another installation.
func (l *Leader) lock(ctx context.Context) (*lockSession, error) {
	session, err := openLockSession(ctx, l.configuration)
	if err != nil {
		return nil, err
	}
	err = session.run(ctx, func(connection *pgx.Conn) error {
		if err := l.options.Repository.Lock(ctx, connection, LockKey); err != nil {
			return err
		}
		owner, _, err := l.options.Repository.Owner(ctx, connection)
		switch {
		case errors.Is(err, repository.ErrNoLeadership):
			return nil
		case err != nil:
			return err
		case owner != l.options.Installation:
			return foreign(owner)
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(err, session.close())
	}
	return session, nil
}

func foreign(owner uuid.UUID) error {
	return fmt.Errorf("the database belongs to installation %s: %w", owner, ErrForeignInstallation)
}

// claim migrates on the lock session, then writes the row and raises the epoch.
func (l *Leader) claim(ctx context.Context, session *lockSession) (int64, error) {
	if err := l.options.Migrate(ctx, session.database); err != nil {
		return 0, err
	}
	var epoch int64
	err := session.run(ctx, func(connection *pgx.Conn) error {
		var err error
		epoch, err = l.options.Repository.Raise(ctx, connection, l.options.Installation)
		if errors.Is(err, repository.ErrForeignLeadership) {
			// a row written between the check and the migration: read whose it is
			owner, _, ownerError := l.options.Repository.Owner(ctx, connection)
			return errors.Join(foreign(owner), ownerError)
		}
		return err
	})
	return epoch, err
}

// drain ends every session of the installation but the lock session and checks once that none
// remains (B81). It runs before the pool exists, or while the pool admits no session (a resume),
// so the sessions it ends are a former process's and this process's pre-pause ones: a statement
// in flight on one of them has committed or never will once it returns.
func (l *Leader) drain(ctx context.Context, session *lockSession) error {
	we := wideevent.FromContext(ctx)
	return session.run(ctx, func(connection *pgx.Conn) error {
		found, err := l.options.Repository.Drain(ctx, connection, l.prefix, terminateTimeout)
		l.metrics.drained.Add(float64(found.Ended))
		we.Int("leadership.drain_ended", found.Ended).Int("leadership.drain_unended", found.Unended).Int("leadership.drain_left", int(found.Survived))
		if err != nil {
			return err
		}
		if found.Unended > 0 || found.Survived > 0 {
			return fmt.Errorf("%d sessions did not end within %s and %d remain: %w", found.Unended, terminateTimeout, found.Survived, ErrUndrained)
		}
		return nil
	})
}

// Run keeps the leadership until ctx ends (nil) or a resume finds the epoch raised (ErrDeposed),
// or the row of another installation. A lost lock session, or a statement of a current session
// that found its connection gone (Lost), pauses the server: hooks.Pause runs and the resume is
// tried with backoff; each attempt takes the lock on a fresh connection, checks the epoch,
// drains and runs hooks.Resume. Acquire must have succeeded.
func (l *Leader) Run(ctx context.Context, hooks Hooks) error {
	defer l.closeSession()
	for {
		cause := l.watch(ctx)
		if ctx.Err() != nil {
			return nil
		}
		l.pause(cause, hooks)
		if err := l.resumeWithBackoff(ctx, hooks); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// The causes of a pause, the closed label set of the pause counter.
const (
	causeLockSession = "lock_session"
	causeStatement   = "statement"
)

// watch waits until the lock session breaks or a current session was lost, and answers the cause.
func (l *Leader) watch(ctx context.Context) string {
	l.mutex.Lock()
	session := l.session
	l.mutex.Unlock()
	watching, stop := context.WithCancel(ctx)
	defer stop()
	ended := make(chan waited, 1)
	go func() { ended <- waited{err: recovering(func() error { return session.wait(watching) })} }()
	select {
	case result := <-ended:
		l.recordLoss(causeLockSession, result.err)
		return causeLockSession
	case <-l.lost:
		stop()
		<-ended // the wait ends with its cancel
		l.recordLoss(causeStatement, nil)
		return causeStatement
	case <-ctx.Done():
		<-ended // the wait ends with the server
		return ""
	}
}

// waited is how the lock session's wait ended.
type waited struct{ err error }

func (l *Leader) recordLoss(cause string, err error) {
	we := wideevent.Begin(l.options.Emitter, "leadership.lost")
	defer we.Emit()
	we.String("leadership.cause", cause).Int("leadership.epoch", int(l.Epoch())).Bool("degraded", true)
	if err != nil {
		we.Err("leadership.error", err)
	}
	we.Success()
}

// pause stops admitting sessions, discards the lock session and pauses the hooks.
func (l *Leader) pause(cause string, hooks Hooks) {
	l.metrics.pauses.WithLabelValues(cause).Inc()
	l.withdraw()
	l.become(StatePaused)
	if hooks.Pause != nil {
		hooks.Pause()
	}
	l.closeSession()
}

func (l *Leader) closeSession() {
	l.mutex.Lock()
	session := l.session
	l.session = nil
	l.mutex.Unlock()
	if session != nil {
		_ = session.close() // the session is lost already or the server stops; the database ends it either way
	}
}

// resumeWithBackoff tries to resume until it succeeds, ctx ends or the leadership is gone.
func (l *Leader) resumeWithBackoff(ctx context.Context, hooks Hooks) error {
	for attempt := 1; ; attempt++ {
		if err := l.options.Wait(ctx, attempt); err != nil {
			return err
		}
		err := l.resume(ctx, hooks, attempt)
		if err == nil || errors.Is(err, ErrDeposed) || errors.Is(err, ErrForeignInstallation) {
			return err
		}
	}
}

// resume is one attempt to lead again after a pause (a unit of work with its own wide event).
func (l *Leader) resume(ctx context.Context, hooks Hooks, attempt int) error {
	we := wideevent.Begin(l.options.Emitter, "leadership.resume")
	defer we.Emit()
	we.Int("leadership.attempt", attempt).Int("leadership.epoch", int(l.Epoch()))
	attemptContext, cancel := context.WithTimeout(wideevent.NewContext(ctx, we), resumeAttemptTimeout)
	defer cancel()
	session, err := l.lock(attemptContext)
	if err == nil {
		err = l.checkEpoch(attemptContext, session)
		if err == nil {
			err = l.drain(attemptContext, session)
		}
		if err != nil {
			err = errors.Join(err, session.close())
		}
	}
	if err == nil {
		l.mutex.Lock()
		l.session = session
		l.mutex.Unlock()
		l.admit()
		if hooks.Resume != nil {
			err = hooks.Resume(attemptContext)
		}
		if err != nil {
			l.withdraw()
			l.closeSession()
		}
	}
	if err != nil {
		if errors.Is(err, ErrDeposed) || errors.Is(err, ErrForeignInstallation) {
			we.Failure(err)
			return err
		}
		we.Err("leadership.error", err).Bool("degraded", true).Success() // still paused; the next attempt follows
		return err
	}
	l.become(StateLeading)
	we.Success()
	return nil
}

// checkEpoch goes on only if the row still holds this process's epoch (B81).
func (l *Leader) checkEpoch(ctx context.Context, session *lockSession) error {
	return session.run(ctx, func(connection *pgx.Conn) error {
		owner, epoch, err := l.options.Repository.Owner(ctx, connection)
		if err != nil {
			return err
		}
		if owner != l.options.Installation {
			return foreign(owner)
		}
		if mine := l.Epoch(); epoch != mine {
			return fmt.Errorf("the epoch is %d, this server acquired %d: %w", epoch, mine, ErrDeposed)
		}
		return nil
	})
}

// withdraw admits no new session and makes every open one a pre-pause session, whose losses
// pause nothing any more: the drain of the resume ends them.
func (l *Leader) withdraw() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.generation++
	l.admitted = false
}

// admit lets the pool's sessions in again, while the state is still paused: the hooks' Resume
// reconciles on them before the server leads.
func (l *Leader) admit() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.admitted = true
}

// become changes the state and wakes whoever awaits a change.
func (l *Leader) become(state State) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.state == state {
		return
	}
	l.state = state
	l.admitted = state == StateLeading
	if state != StateLeading {
		for _, stop := range l.whileLeading {
			stop()
		}
		l.whileLeading = nil
	}
	l.metrics.setState(state)
	close(l.changed)
	l.changed = make(chan struct{})
}

// backoff waits before the attempt-th attempt to resume: exponential with jitter, capped.
func backoff(ctx context.Context, attempt int) error {
	delay := min(resumeFirst<<min(attempt-1, 8), resumeCap)
	delay += mathrand.N(delay/5 + 1) //nolint:gosec // G404: jitter needs no cryptographic randomness
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// recovering turns a panic in work into an error (CON-001).
func recovering(work func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panic: %v\n%s", recovered, debug.Stack())
		}
	}()
	return work()
}
