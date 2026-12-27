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
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// LockKey is the leader's advisory lock, one fixed key per database: "builder" in ASCII.
// cmd/migrate takes it too, so a migration never runs beside a leader's (DAT-005).
const LockKey = repository.LeaderLockKey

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
	// ResumeAttemptTimeout bounds one attempt to resume: the lock waits for the former lock
	// session, which the database ends within 10 s of its loss, then the drain.
	ResumeAttemptTimeout = 2 * time.Minute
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
	// ErrHandedOver is a leader that may not lead any more and left the lock to a healthy
	// standby (B160): this process exits.
	ErrHandedOver = errors.New("this server handed the leadership to a standby")
	// ErrUndrained is a drain that left a session of the installation.
	ErrUndrained = errors.New("a session of the installation did not end")
)

// Hooks are what the server pauses and establishes with the leadership. Pause runs once the
// pause began (no session is admitted, every fenced context ended) and must not block. Establish
// runs after the drain, with sessions admitted, on a context fenced by the leadership and ended
// by the loss of the lock session: the first time it is the start's reconciliation (B66), after a
// pause the resume's (B81). The server leads once it succeeded; a failure pauses it, and the
// attempt is made again.
type Hooks struct {
	Pause     func()
	Establish func(ctx context.Context) error
	// Led, if set, is called each time the server has become the leader: Establish succeeded and
	// Available answers nil, which it does not yet while Establish runs.
	Led func()
	// Withdrawn and Restored, if set, tell of the leadership's own changes: the admission was
	// withdrawn, the server leads. They run under the leader's mutex, so they come in the order
	// of the changes and no hook or lock of the server holds them back: neither may block or call
	// the leader.
	Withdrawn func()
	Restored  func()
}

// Options configure a Leader. DatabaseURL, a non-nil Installation, Migrate, Repository, Emitter
// and Metrics are required. Process is the process id of the sessions' names, 16 hex digits,
// drawn at random when empty. Wait waits before the attempt-th attempt to resume; nil waits an
// exponential backoff with jitter, from one second up to 15 s.
type Options struct {
	// Standbys lets several servers share the database (B160): a standby waits, the leader
	// confirms its leadership, a standby ends one that stands still, and every session must commit
	// to a second instance (synchronous_commit on or remote_apply). Release names this server's
	// build in its row; Timing bounds it all, nil for the defaults.
	Standbys bool
	Release  string
	// Address is host:port where the other servers reach this one, "" when it is not known.
	Address string
	// MayLead, if set, is asked before a server queues for the lock, while it waits and once more
	// with the lock in hand: while it answers false, the server leads nothing and ends nobody.
	MayLead func() bool
	// Checked, if set, wakes a server with standbys that holds the lock to ask MayLead again,
	// whatever else it does: while it answers false, it tries to hand over to a healthy standby.
	// Once it has, the lock is released, Run ends with ErrHandedOver and HandedOver is called: it
	// ends the process soon, whether Run returned or not, and must not block.
	Checked    <-chan struct{}
	HandedOver func()
	// Healthy, if set, is asked at every report of a server with standbys: whether it is one a
	// leader whose own storage fails may hand over to. Unset, it is.
	Healthy func() bool
	// Confirmed, if set, is told the database's time of each confirmation that was committed, and
	// the leading period (Period) it was made in. It is called where the confirming is done: it
	// must not wait for anything.
	Confirmed    func(at time.Time, period uint64)
	Timing       *Timing
	DatabaseURL  string
	Installation uuid.UUID
	Process      string
	Migrate      func(ctx context.Context, database *sql.DB) error
	Repository   *repository.LeadershipRepository
	Emitter      wideevent.Emitter
	Metrics      *Metrics
	Wait         func(ctx context.Context, attempt int) error
}

// Leader is a server's side of the leadership of its installation: Acquire takes it, Run
// establishes and keeps it, Close releases it; ConfigurePool names and admits the sessions of its
// pool, Fence bounds a unit of database work by it, Await and WhileLeading follow its state.
type Leader struct {
	options       Options
	name          string // the application_name of every session of this process
	prefix        string // the application_name prefix of every session of the installation
	lockName      string // the application_name of the lock session
	configuration *pgx.ConnConfig
	metrics       *Metrics

	mutex sync.Mutex
	state State
	epoch int64
	// instance is of the database the lock session was drained on, the one every admitted session
	// is on.
	instance time.Time
	// acquired is when the lock was taken or the server last resumed.
	acquired time.Time
	// hooks are Run's, kept for Withdrawn and Restored.
	hooks      Hooks
	generation uint64                          // raised at every withdrawal: sessions and fences of an older one are the pre-pause ones
	admitted   bool                            // sessions may open and fences hold: from the drain to the next loss
	live       atomic.Uint64                   // the generation while admitted, else 0: what the pool's sockets check before they send
	running    atomic.Pointer[context.Context] // Run's context: once it ended the server drains and stops, and pauses for nothing
	changed    chan struct{}                   // closed and replaced at every change of state
	owner      *ownership                      // the lock session and its watch, while the process holds the lock and leads or establishes
	kept       *lockSession                    // the lock session a pause it did not cause kept, unwatched, for the resume to drain on
	lost       chan string                     // the cause of a loss the next watch takes; one at a time
	sessions   map[*pgx.Conn]uint64
	fences     map[*fence]struct{}
	// sockets are the open sockets of the pool's sessions, for the cut a withdrawal orders.
	sockets map[*fencedConnection]struct{}

	timing   Timing
	reporter *reporter                   // the report session of the confirmations and looks, with standbys
	reports  *reporter                   // the report session of the process's own row
	latest   atomic.Pointer[lockSession] // the lock session opened last
	deposed  atomic.Bool                 // another server leads after this one: a confirmation found it, or Depose
	pace     pace                        // how the database answers the reports
	standing atomic.Int32                // a standing: what the last look learnt of whether this server may lead
	queued   atomic.Bool                 // a lock session is open that asks for the lock
	stopped  chan struct{}               // closed by Close: ends the reports
	ongoing  sync.WaitGroup              // the reports

	// takeover times the steps of the first one, nil once the server led; of Acquire's and Run's
	// goroutine alone.
	takeover *takeover
	// stayed says that the last wish to hand over was refused and told; the guard's alone.
	stayed bool
	// paused is when the last pause began; Run's goroutine alone.
	paused time.Time
	// gone is closed once this server handed the leadership over: it never asks for it again.
	gone chan struct{}
}

// New checks the options and draws the process id; it connects nothing.
func New(options *Options) (*Leader, error) {
	if options == nil || options.DatabaseURL == "" || options.Installation == uuid.Nil || options.Migrate == nil ||
		options.Repository == nil || options.Emitter == nil || options.Metrics == nil {
		return nil, errors.New("leadership: DatabaseURL, Installation, Migrate, Repository, Emitter and Metrics are required")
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
	timing := defaultTiming
	if resolved.Timing != nil {
		timing = *resolved.Timing
	}
	if resolved.Wait == nil {
		resolved.Wait = backoffTo(resumeCeiling(resolved.Standbys, timing.Retry))
	}
	prefix := SessionPrefix(resolved.Installation)
	name := prefix + resolved.Process
	// The roles end the names only with standbys (B165): a lock session without one is never
	// ended by a standby's forced takeover.
	lockName := name
	if resolved.Standbys {
		lockName += lockRole
	}
	configuration, err := lockConfiguration(resolved.DatabaseURL, lockName)
	if err != nil {
		return nil, fmt.Errorf("leadership: %w", err)
	}
	if resolved.Standbys {
		resolved.Metrics.enabled.Set(1)
	}
	leader := &Leader{
		timing: timing, stopped: make(chan struct{}), lockName: lockName,
		options: resolved, name: name, prefix: prefix, configuration: configuration, metrics: resolved.Metrics,
		state: StateStandby, changed: make(chan struct{}), lost: make(chan string, 1),
		pace:     pace{fast: timing.Fast},
		gone:     make(chan struct{}),
		sessions: map[*pgx.Conn]uint64{}, sockets: map[*fencedConnection]struct{}{}, fences: map[*fence]struct{}{},
	}
	if resolved.Standbys {
		dialBound(configuration, timing.Dial)
		leader.reporter, err = newReporter(resolved.DatabaseURL, name+reportRole, timing.Dial, leader.admitReports)
		if err == nil {
			leader.reports, err = newReporter(resolved.DatabaseURL, name+reportRole, timing.Dial, leader.admitReports)
		}
		if err != nil {
			return nil, fmt.Errorf("leadership: %w", err)
		}
	}
	return leader, nil
}

// SessionPrefix is the application_name prefix of every session of an installation.
func SessionPrefix(installation uuid.UUID) string {
	return sessionPrefix + hex.EncodeToString(installation[:]) + ":"
}

// Process is this server process's id, 16 hex digits.
func (l *Leader) Process() string { return l.options.Process }

// ApplicationName is the application_name of this process's sessions.
func (l *Leader) ApplicationName() string { return l.name }

// Epoch is the epoch this process acquired, 0 before Acquire.
func (l *Leader) Epoch() int64 {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.epoch
}

// Acquire takes the leadership, or fails the start (a unit of work with its own wide event): it
// takes the lock on its own connection, waiting for a former leader's session to end until ctx
// ends; refuses a database of another installation before it changes anything; migrates on the
// lock session; writes the row if there is none and raises the epoch; drains every other session
// of the installation; watches the lock session from then on; and only then admits the pool's
// sessions. The server leads once Run established it. A start that fails reports itself no more.
// With standbys one whose raise the database did not answer goes back to waiting for the lock.
func (l *Leader) Acquire(ctx context.Context) (failed error) {
	defer func() {
		if failed != nil {
			l.queued.Store(false) // it asks no longer: no standby that could take over
			l.endReports()
		}
	}()
	we := wideevent.Begin(l.options.Emitter, "leadership.acquire")
	defer func() {
		l.endAcquire(ctx, we, failed)
		we.Emit()
	}()
	we.String("leadership.session", l.name)
	ctx = wideevent.NewContext(ctx, we)
	if l.options.Standbys {
		l.report()
	}
	held, stopConfirming, err := l.lockAndClaim(ctx)
	defer stopConfirming() // the ownership confirms from here on
	if err != nil {
		return err
	}
	l.own(held)
	if l.deposed.Load() {
		l.disown()
		return ErrDeposed
	}
	we.Int64("leadership.epoch", l.Epoch())
	return nil
}

// endAcquire says how an acquisition ended. With standbys one the server's own stop ended is no
// failure.
func (l *Leader) endAcquire(ctx context.Context, we *wideevent.Event, failed error) {
	switch {
	case failed == nil:
		we.Success()
	case l.options.Standbys && errors.Is(ctx.Err(), context.Canceled) && errors.Is(failed, context.Canceled):
		we.String("leadership.stopped", "the server stopped before it led").Success()
	default:
		we.Failure(failed)
	}
}

// AcquiredAt answers when the server took the lock or last resumed on a kept one, zero before:
// what another leader did was before it.
func (l *Leader) AcquiredAt() time.Time {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.acquired
}

// noteAcquired marks now as the acquisition's time.
func (l *Leader) noteAcquired() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.acquired = time.Now()
}

// openLock opens a lock session, judged as every session that commits for the leadership.
func (l *Leader) openLock(ctx context.Context) (*lockSession, error) {
	session, err := openLockSession(ctx, l.configuration)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errNoDatabase, err)
	}
	err = session.ask(ctx, func(connection *pgx.Conn) error {
		settings, err := l.options.Repository.Settings(ctx, connection)
		if err != nil {
			return err
		}
		session.instance = settings.Instance
		return l.admitsOwn(settings, l.lockName)
	})
	if err != nil {
		return nil, errors.Join(err, session.close())
	}
	l.latest.Store(session)
	return session, nil
}

// lock opens the lock session and waits on it for the lock, as a server without standbys does,
// then refuses a database whose row names another installation.
func (l *Leader) lock(ctx context.Context) (*lockSession, error) {
	session, err := l.openLock(ctx)
	if err != nil {
		return nil, err
	}
	err = session.run(ctx, func(connection *pgx.Conn) error {
		if err := l.options.Repository.Lock(ctx, connection, LockKey); err != nil {
			return err
		}
		// The dispatch counts its graces from here (B85). Never before the lock, so no grace
		// counts from a time the former leader still held it; and before any read, so that a
		// slow one does not move the graces back.
		l.noteAcquired()
		return l.ownInstallation(ctx, connection)
	})
	if err != nil {
		return nil, errors.Join(err, session.close())
	}
	return session, nil
}

// ownInstallation refuses a database whose row names another installation.
func (l *Leader) ownInstallation(ctx context.Context, connection *pgx.Conn) error {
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
}

func foreign(owner uuid.UUID) error {
	return fmt.Errorf("the database belongs to installation %s: %w", owner, ErrForeignInstallation)
}

// errRaiseLost is a claim that ended between the lock and the answer to its raise: the lock
// session was lost, or a commit was answered with a warning.
var errRaiseLost = errors.New("the epoch's raise was not answered")

// lockAndClaim takes the lock and claims on it; a claim that fails leaves no lock session. With
// standbys, one that fails with errRaiseLost waits for the lock again (B160), as after an outage
// of the database. Whether that raise was committed stays unknown: its epoch is never used, and
// the next raise, on a session that holds the lock, counts further.
func (l *Leader) lockAndClaim(ctx context.Context) (held drained, stop func(), err error) {
	stop = func() {}
	if !l.options.Standbys {
		session, err := l.lock(ctx)
		if err != nil {
			return drained{}, stop, err
		}
		return l.claimOn(ctx, session)
	}
	lost := reasons{emitter: l.options.Emitter, name: "leadership.standby"}
	moved := false
	for again := false; ; again = true {
		session, err := l.waitForLock(ctx, 0, again, moved)
		if err != nil {
			return drained{}, stop, err
		}
		l.takeover = newTakeover(l.metrics, l.AcquiredAt())
		held, stop, err = l.claimOn(ctx, session)
		if !errors.Is(err, errRaiseLost) {
			return held, stop, err
		}
		moved = session.givenUp()
		lost.say(ctx, err) // no raise, so nothing confirms yet
	}
}

// claimOn is claim, which closes the session when it fails.
func (l *Leader) claimOn(ctx context.Context, session *lockSession) (drained, func(), error) {
	held, stop, err := l.claim(ctx, session)
	if err != nil {
		err = errors.Join(err, session.close())
	}
	return held, stop, err
}

// claim raises the epoch on the lock session, ends the sessions of former leaders and migrates.
// With standbys that is the order, so the row names the lock's holder while it migrates, no former
// session writes during the migration, and the leadership is confirmed from the raise on, so that
// no standby ends a long migration. Without them, and for a database from before the row could name
// a holder, the migration comes first. The caller stops the confirmation.
func (l *Leader) claim(ctx context.Context, session *lockSession) (held drained, stop func(), err error) {
	stop = func() {}
	raiseFirst := false
	if l.options.Standbys {
		err = l.beforeRaise(ctx, session, true, func(ctx context.Context, connection *pgx.Conn) (err error) {
			raiseFirst, err = l.options.Repository.Named(ctx, connection)
			return err
		})
	}
	if err == nil && !raiseFirst {
		err = l.options.Migrate(ctx, session.database)
		l.takeover.done(ctx, stepMigrate)
	}
	if err != nil {
		return drained{}, stop, err
	}
	epoch, err := l.raise(ctx, session, raiseFirst)
	l.takeover.done(ctx, stepRaise)
	if err != nil {
		return drained{}, stop, err
	}
	l.mutex.Lock()
	l.epoch = epoch
	l.mutex.Unlock()
	l.metrics.epoch.Set(float64(epoch))
	if l.options.Standbys {
		stop = l.confirmUntil(epoch, session.instance)
	}
	// what follows runs on one instance of the database, and is cut when that one is no more
	ctx, release := session.bound(ctx)
	defer release()
	defer func() {
		if err != nil && session.givenUp() {
			err = fmt.Errorf("%w: %w", errInstanceGone, err)
		}
	}()
	held, err = l.drain(ctx, session)
	l.takeover.done(ctx, stepDrain)
	if err == nil && raiseFirst {
		err = l.options.Migrate(ctx, session.database)
		l.takeover.done(ctx, stepMigrate)
	}
	if err == nil {
		err = l.confirmAdmission(ctx, session.instance)
		l.takeover.done(ctx, stepConfirm)
	}
	return held, stop, err
}

// raise raises the epoch on the lock session. again is a server that goes back to waiting for one
// that was not answered: not one without standbys, nor one of a database that migrated first.
func (l *Leader) raise(ctx context.Context, session *lockSession, again bool) (int64, error) {
	var epoch int64
	err := l.beforeRaise(ctx, session, again, func(ctx context.Context, connection *pgx.Conn) error {
		var err error
		epoch, err = l.options.Repository.Raise(ctx, connection, l.options.Installation, l.options.Process)
		if errors.Is(err, repository.ErrForeignLeadership) {
			// a row written between the check and the migration: read whose it is
			owner, _, ownerError := l.options.Repository.Owner(ctx, connection)
			return errors.Join(foreign(owner), ownerError)
		}
		return err
	})
	return epoch, err
}

// beforeRaise runs a claim's question on the lock session before its raise is answered. With
// again, one that got no answer is errRaiseLost: the connection is closed after it, whatever the
// error says, the commit was answered with a warning, or the session was given up for the
// database's being another instance, which cuts the question. A server that stops, and a database
// that refused, answer as they do.
func (l *Leader) beforeRaise(ctx context.Context, session *lockSession, again bool, work func(ctx context.Context, connection *pgx.Conn) error) error {
	bounded, release := session.bound(ctx)
	defer release()
	err := session.ask(bounded, func(connection *pgx.Conn) error { return work(bounded, connection) })
	unanswered := errors.Is(err, errNoDatabase) || session.givenUp() || errors.Is(err, database.ErrCommitUnconfirmed)
	if err != nil && again && unanswered && ctx.Err() == nil && !errors.Is(err, ErrForeignInstallation) {
		return fmt.Errorf("%w: %w", errRaiseLost, err)
	}
	return err
}

// drained is a lock session whose drain ended. Only on one are the pool's sessions admitted (own),
// so nothing of the record is read before every former session ended.
type drained struct{ session *lockSession }

// drain ends every session of the installation but the lock session and checks once that none
// remains (B81). It runs before the pool exists, or while the pool admits no session (a resume),
// so the sessions it ends are a former process's and this process's pre-pause ones: a statement
// in flight on one of them has committed or never will once it returns.
func (l *Leader) drain(ctx context.Context, session *lockSession) (drained, error) {
	we := wideevent.FromContext(ctx)
	err := session.run(ctx, func(connection *pgx.Conn) error {
		found, err := l.options.Repository.Drain(ctx, connection, l.prefix, len(l.name)+len(lockRole), terminateTimeout)
		l.metrics.drained.Add(float64(found.Ended))
		we.Int("leadership.drain_ended", found.Ended).Int("leadership.drain_unended", found.Unended).Int("leadership.drain_left", int(found.Survived))
		if err != nil {
			return err
		}
		// Only a session that is left fails the drain: pg_terminate_backend answers false for a
		// backend that ended on its own between the listing and the call (a pool's session closed
		// by the pause) as well as for one that outlived the timeout, and only the latter remains.
		if found.Survived > 0 {
			return fmt.Errorf("%d sessions remain (%d did not end within %s): %w", found.Survived, found.Unended, terminateTimeout, ErrUndrained)
		}
		return nil
	})
	if err != nil {
		return drained{}, err
	}
	return drained{session: session}, nil
}

// ownership is the lock session while the process holds the lock, with the watch that reports
// its loss.
type ownership struct {
	session *lockSession
	stop    context.CancelFunc
	done    chan struct{}
	broken  bool // the session ended under the watch; read once done is closed
	// quiet ends the confirmations: every withdrawal does, before anything is said of it.
	quiet context.CancelFunc
	// lapse pauses the server unless a confirmation puts it off; nil without standbys.
	lapse      *time.Timer
	confirming sync.WaitGroup
	guarding   sync.WaitGroup // the guard of the server's own storage
}

// own watches the drained lock session (an event, never a poll: it waits for a notification and
// ends with the session) and admits the pool's sessions on a new generation. From here to the
// release the loss of the session withdraws the admission at once, wherever the server stands:
// establishing, leading or shutting down.
func (l *Leader) own(ready drained) {
	session := ready.session
	watching, stop := context.WithCancel(context.Background())
	confirming, quiet := context.WithCancel(watching)
	held := &ownership{session: session, stop: stop, quiet: quiet, done: make(chan struct{})}
	l.mutex.Lock()
	l.owner = held
	l.instance = session.instance
	l.generation++
	if l.admitted = !l.deposed.Load(); l.admitted { // a resume under way when Depose came admits nothing
		l.live.Store(l.generation)
	} else {
		quiet()
	}
	if l.options.Standbys {
		held.lapse = time.AfterFunc(l.timing.Unconfirmed, func() { l.lapsed(held) })
	}
	l.mutex.Unlock()
	if l.options.Standbys {
		epoch := l.Epoch()
		held.confirming.Go(func() { l.confirm(confirming, epoch, session.instance, func() { l.renew(held) }) })
		if l.options.Checked != nil {
			held.guarding.Go(func() { l.guard(watching, held) })
		}
	}
	go func() {
		defer close(held.done)
		err := recovering(func() error { return session.wait(watching) })
		if watching.Err() == nil {
			held.broken = true
			l.lose(causeLockSession, err)
		}
	}()
}

// unwatch ends the watch of the lock session and answers the session if it was not lost (the
// watch ended on purpose), else closes it and answers nil.
func (l *Leader) unwatch() *lockSession {
	l.mutex.Lock()
	held := l.owner
	l.owner = nil
	l.mutex.Unlock()
	if held == nil {
		return nil
	}
	held.stop()
	if held.lapse != nil {
		held.lapse.Stop() // nothing renews it any more: it is no owner's
	}
	<-held.done
	held.confirming.Wait()
	held.guarding.Wait()
	if held.broken {
		_ = held.session.close() // lost already; the database ended it
		return nil
	}
	return held.session
}

// disown ends the watch and closes the lock session, the one a pause kept included: the database
// releases the lock with it.
func (l *Leader) disown() {
	if session := l.unwatch(); session != nil {
		_ = session.close()
	}
	l.mutex.Lock()
	kept := l.kept
	l.kept = nil
	l.mutex.Unlock()
	if kept != nil {
		_ = kept.close()
	}
}

// The causes of a pause, the closed label set of the pause counter.
const (
	causeLockSession = "lock_session"
	causeStatement   = "statement"
	causeUnsettled   = "unsettled"
	causeEstablish   = "establish"
	causeUnconfirmed = "unconfirmed"
	causeReplaced    = "replaced"
	causeHandOver    = "handover"
)

var causes = []string{causeLockSession, causeStatement, causeUnsettled, causeEstablish, causeUnconfirmed, causeReplaced}

// Depose gives this process's leadership up for good: another server is known to lead after it. The
// admission is withdrawn before anything is said of it, so nothing that tells can hold it up, no resume
// takes it again, and Run ends with ErrDeposed.
func (l *Leader) Depose(why error) {
	l.mutex.Lock()
	l.deposed.Store(true)
	l.mutex.Unlock()
	l.lose(causeReplaced, why)
}

// lose withdraws the admission at once, ending every fenced context and the confirmations, and tells
// Run, once per generation: a loss of a session or a statement of an older generation changed nothing
// new. The event comes last: emitting may block, and no standby waits for it.
func (l *Leader) lose(cause string, err error) {
	l.mutex.Lock()
	if !l.admitted {
		l.mutex.Unlock()
		return
	}
	// when the pause began, which the event says: it is written later, and read later still
	began := time.Now()
	l.withdrawLocked()
	if l.state == StateLeading {
		l.becomeLocked(StatePaused) // writers await the resume from now on; Run pauses the rest
	}
	l.mutex.Unlock()
	select {
	case l.lost <- cause:
	default: // a loss is due already
	}
	we := wideevent.Begin(l.options.Emitter, "leadership.lost")
	we.String("leadership.cause", cause).Int64("leadership.epoch", l.Epoch()).Bool("degraded", true)
	we.String("leadership.lost_at", began.UTC().Format(time.RFC3339Nano))
	we.Err("leadership.error", err).Success()
	we.Emit()
}

// withdrawLocked withdraws the admission and tells the hook; the caller holds the mutex.
func (l *Leader) withdrawLocked() {
	l.abandonLocked()
	if l.hooks.Withdrawn != nil {
		l.hooks.Withdrawn()
	}
}

// abandonLocked admits no new session, makes every open one a pre-pause session, ends every fenced
// context and the confirmations of the leadership, and orders the sockets' cut; the caller holds
// the mutex.
func (l *Leader) abandonLocked() {
	l.generation++
	l.admitted = false
	l.live.Store(0)
	if l.owner != nil {
		l.owner.quiet()
	}
	for held := range l.fences {
		held.cancel(ErrNotLeading)
	}
	clear(l.fences)
	l.closeSocketsLocked()
}

// Run establishes the leadership Acquire took, keeps it and resumes it after every pause, until
// ctx ends (nil; Close then releases it) or a resume finds the epoch raised (ErrDeposed) or the
// row of another installation. A lost lock session, a statement whose current session broke
// (Lost) or a write whose outcome is unknown (Unsettled) pauses the server: hooks.Pause runs and
// the resume is tried with backoff, each attempt on the lock session the pause kept or else a
// fresh one: it checks the epoch, drains, is watched and establishes. Acquire must have succeeded.
func (l *Leader) Run(ctx context.Context, hooks Hooks) error {
	l.running.Store(&ctx)
	l.mutex.Lock()
	l.hooks = hooks
	l.mutex.Unlock()
	err := l.establish(ctx, hooks, 0)
	for {
		if err == nil {
			select {
			case cause := <-l.lost:
				l.pause(cause, hooks)
			case <-l.gone:
				return ErrHandedOver
			case <-ctx.Done():
				return nil
			}
		} else {
			if ctx.Err() != nil {
				return nil //nolint:nilerr // the server stops; its establishment failed with it
			}
			if l.handedOver() {
				return ErrHandedOver
			}
			l.pause(causeEstablish, hooks)
		}
		if l.handedOver() {
			return ErrHandedOver // whatever else was lost with it
		}
		err = l.resumeWithBackoff(ctx, hooks)
		switch {
		case l.handedOver():
			return ErrHandedOver
		case ctx.Err() != nil:
			return nil //nolint:nilerr // the server stops while paused; Close releases what is left
		case errors.Is(err, ErrDeposed), errors.Is(err, ErrForeignInstallation):
			return err
		}
	}
}

// establish runs hooks.Establish on a fenced context bounded by ResumeAttemptTimeout; the server
// leads once it succeeded and the lock session was not lost meanwhile (a unit of work with its own
// wide event).
func (l *Leader) establish(ctx context.Context, hooks Hooks, attempt int) error {
	we := wideevent.Begin(l.options.Emitter, "leadership.establish")
	defer we.Emit()
	we.Int("leadership.attempt", attempt).Int64("leadership.epoch", l.Epoch())
	ctx = wideevent.NewContext(ctx, we)
	l.takeover.done(ctx, stepWire)
	fenced, release, generation := l.Fence(ctx)
	defer release()
	// no deadline: establishing commits, and a commit keeps its time
	bounded, cancel := database.BoundContext(fenced, ResumeAttemptTimeout)
	defer cancel()
	var err error
	if hooks.Establish != nil {
		err = hooks.Establish(bounded)
	}
	if err == nil {
		err = l.lead(generation)
	}
	if err != nil {
		if ctx.Err() == nil {
			l.mutex.Lock()
			if l.admitted {
				l.withdrawLocked() // before the event, which may block: a standby takes over all the same
			}
			l.mutex.Unlock()
		}
		we.Err("leadership.error", err).Bool("degraded", true).Success() // the server pauses and tries again
		return err
	}
	l.takeover.done(ctx, stepEstablish)
	l.takeover.total(ctx)
	l.takeover = nil
	if hooks.Led != nil {
		hooks.Led()
	}
	we.Success()
	return nil
}

// lead makes the server leading if the generation it established in is still the current one.
func (l *Leader) lead(generation uint64) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if !l.admitted || l.generation != generation {
		return fmt.Errorf("the lock session was lost while the server established: %w", ErrNotLeading)
	}
	l.becomeLocked(StateLeading)
	if l.hooks.Restored != nil {
		l.hooks.Restored()
	}
	return nil
}

// pause withdraws the admission, pauses the hooks and ends the watch of the lock session. A lock
// session that is still there is kept, with the lock (B81): the pause was caused by a statement,
// a write of unknown outcome or a failed establishment, and the resume drains on it, so no
// migration (cmd/migrate) and no other process takes the lock meanwhile. A lost one is closed.
func (l *Leader) pause(cause string, hooks Hooks) {
	l.paused = time.Now()
	l.metrics.pauses.WithLabelValues(cause).Inc()
	l.mutex.Lock()
	if l.admitted {
		l.withdrawLocked()
	}
	l.becomeLocked(StatePaused)
	l.mutex.Unlock()
	select {
	case <-l.lost: // the loss that brought the pause, or one of the same generation
	default:
	}
	if hooks.Pause != nil {
		hooks.Pause()
	}
	if session := l.unwatch(); session != nil {
		l.keep(session)
	}
}

// keep holds on to the lock session of a pause, unless this server handed the leadership over
// meanwhile, or the session is of an instance the database is no more: then it goes now, and keep
// says so.
func (l *Leader) keep(session *lockSession) (kept bool) {
	l.mutex.Lock()
	over := l.handedOver() || session.givenUp()
	if !over {
		l.kept = session
	}
	l.mutex.Unlock()
	if over {
		_ = session.close()
	}
	return !over
}

// resumeWithBackoff tries to resume until it succeeds, ctx ends or the leadership is gone.
func (l *Leader) resumeWithBackoff(ctx context.Context, hooks Hooks) error {
	for attempt := 1; ; attempt++ {
		if err := l.options.Wait(ctx, attempt); err != nil {
			return err
		}
		err := l.resume(ctx, attempt)
		if err == nil {
			err = l.establish(ctx, hooks, attempt)
			if err != nil && !l.handedOver() {
				l.pause(causeEstablish, hooks)
			}
		}
		if l.handedOver() {
			return ErrHandedOver
		}
		if err == nil || errors.Is(err, ErrDeposed) || errors.Is(err, ErrForeignInstallation) || ctx.Err() != nil {
			return err
		}
	}
}

// takeKept takes the lock session the pause kept, nil for none.
func (l *Leader) takeKept() *lockSession {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	kept := l.kept
	l.kept = nil
	return kept
}

// lockAgain answers the lock session a resume goes on with: the kept one, else a fresh one that
// takes the lock. With standbys the lock may be a successor's: it is waited for as every candidate
// does, for as long as it takes, unless another one raised the epoch; a kept one is given up when
// this server may not lead any more. An error leaves no session open.
func (l *Leader) lockAgain(ctx context.Context, kept *lockSession) (*lockSession, error) {
	wideevent.FromContext(ctx).Bool("leadership.lock_kept", kept != nil)
	if l.deposed.Load() {
		err := fmt.Errorf("another server leads after this one: %w", ErrDeposed)
		if kept != nil {
			err = errors.Join(err, kept.close())
		}
		return nil, err
	}
	if kept == nil && l.options.Standbys {
		return l.waitForLock(ctx, l.Epoch(), false, false)
	}
	bounded, cancel := context.WithTimeout(ctx, ResumeAttemptTimeout)
	defer cancel()
	if kept == nil {
		return l.lock(bounded)
	}
	l.noteAcquired() // a kept lock too: a resume counts as an acquisition (B85)
	if l.options.Standbys {
		if err := l.eligible(bounded); err != nil {
			return nil, errors.Join(err, kept.close())
		}
	}
	return kept, nil
}

// resume is one attempt to hold the lock again after a pause (a unit of work with its own wide
// event): the lock session the pause kept, else a fresh one that takes the lock; the epoch checked,
// the drain, the watch and the admission. A session that fails the attempt is closed, so the next
// attempt takes the lock afresh; one whose drain only left a session is kept (keepUndrained).
func (l *Leader) resume(ctx context.Context, attempt int) error {
	we := wideevent.Begin(l.options.Emitter, "leadership.resume")
	defer we.Emit()
	we.Int("leadership.attempt", attempt).Int64("leadership.epoch", l.Epoch())
	ctx = wideevent.NewContext(ctx, we)
	session, err := l.lockAgain(ctx, l.takeKept())
	// waiting for the lock takes as long as it takes: what follows it has a bound
	attemptContext, cancel := context.WithTimeout(ctx, ResumeAttemptTimeout)
	defer cancel()
	var held drained
	if err == nil {
		var release context.CancelFunc
		attemptContext, release = session.bound(attemptContext)
		defer release()
		err = l.checkEpoch(attemptContext, session)
		if err == nil {
			held, err = l.drain(attemptContext, session)
		}
		if err == nil {
			err = l.confirmAdmission(attemptContext, session.instance)
		}
	}
	if err != nil && session != nil {
		switch {
		case !l.keepUndrained(err):
			err = errors.Join(err, session.close())
		case l.keep(session):
			we.Bool("leadership.lock_still_kept", true)
		}
	}
	switch {
	case errors.Is(err, ErrDeposed), errors.Is(err, ErrForeignInstallation):
		we.Failure(err)
		return err
	case err != nil:
		we.Err("leadership.error", err).Bool("degraded", true).Success() // still paused; the next attempt follows
		return err
	}
	l.own(held)
	we.Success()
	return nil
}

// keepUndrained says whether a failed attempt to resume holds on to its lock: with standbys, when
// all that failed is that a session of this installation did not end. Such a one is stuck in the
// database's storage and nothing ends it sooner; a standby that took the lock would wait for the
// same session. A try that fails from half of Still after the pause began gives the lock up all the
// same, and the server asks for it like everybody: a standby waits the whole of Still before it ends
// a leader that stands still, and a lock given up first costs no such forced takeover, which allows
// no other one, nor a hand-over, within its cooldown.
func (l *Leader) keepUndrained(err error) bool {
	return l.options.Standbys && errors.Is(err, ErrUndrained) && time.Since(l.paused) < l.timing.Still/2
}

// checkEpoch goes on only if the row still holds this process's epoch (B81).
func (l *Leader) checkEpoch(ctx context.Context, session *lockSession) error {
	return session.run(ctx, func(connection *pgx.Conn) error { return l.ownEpoch(ctx, connection) })
}

// ownEpoch is checkEpoch on any connection.
func (l *Leader) ownEpoch(ctx context.Context, connection *pgx.Conn) error {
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
}

// Close releases the leadership once the server stopped: it withdraws the admission and closes
// the lock session, which releases the lock. Call it after every writer drained (LAY-003), so no
// write of this process can follow the release.
func (l *Leader) Close() {
	l.mutex.Lock()
	if l.admitted {
		l.withdrawLocked()
	}
	l.becomeLocked(StateStandby)
	l.mutex.Unlock()
	l.disown()
	l.endReports()
}

// becomeLocked changes the state and wakes whoever awaits a change; the caller holds the mutex.
func (l *Leader) becomeLocked(state State) {
	if l.state == state {
		return
	}
	l.state = state
	l.metrics.setState(state)
	if state != StateLeading {
		l.metrics.standbys.set(0, 0)
	}
	close(l.changed)
	l.changed = make(chan struct{})
}

// resumeCeiling is what the backoff of a resume grows to; with standbys the delay with its jitter
// stays within Retry (B160).
func resumeCeiling(standbys bool, retry time.Duration) time.Duration {
	if standbys {
		return retry * 5 / 6
	}
	return resumeCap
}

// resumeDelay is the wait before the attempt-th attempt to resume: exponential up to ceiling, plus
// jitter of up to a fifth.
func resumeDelay(ceiling time.Duration, attempt int) time.Duration {
	delay := min(resumeFirst<<min(attempt-1, 8), ceiling)
	return delay + mathrand.N(delay/5+1) //nolint:gosec // G404: jitter needs no cryptographic randomness
}

// backoffTo waits resumeDelay before an attempt to resume.
func backoffTo(ceiling time.Duration) func(ctx context.Context, attempt int) error {
	return func(ctx context.Context, attempt int) error {
		return sleep(ctx, resumeDelay(ceiling, attempt))
	}
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// stopping says whether the server stops: Run's context ended.
func (l *Leader) stopping() bool {
	running := l.running.Load()
	return running != nil && (*running).Err() != nil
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
