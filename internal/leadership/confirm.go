package leadership

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// Timing bounds a leadership with standbys (B160, B162). The times of a pause are for letting go,
// not for safety: safety is the lock, the fenced sessions and the synchronous commit.
type Timing struct {
	Confirm          time.Duration // between two confirmations
	ConfirmBound     time.Duration // of one confirmation and one report: a commit's bound (B81)
	ClaimBound       time.Duration // of a forced takeover's claim, which proves the standby can commit
	Abandoned        time.Duration // after it, a claim nobody followed with a raise is another's to finish
	Unconfirmed      time.Duration // without a confirmation: the leader pauses
	Report           time.Duration // between two reports of a process
	Fast             time.Duration // a report committed within it shows the database is not slow
	Look             time.Duration // between two looks of a standby at the leader
	Still            time.Duration // unchanged this long, a confirmed leader may be ended
	StillUnconfirmed time.Duration // the same before the epoch's first confirmation: a migration
	StillUnraised    time.Duration // the same for a holder that has not raised the epoch
	Cooldown         time.Duration // between two forced takeovers of the installation
	Retry            time.Duration // the longest wait between two attempts
	Precedence       time.Duration // a standby's extra wait after its database was away
	Poll             time.Duration // between two questions for the lock
	LookBound        time.Duration // of one question and one look of a standby
	Stale            time.Duration // a server whose last committed report is this old could not take over
	Dial             time.Duration // of one dial to the database
}

var defaultTiming = Timing{
	Confirm: 3 * time.Second, ConfirmBound: database.CommitTimeout, ClaimBound: 5 * time.Second, Abandoned: 10 * time.Second, Unconfirmed: 20 * time.Second,
	Report: 5 * time.Second, Fast: 2 * time.Second, Look: 2 * time.Second,
	Still: 30 * time.Second, StillUnconfirmed: 2 * time.Minute, StillUnraised: 5 * time.Second, Cooldown: 10 * time.Minute,
	Retry: 2 * time.Second, Precedence: 3 * time.Second, Dial: 2 * time.Second,
	Poll: 500 * time.Millisecond, LookBound: 2 * time.Second, Stale: 30 * time.Second,
}

// DefaultTiming is the timing of a server.
func DefaultTiming() Timing { return defaultTiming }

// errNoDatabase is a report session that could not connect.
var errNoDatabase = errors.New("the database does not answer")

// reporter is a report session (B165): a connection of its own, so a full pool delays no
// confirmation, on which nothing but this package's statements run.
type reporter struct {
	configuration *pgx.ConnConfig
	admit         func(ctx context.Context, connection *pgx.Conn) error // judges a new connection
	mutex         sync.Mutex
	connection    *pgx.Conn
	// failedToConnect says that a connect of this session failed since a candidate last asked
	// (candidate.open). A report that works does not clear it: a standby's reports work again as
	// soon as the database does, which may be before its candidate asks, and the former leader
	// would lose its head start. So an outage long past can still cost one Precedence.
	failedToConnect atomic.Bool
}

func newReporter(databaseURL, applicationName string, dial time.Duration, admit func(ctx context.Context, connection *pgx.Conn) error) (*reporter, error) {
	configuration, err := lockConfiguration(databaseURL, applicationName)
	if err != nil {
		return nil, err
	}
	dialBound(configuration, dial)
	return &reporter{configuration: configuration, admit: admit}, nil
}

// run runs work on the session, which it connects first when it has none, within bound. The bound
// counts from the session's being free, so a slow statement before takes nothing from it.
func (r *reporter) run(ctx context.Context, bound time.Duration, work func(ctx context.Context, connection *pgx.Conn) error) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	if r.connection == nil || r.connection.IsClosed() {
		connection, err := pgx.ConnectConfig(ctx, r.configuration)
		if err != nil {
			r.failedToConnect.Store(true)
			return fmt.Errorf("connect the report session: %w: %w", errNoDatabase, err)
		}
		if err := r.admit(ctx, connection); err != nil {
			return errors.Join(err, connection.Close(ctx))
		}
		r.connection = connection
	}
	return work(ctx, r.connection)
}

func (r *reporter) close() {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.connection != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = r.connection.Close(ctx) // the database ends it with the socket
		r.connection = nil
	}
}

// admitReports judges a report session as every session that commits for the leadership.
func (l *Leader) admitReports(ctx context.Context, connection *pgx.Conn) error {
	settings, err := l.options.Repository.Settings(ctx, connection)
	if err != nil {
		return err
	}
	return l.admitsOwn(settings, l.name+reportRole)
}

// confirmUntil confirms epoch until the answered function is called.
func (l *Leader) confirmUntil(epoch int64) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	var confirming sync.WaitGroup
	confirming.Go(func() { l.confirm(ctx, epoch, func() {}) })
	return func() {
		cancel()
		confirming.Wait()
	}
}

// commitConfirmation commits once that this process leads under epoch (B162), and pauses the server
// when it finds another leader or its outcome is unknown.
func (l *Leader) commitConfirmation(ctx context.Context, epoch int64) error {
	var moment time.Time
	period := l.Period() // before the commit: it may end only after the period it was made in did
	err := l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
		moment, err = l.options.Repository.Confirm(ctx, connection, epoch, l.options.Process)
		return err
	})
	switch {
	case err == nil && l.options.Confirmed != nil:
		l.options.Confirmed(moment, period)
	case errors.Is(err, repository.ErrReplaced):
		l.deposed.Store(true)
		l.lose(causeReplaced, err)
	case errors.Is(err, database.ErrCommitUnconfirmed):
		l.lose(causeUnsettled, err)
	}
	return err
}

// Confirm commits, now, that this process still leads (B162): what it read before the call was
// read by a leader whose commit after it reached a second instance. Without standbys it does
// nothing.
func (l *Leader) Confirm(ctx context.Context) error {
	if !l.options.Standbys {
		return nil
	}
	l.mutex.Lock()
	held := l.owner
	l.mutex.Unlock()
	if err := l.commitConfirmation(ctx, l.Epoch()); err != nil {
		return fmt.Errorf("confirm the leadership: %w", err)
	}
	l.renew(held)
	return nil
}

// confirmAdmission commits, after everything migrated and read so far, that this process leads:
// only then are the pool's sessions admitted (B162). It tries until it has, another leads, or ctx
// ends. Without standbys it does nothing.
func (l *Leader) confirmAdmission(ctx context.Context) error {
	if !l.options.Standbys {
		return nil
	}
	for {
		err := l.commitConfirmation(ctx, l.Epoch())
		switch {
		case err == nil:
			return nil
		case errors.Is(err, repository.ErrReplaced):
			return fmt.Errorf("%w: %w", ErrDeposed, err)
		}
		if ended := sleep(ctx, l.timing.Retry); ended != nil {
			return fmt.Errorf("the leadership was not confirmed: %w", errors.Join(ended, err))
		}
	}
}

// renew puts the lapse of the admission held off: a confirmation of it was committed.
func (l *Leader) renew(held *ownership) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if held != nil && l.owner == held {
		held.lapse.Reset(l.timing.Unconfirmed)
	}
}

// lapsed pauses the server if held is still its admission: no confirmation of it was committed
// for Unconfirmed.
func (l *Leader) lapsed(held *ownership) {
	l.mutex.Lock()
	current := l.owner == held
	l.mutex.Unlock()
	if current {
		l.lose(causeUnconfirmed, nil)
	}
}

// confirm commits every Confirm that this process leads (B162), from the raise on until ctx ends,
// and calls committed after each commit. One that took longer than Confirm is followed at once. A
// commit of unknown outcome does not end it: during a claim the next one has to follow, and after
// the admission the pause it caused ends ctx.
func (l *Leader) confirm(ctx context.Context, epoch int64, committed func()) {
	for {
		started := time.Now()
		err := l.commitConfirmation(ctx, epoch)
		switch {
		case ctx.Err() != nil, errors.Is(err, repository.ErrReplaced):
			return
		case err == nil:
			committed()
		}
		if time.Since(started) <= l.timing.Confirm && sleep(ctx, l.timing.Confirm) != nil {
			return
		}
	}
}

// looking runs a standby's look on the report session, bounded as one.
func (l *Leader) looking(ctx context.Context, work func(ctx context.Context, connection *pgx.Conn) error) error {
	return l.reporter.run(ctx, l.timing.LookBound, work)
}

// bounded runs work on the report session within ConfirmBound.
func (l *Leader) bounded(ctx context.Context, work func(ctx context.Context, connection *pgx.Conn) error) error {
	return l.reporter.run(ctx, l.timing.ConfirmBound, work)
}

// report starts the reports of this process's row, every Report until Close.
func (l *Leader) report() {
	l.ongoing.Go(func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			<-l.stopped
			cancel()
		}()
		failing := false
		for {
			err := l.reportOnce(ctx)
			if err != nil && !failing && ctx.Err() == nil {
				we := wideevent.Begin(l.options.Emitter, "leadership.report")
				we.Err("leadership.error", err).Bool("degraded", true).Success()
				we.Emit()
			}
			failing = err != nil
			if sleep(ctx, l.timing.Report) != nil {
				return
			}
		}
	})
}

// reportOnce writes this process's row, on a session of its own so that a slow report delays no
// confirmation, and counts what the metrics say of the standbys.
func (l *Leader) reportOnce(ctx context.Context) error {
	state, _ := l.State()
	schema, _ := database.NewestMigration() // 0 for a list that fails, as at the start it would
	// one answer for the row and for the server's own gauge
	quick := l.options.Healthy == nil || l.options.Healthy()
	l.pace.begin()
	err := l.reports.run(ctx, l.timing.ConfirmBound, func(ctx context.Context, connection *pgx.Conn) error {
		return l.options.Repository.Report(ctx, connection, repository.ProcessReport{
			Process: l.options.Process, Address: l.options.Address, Release: l.options.Release, Schema: schema, State: string(state),
			Healthy: l.barred() == nil && quick,
		})
	})
	l.pace.answered(err)
	l.metrics.warm.Set(0)
	if state == StateStandby && quick && l.CouldLead() == nil {
		l.metrics.warm.Set(1)
	}
	if err != nil || state != StateLeading {
		return err
	}
	var warm int64
	err = l.reports.run(ctx, l.timing.LookBound, func(ctx context.Context, connection *pgx.Conn) (err error) {
		warm, err = l.options.Repository.WarmStandbys(ctx, connection, l.options.Process, l.timing.Stale)
		return err
	})
	if state, _ := l.State(); err == nil && state == StateLeading {
		l.metrics.standbys.set(warm, l.timing.Stale)
	}
	return err
}

// endReports stops the reports and closes their session.
func (l *Leader) endReports() {
	if !l.options.Standbys {
		return
	}
	l.mutex.Lock()
	select {
	case <-l.stopped:
	default:
		close(l.stopped)
	}
	l.mutex.Unlock()
	l.ongoing.Wait()
	l.reporter.close()
	l.reports.close()
}
