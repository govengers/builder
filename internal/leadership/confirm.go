package leadership

import (
	"context"
	"errors"
	"fmt"
	"sync"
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
	ConfirmBound     time.Duration // of one confirmation, one report, one look: a commit's bound (B81)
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
	Dial             time.Duration // of one dial to the database
	Stale            time.Duration // a standby whose last committed report is this old could not take over
}

var defaultTiming = Timing{
	Confirm: 3 * time.Second, ConfirmBound: database.CommitTimeout, ClaimBound: 5 * time.Second, Abandoned: 10 * time.Second, Unconfirmed: 20 * time.Second,
	Report: 5 * time.Second, Fast: 2 * time.Second, Look: 2 * time.Second,
	Still: 30 * time.Second, StillUnconfirmed: 2 * time.Minute, StillUnraised: 5 * time.Second, Cooldown: 10 * time.Minute,
	Retry: 2 * time.Second, Precedence: 3 * time.Second, Dial: 2 * time.Second, Stale: 30 * time.Second,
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
	confirming.Go(func() { l.confirm(ctx, epoch, make(chan struct{})) })
	return func() {
		cancel()
		confirming.Wait()
	}
}

// Confirm commits, now, that this process still leads (B162): what it read before the call was
// read by a leader whose commit after it reached a second instance. Without standbys it does
// nothing.
func (l *Leader) Confirm(ctx context.Context) error {
	if !l.options.Standbys {
		return nil
	}
	epoch := l.Epoch()
	err := l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) error {
		return l.options.Repository.Confirm(ctx, connection, epoch, l.options.Process)
	})
	switch {
	case errors.Is(err, repository.ErrReplaced):
		l.deposed.Store(true)
		l.lose(causeReplaced, err)
	case errors.Is(err, database.ErrCommitUnconfirmed):
		l.lose(causeUnsettled, err)
	}
	if err != nil {
		return fmt.Errorf("confirm the leadership: %w", err)
	}
	return nil
}

// bounded runs work on the report session within ConfirmBound.
func (l *Leader) bounded(ctx context.Context, work func(ctx context.Context, connection *pgx.Conn) error) error {
	return l.reporter.run(ctx, l.timing.ConfirmBound, work)
}

// confirm commits every Confirm that this process leads (B162), from its sessions' admission
// until ctx ends, and pauses the server when no confirmation was committed for Unconfirmed, when
// one was answered with a warning, or when one finds another leader.
func (l *Leader) confirm(ctx context.Context, epoch int64, confirmed chan<- struct{}) {
	var last error
	lapse := time.AfterFunc(l.timing.Unconfirmed, func() { l.lose(causeUnconfirmed, nil) })
	defer lapse.Stop()
	first := true
	for {
		started := time.Now()
		last = l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) error {
			return l.options.Repository.Confirm(ctx, connection, epoch, l.options.Process)
		})
		switch {
		case ctx.Err() != nil:
			return
		case last == nil:
			lapse.Reset(l.timing.Unconfirmed)
			if first {
				first = false
				close(confirmed)
			}
		case errors.Is(last, repository.ErrReplaced):
			l.deposed.Store(true)
			l.lose(causeReplaced, last)
			return
		case errors.Is(last, database.ErrCommitUnconfirmed):
			l.lose(causeUnsettled, last)
			return
		}
		// one that took longer than the interval is followed at once (B162)
		if time.Since(started) <= l.timing.Confirm && sleep(ctx, l.timing.Confirm) != nil {
			return
		}
	}
}

// awaitConfirmation waits for the first confirmation of this admission: a leader leads, first or
// again, only after one.
func (l *Leader) awaitConfirmation(ctx context.Context) error {
	if !l.options.Standbys {
		return nil
	}
	l.mutex.Lock()
	held := l.owner
	l.mutex.Unlock()
	if held == nil {
		return ErrNotLeading
	}
	select {
	case <-held.confirmed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("the leadership was not confirmed: %w", context.Cause(ctx))
	}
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
			state, _ := l.State()
			schema, _ := database.NewestMigration() // 0 for a list that fails, as at the start it would
			started := time.Now()
			// on a session of its own: a slow report delays no confirmation
			err := l.reports.run(ctx, l.timing.ConfirmBound, func(ctx context.Context, connection *pgx.Conn) error {
				return l.options.Repository.Report(ctx, connection, repository.ProcessReport{
					Process: l.options.Process, Address: l.options.Address, Release: l.options.Release, Schema: schema, State: string(state),
				})
			})
			if err == nil {
				l.committed.Store(time.Now().UnixNano())
				l.lookAtSchema(ctx) // a standby queued for the lock looks no other way (CouldLead)
			}
			switch {
			case err == nil && time.Since(started) < l.timing.Fast:
				l.reported.Store(time.Now().UnixNano())
			default:
				l.slowed.Store(time.Now().UnixNano())
			}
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
