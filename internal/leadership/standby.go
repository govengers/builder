package leadership

import (
	"context"
	"errors"
	mathrand "math/rand/v2"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// errIneligible is a server that may not lead now: it neither queues for the lock nor ends a
// leader.
var errIneligible = errors.New("this server may not lead now")

// waitForLock is every candidate's wait (B160): a standby at its start, mine 0, and a former leader
// that lost its lock, mine its epoch. While it waits it looks at the leader and ends one that stands
// still; it queues and ends nobody while this server may not lead; and it tries again after whatever
// failed, a standby a precedence later once the database was away. It answers the lock session, the
// refusal of another installation or of its own session's settings, ErrDeposed for a former leader
// another one replaced, or ctx's error.
func (l *Leader) waitForLock(ctx context.Context, mine int64) (*lockSession, error) {
	var said string // the last reason told, so an outage emits one event, not one per attempt
	away := false
	for {
		session, err := l.candidacy(ctx, mine, &away)
		switch {
		case err == nil:
			return session, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		// no later attempt changes these: the start fails, and says what to change
		case errors.Is(err, ErrForeignInstallation), errors.Is(err, ErrSessionSettings), errors.Is(err, database.ErrQuietSession),
			errors.Is(err, ErrDeposed):
			return nil, err
		case errors.Is(err, errNoDatabase):
			away = true
		}
		if reason := err.Error(); reason != said {
			said = reason
			wideevent.FromContext(ctx).Err("leadership.standby_error", err)
			we := wideevent.Begin(l.options.Emitter, "leadership.standby")
			we.Err("leadership.error", err).Bool("degraded", true).Success()
			we.Emit()
		}
		// at most Retry, spread so the standbys do not come back at once
		if err := sleep(ctx, l.timing.Retry/2+mathrand.N(l.timing.Retry/2+1)); err != nil { //nolint:gosec // G404: jitter
			return nil, err
		}
	}
}

// candidacy is one attempt to get the lock: eligible before it queues, watching while it waits, and
// eligible still with the lock in hand, before anything is raised.
func (l *Leader) candidacy(ctx context.Context, mine int64, away *bool) (*lockSession, error) {
	if err := l.stillCandidate(ctx, mine); err != nil {
		return nil, err
	}
	if *away && mine == 0 {
		// the former leader is first after an outage of the database
		if err := sleep(ctx, l.timing.Precedence); err != nil {
			return nil, err
		}
	}
	*away = false
	waiting, stop := context.WithCancelCause(ctx)
	var watching sync.WaitGroup
	watching.Go(func() {
		if err := l.watch(waiting, mine); err != nil {
			stop(err) // leave the queue
		}
	})
	session, err := l.lock(waiting)
	stop(nil)
	watching.Wait()
	if err != nil {
		if cause := context.Cause(waiting); !errors.Is(cause, context.Canceled) {
			return nil, cause
		}
		return nil, err
	}
	if err := l.stillCandidate(ctx, mine); err != nil {
		return nil, errors.Join(err, session.close())
	}
	return session, nil
}

// stillCandidate fails when this server may not lead now, or, for a former leader, another one
// raised the epoch.
func (l *Leader) stillCandidate(ctx context.Context, mine int64) error {
	if mine != 0 {
		if err := l.bounded(ctx, l.ownEpoch); err != nil {
			return err
		}
	}
	return l.eligible(ctx)
}

// eligible fails when this server may not lead now: MayLead says so, or a newer release migrated
// the database, which an older one never leads.
func (l *Leader) eligible(ctx context.Context) error {
	if l.options.MayLead != nil && !l.options.MayLead() {
		return errIneligible
	}
	return l.bounded(ctx, database.RefuseNewerSchema)
}

// lookAtSchema notes whether a newer release migrated the database. A look that fails leaves what
// was seen before: the reports' age says that the database is away.
func (l *Leader) lookAtSchema(ctx context.Context) {
	err := l.reports.run(ctx, l.timing.ConfirmBound, database.RefuseNewerSchema)
	if err == nil || errors.Is(err, database.ErrSchemaNewer) {
		l.outdated.Store(err != nil)
	}
}

// errNotReported is a standby that has not reached the database lately.
var errNotReported = errors.New("no report of this server was committed lately")

// CouldLead says whether this server, which waits for its leadership, could take it over now
// (B164): a report of its own was committed within Timing.Stale, the schema is none of a newer
// release, and MayLead, if set, agrees. It answers what stands in the way.
func (l *Leader) CouldLead() error {
	switch {
	case time.Since(time.Unix(0, l.committed.Load())) >= l.timing.Stale:
		return errNotReported
	case l.outdated.Load():
		return database.ErrSchemaNewer
	case l.options.MayLead != nil && !l.options.MayLead():
		return errIneligible
	}
	return nil
}

// watch looks at the leader every Look until ctx ends (nil) and ends a lock session that stood
// still (B162). It goes by what it has itself seen unchanged, by its own clock: no comparison of
// clocks. It answers why the wait is over instead: this server may not lead any more, or, for a
// former leader, another one leads.
func (l *Leader) watch(ctx context.Context, mine int64) error {
	var last repository.Observation
	var since time.Time
	for sleep(ctx, l.timing.Look) == nil {
		var seen repository.Observation
		err := l.stillCandidate(ctx, mine)
		if errors.Is(err, errIneligible) || errors.Is(err, database.ErrSchemaNewer) || errors.Is(err, ErrDeposed) {
			return err
		}
		if err == nil {
			err = l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
				seen, err = l.options.Repository.Observe(ctx, connection)
				return err
			})
		}
		if err != nil {
			last = repository.Observation{} // nothing was seen: the count starts again
			continue
		}
		if !same(seen, last) {
			last, since = seen, time.Now()
			continue
		}
		// Only a lock session of this installation that took its role is ever ended: not
		// cmd/migrate's, not a server's without standbys, not one of another installation.
		if seen.HolderName == l.name+lockRole || !l.isLockSession(seen.HolderName) {
			continue
		}
		raised := seen.HolderName == l.prefix+seen.Process+lockRole
		still := l.timing.Still
		switch {
		case !raised:
			still = l.timing.StillUnraised
		case seen.ConfirmedAt.IsZero():
			still = l.timing.StillUnconfirmed
		}
		if time.Since(since) < still || !l.databaseFastSince(since) {
			continue
		}
		if l.end(ctx, seen, raised) {
			last = repository.Observation{}
		}
	}
	return nil
}

func same(a, b repository.Observation) bool {
	return a.Holder == b.Holder && a.HolderName == b.HolderName && a.Epoch == b.Epoch && a.Process == b.Process && a.ConfirmedAt.Equal(b.ConfirmedAt)
}

// isLockSession says whether name is a lock session's of this installation.
func (l *Leader) isLockSession(name string) bool {
	return len(name) == len(l.name)+len(lockRole) && name[:len(l.prefix)] == l.prefix && name[len(l.name):] == lockRole
}

// databaseFastSince says whether this process's reports were committed fast all the time since: a
// database slow for the leader is slow for the standby too, and then nobody moves.
func (l *Leader) databaseFastSince(since time.Time) bool {
	return l.slowed.Load() < since.UnixNano() && l.reported.Load() > since.UnixNano()
}

// end claims the forced takeover, which also proves that this standby can commit, then ends the
// session seen; a holder that never raised the epoch leads nothing and needs no claim.
func (l *Leader) end(ctx context.Context, seen repository.Observation, raised bool) bool {
	we := wideevent.Begin(l.options.Emitter, "leadership.force")
	var won, ended bool
	var err error
	if raised {
		err = l.reporter.run(ctx, l.timing.ClaimBound, func(ctx context.Context, connection *pgx.Conn) (err error) {
			won, err = l.options.Repository.Claim(ctx, connection, seen, l.options.Process,
				repository.ClaimTimes{Cooldown: l.timing.Cooldown, Abandoned: l.timing.Abandoned})
			return err
		})
	}
	if err == nil && (won || !raised) {
		err = l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
			ended, err = l.options.Repository.End(ctx, connection, seen, raised, l.options.Process)
			return err
		})
	}
	if err == nil && raised && !won {
		return false // another standby's claim, or one within the cooldown: nothing to tell each look
	}
	we.String("leadership.ended_session", seen.HolderName).Int64("leadership.epoch", seen.Epoch).Bool("leadership.ended", ended)
	if err != nil {
		we.Err("leadership.error", err)
	}
	we.Bool("degraded", true).Success()
	we.Emit()
	return ended
}
