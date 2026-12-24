package leadership

import (
	"context"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// errIneligible is a server that may not lead now: it neither asks for the lock nor ends a
// leader.
var errIneligible = errors.New("this server may not lead now")

// errUnchecked is a server that does not know whether the schema is one it may lead.
var errUnchecked = errors.New("the schema was not checked lately")

// errNotReported is a server whose database did not commit a report of its own lately.
var errNotReported = errors.New("no report of this server was committed lately")

// candidate is one server's asking for the lock (B160): a standby at its start, mine 0, and a
// former leader that lost its lock, mine its epoch. It asks and never waits inside a statement: a
// session that waits for the lock holds a snapshot, which the leader's migration may wait for.
type candidate struct {
	leader *Leader
	mine   int64
	// session stays open from one question to the next: a leader that is ended and its successor
	// are two backends that existed side by side, so a late end hits no successor.
	session *lockSession
	away    bool // the database did not answer: a standby is a precedence later once it does
	looked  time.Time
	seen    repository.Observation // the leader as it was seen, unchanged since
	since   time.Time
}

// waitForLock asks for the lock every Poll until it has it. While it asks it looks at the leader
// and ends one that stands still; it asks and ends nobody while this server may not lead; and it
// goes on after whatever failed. It answers the lock session, the refusal of another installation
// or of its own session's settings, ErrDeposed for a former leader another one replaced, or ctx's
// error.
func (l *Leader) waitForLock(ctx context.Context, mine int64) (*lockSession, error) {
	asking := &candidate{leader: l, mine: mine}
	var said string // the last reason told, so an outage emits one event, not one per attempt
	for {
		taken, pause, err := asking.step(ctx)
		switch {
		case taken:
			return asking.session, nil
		case err == nil:
		case ctx.Err() != nil:
			asking.drop()
			return nil, ctx.Err()
		// no later attempt changes these: the start fails, and says what to change
		case errors.Is(err, ErrForeignInstallation), errors.Is(err, ErrSessionSettings), errors.Is(err, database.ErrQuietSession),
			errors.Is(err, ErrDeposed):
			asking.drop()
			return nil, err
		default:
			asking.drop()
			asking.away = asking.away || errors.Is(err, errNoDatabase)
			if reason := err.Error(); reason != said {
				said = reason
				wideevent.FromContext(ctx).Err("leadership.standby_error", err)
				we := wideevent.Begin(l.options.Emitter, "leadership.standby")
				we.Err("leadership.error", err).Bool("degraded", true).Success()
				we.Emit()
			}
			// at most Retry, spread so the standbys do not come back at once
			pause = l.timing.Retry/2 + mathrand.N(l.timing.Retry/2+1) //nolint:gosec // G404: jitter
		}
		if err := sleep(ctx, pause); err != nil {
			asking.drop()
			return nil, err
		}
	}
}

// drop ends the lock session, and forgets what was seen: the server asks no longer.
func (c *candidate) drop() {
	if c.session != nil {
		_ = c.session.close() // the database ends it with the socket
		c.session = nil
	}
	c.seen = repository.Observation{}
}

// step asks once, looks at the leader when a look is due, and answers whether the lock was taken,
// else how long to wait before the next question.
func (c *candidate) step(ctx context.Context) (taken bool, pause time.Duration, err error) {
	leader := c.leader
	if c.session == nil {
		if err := c.open(ctx); err != nil {
			return false, 0, err
		}
	}
	err = c.query(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
		taken, err = leader.options.Repository.TryLock(ctx, connection)
		return err
	})
	if err != nil {
		return false, 0, err
	}
	if taken {
		// The dispatch counts its graces from here (B85): never before the lock.
		leader.noteAcquired()
		// once more with the lock in hand, before anything is raised
		if err := c.query(ctx, leader.ownInstallation); err != nil {
			return false, 0, err
		}
		if err := leader.stillCandidate(ctx, c.mine); err != nil {
			return false, 0, err
		}
		return true, 0, nil
	}
	if time.Since(c.looked) >= leader.timing.Look {
		c.looked = time.Now()
		ended, err := c.look(ctx)
		if err != nil || ended {
			return false, 0, err // after an end it asks at once
		}
	}
	return false, leader.timing.Poll*4/5 + mathrand.N(leader.timing.Poll/5+1), nil //nolint:gosec // G404: jitter
}

// open connects the lock session of a server that may lead.
func (c *candidate) open(ctx context.Context) error {
	leader := c.leader
	if err := leader.stillCandidate(ctx, c.mine); err != nil {
		return err
	}
	if c.away && c.mine == 0 {
		// the former leader is first after an outage of the database
		if err := sleep(ctx, leader.timing.Precedence); err != nil {
			return err
		}
	}
	c.away = false
	bounded, cancel := context.WithTimeout(ctx, leader.timing.LookBound)
	defer cancel()
	session, err := leader.openLock(bounded)
	if err != nil {
		return err
	}
	c.session, c.looked = session, time.Now()
	return c.query(ctx, leader.ownInstallation)
}

// query runs work on the lock session, bounded as a look.
func (c *candidate) query(ctx context.Context, work func(ctx context.Context, connection *pgx.Conn) error) error {
	bounded, cancel := context.WithTimeout(ctx, c.leader.timing.LookBound)
	defer cancel()
	return c.session.run(bounded, func(connection *pgx.Conn) error { return work(bounded, connection) })
}

// stillCandidate fails when this server may not lead now, or, for a former leader, another one
// raised the epoch.
func (l *Leader) stillCandidate(ctx context.Context, mine int64) error {
	if mine != 0 {
		if err := l.looking(ctx, l.ownEpoch); err != nil {
			return err
		}
	}
	return l.eligible(ctx)
}

// standing is what the leadership's goroutine last learnt of whether this server may lead, for
// whoever asks without asking the database itself.
type standing int32

const (
	standingUnknown   standing = iota // no schema check has succeeded, or the last one failed
	standingMayLead                   // the last look found nothing in the way
	standingForbidden                 // MayLead said no
	standingOutdated                  // a newer release migrated the database
)

// eligible fails when this server may not lead now: MayLead says so, or a newer release migrated
// the database, which an older one never leads. It keeps the answers for CouldLead.
func (l *Leader) eligible(ctx context.Context) error {
	if l.options.MayLead != nil && !l.options.MayLead() {
		l.standing.Store(int32(standingForbidden))
		return errIneligible
	}
	err := l.looking(ctx, database.RefuseNewerSchema)
	switch {
	case err == nil:
		l.standing.Store(int32(standingMayLead))
	case errors.Is(err, database.ErrSchemaNewer):
		l.standing.Store(int32(standingOutdated))
	default:
		l.standing.Store(int32(standingUnknown))
	}
	return err
}

// CouldLead says whether this server, which waits for its leadership, could take it over now
// (B164): a report of its own was committed within Timing.Stale, and at the leadership's last look
// MayLead, if set, agreed and the schema check succeeded and found no newer release. It answers
// what stands in the way. It asks nothing itself: any goroutine may call it, as often as it likes.
func (l *Leader) CouldLead() error {
	if !l.options.Standbys || !l.pace.committedWithin(l.timing.Stale) {
		return errNotReported
	}
	switch standing(l.standing.Load()) {
	case standingMayLead:
		return nil
	case standingForbidden:
		return errIneligible
	case standingOutdated:
		return database.ErrSchemaNewer
	default:
		return errUnchecked
	}
}

// look looks at the leader and ends a lock session that stood still (B162). It goes by what it has
// itself seen unchanged, by its own clock: no comparison of clocks. It answers whether it ended
// one, or why the server may not go on asking.
func (c *candidate) look(ctx context.Context) (ended bool, err error) {
	leader := c.leader
	var seen repository.Observation
	err = leader.stillCandidate(ctx, c.mine)
	if errors.Is(err, errIneligible) || errors.Is(err, database.ErrSchemaNewer) || errors.Is(err, ErrDeposed) {
		return false, err
	}
	if err == nil {
		err = leader.looking(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
			seen, err = leader.options.Repository.Observe(ctx, connection)
			return err
		})
	}
	if err != nil {
		c.seen = repository.Observation{} // nothing was seen: the count starts again
		return false, nil                 //nolint:nilerr // the next look tries again
	}
	if !same(seen, c.seen) {
		c.seen, c.since = seen, time.Now()
		return false, nil
	}
	// Only a lock session of this installation that took its role is ever ended: not
	// cmd/migrate's, not a server's without standbys, not one of another installation.
	if seen.HolderName == leader.name+lockRole || !leader.isLockSession(seen.HolderName) {
		return false, nil
	}
	raised := seen.HolderName == leader.prefix+seen.Process+lockRole
	still := leader.timing.Still
	switch {
	case !raised:
		still = leader.timing.StillUnraised
	case seen.ConfirmedAt.IsZero():
		still = leader.timing.StillUnconfirmed
	}
	// A database slow for the leader is slow for the standby too, and then nobody moves: the
	// patience counts from when this server's own database was last slow.
	from, fast := leader.pace.fastFrom(c.since)
	if !fast || time.Since(from) < still || !c.end(ctx, seen, raised) {
		return false, nil
	}
	c.seen = repository.Observation{}
	return true, nil
}

func same(a, b repository.Observation) bool {
	return a.Holder == b.Holder && a.HolderName == b.HolderName && a.Epoch == b.Epoch && a.Process == b.Process && a.ConfirmedAt.Equal(b.ConfirmedAt)
}

// isLockSession says whether name is a lock session's of this installation.
func (l *Leader) isLockSession(name string) bool {
	return len(name) == len(l.name)+len(lockRole) && name[:len(l.prefix)] == l.prefix && name[len(l.name):] == lockRole
}

// end claims the forced takeover, which also proves that this standby can commit, then ends the
// session seen; a holder that never raised the epoch leads nothing and needs no claim. It asks
// again right before the end whether this server may still lead: the claim may have taken long.
func (c *candidate) end(ctx context.Context, seen repository.Observation, raised bool) bool {
	leader := c.leader
	we := wideevent.Begin(leader.options.Emitter, "leadership.force")
	var won, ended bool
	var err error
	if raised {
		err = leader.reporter.run(ctx, leader.timing.ClaimBound, func(ctx context.Context, connection *pgx.Conn) (err error) {
			won, err = leader.options.Repository.Claim(ctx, connection, seen, leader.options.Process,
				repository.ClaimTimes{Cooldown: leader.timing.Cooldown, Abandoned: leader.timing.Abandoned})
			return err
		})
		if err == nil && !won {
			return false // another standby's claim, or one within the cooldown: nothing to tell each look
		}
	}
	if err == nil {
		err = leader.stillCandidate(ctx, c.mine)
	}
	if err == nil {
		// A server told to end meanwhile still learns, and tells, whether it ended one.
		err = leader.bounded(context.WithoutCancel(ctx), func(ctx context.Context, connection *pgx.Conn) (err error) {
			ended, err = leader.options.Repository.End(ctx, connection, seen, raised, leader.options.Process)
			return err
		})
	}
	we.String("leadership.ended_session", seen.HolderName).Int64("leadership.epoch", seen.Epoch).Bool("leadership.ended", ended)
	if err != nil {
		we.Err("leadership.error", fmt.Errorf("forced takeover: %w", err))
	}
	we.Bool("degraded", true).Success()
	we.Emit()
	return ended
}
