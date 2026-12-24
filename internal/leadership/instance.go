package leadership

import (
	"errors"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// The database may change its instance while the one before lives on: it answers every question,
// commits nothing, and nothing ends a connection to it (B160). Every session of the leader's own
// therefore knows its instance, and a report that was committed, which only the right instance can
// do, decides which one that is.

var (
	// errOtherInstance is a confirmation session on another instance than the drained one.
	errOtherInstance = errors.New("the confirmation session is on another instance than the drained one")
	// errInstanceGone is a claim cut after its raise: a report was committed on another instance.
	errInstanceGone = errors.New("the database is another instance than the one the epoch was raised on")
)

// follow gives up the lock session and the confirmation session where they are on another instance
// than instance, which committed a report: what waits or runs on them is cut, and a lock session a
// pause kept is closed. A server that leads does nothing: its confirmations decide.
func (l *Leader) follow(instance time.Time) {
	l.mutex.Lock()
	if l.admitted {
		l.mutex.Unlock()
		return
	}
	var kept *lockSession
	lock := l.latest.Load()
	gaveLock := lock != nil && !lock.givenUp() && !lock.instance.Equal(instance)
	if gaveLock {
		lock.giveUp()
		if l.kept == lock {
			kept, l.kept = l.kept, nil
		}
	}
	l.mutex.Unlock()
	gaveConfirmations := l.reporter.giveUpUnless(instance)
	if kept != nil {
		_ = kept.close() // the database ends it with the socket
	}
	if !gaveLock && !gaveConfirmations {
		return
	}
	we := wideevent.Begin(l.options.Emitter, "leadership.instance")
	we.Bool("leadership.gave_up_lock_session", gaveLock).Bool("leadership.gave_up_confirmation_session", gaveConfirmations)
	we.Bool("degraded", true).Success()
	we.Emit()
}
