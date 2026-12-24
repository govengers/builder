package leadership

import (
	"context"
	"fmt"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/repository"
)

// guard asks after every check of the server's own storage whether it may still lead, from the
// moment it holds the lock and whatever else it does: an establishment or a pause that hangs on
// the disk holds it up no more than the check does.
func (l *Leader) guard(ctx context.Context, held *ownership) {
	defer func() {
		if recovered := recover(); recovered != nil { // CON-001
			l.lose(causeLockSession, fmt.Errorf("the guard of the storage panicked: %v", recovered))
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.options.Checked:
		}
		if l.handOver(ctx, held) {
			return
		}
	}
}

// handOver leaves the leadership of a server that may not lead any more (MayLead: its own storage
// failed) to a healthy standby, and answers whether it did: it marks the handover as a forced
// takeover is marked and ends its lock session. It runs nothing of the application, whose locks
// may be held over a call on the failed disk. With no healthy standby, or within the cooldown of
// the last mark, the server stays: a leader that serves badly is better than none. It says so once.
func (l *Leader) handOver(ctx context.Context, held *ownership) bool {
	if l.options.MayLead == nil || l.options.MayLead() {
		l.stayed = false
		return false
	}
	var won, well bool
	// not on the ownership's context: a pause that comes now must not leave the outcome unknown
	err := l.reporter.run(context.WithoutCancel(ctx), l.timing.ClaimBound, func(ctx context.Context, connection *pgx.Conn) (err error) {
		// asked again: the session may have been waited for, and the disk may be back
		if well = l.options.MayLead(); well {
			return nil
		}
		// a standby whose reports stopped is none to count on
		won, err = l.options.Repository.ClaimHandover(ctx, connection, l.Epoch(), l.options.Process, repository.Standbys{
			SessionPrefix: l.prefix, Cooldown: l.timing.Cooldown, Fresh: 2*l.timing.Report + l.timing.Fast,
		})
		return err
	})
	if well || (!won && l.stayed) {
		l.stayed = !well
		return false
	}
	l.stayed = !won
	// The lock first, then the word of it: the output may lie on the disk that failed.
	released := won && l.release(held)
	we := wideevent.Begin(l.options.Emitter, "leadership.handover")
	we.Int64("leadership.epoch", l.Epoch()).Bool("leadership.handed_over", released).Bool("degraded", true)
	if won && !released {
		we.String("leadership.released_by", "pause")
	}
	if err != nil {
		we.Err("leadership.error", fmt.Errorf("hand over: %w", err))
	}
	we.Success()
	we.Emit()
	return won
}

// release makes a claim that was won final: from here on this server neither resumes nor keeps the
// lock, and its process is to end. It then ends the lock session of held and answers true; a pause
// that took the ownership meanwhile ends that session itself, and release answers false.
func (l *Leader) release(held *ownership) bool {
	l.mutex.Lock()
	close(l.gone) // once: only the guard of one ownership at a time wins a claim
	mine := l.owner == held
	if mine {
		l.owner = nil
		l.abandonLocked()
		l.becomeLocked(StatePaused)
	}
	l.mutex.Unlock()
	l.metrics.pauses.WithLabelValues(causeHandOver).Inc()
	if l.options.HandedOver != nil {
		l.options.HandedOver() // first: the process ends even if what follows hangs
	}
	if !mine {
		return false
	}
	held.stop()
	held.lapse.Stop()
	<-held.done
	_ = held.session.close() // the database releases the lock with it
	held.confirming.Wait()   // on another session: it holds up no release
	return true
}

// handedOver says whether this server gave the leadership away.
func (l *Leader) handedOver() bool {
	select {
	case <-l.gone:
		return true
	default:
		return false
	}
}
