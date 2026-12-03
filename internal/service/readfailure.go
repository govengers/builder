package service

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/govengers/builder/internal/model"
)

// transientFailure says whether a failed statement of the record may succeed when tried again:
// the database or the way to it failed (a timeout, a dropped or refused connection, a rollback
// for serialisation or a deadlock, a shortage, a shutdown, a lock not available). An answer that
// refuses the statement itself, or a row that does not decode, fails the same way every time.
func transientFailure(err error) bool {
	var postgresError *pgconn.PgError
	if errors.As(err, &postgresError) {
		switch postgresError.SQLState()[:min(2, len(postgresError.SQLState()))] {
		case "08", "40", "53", "57", "58":
			return true
		}
		return postgresError.SQLState() == "55P03"
	}
	var networkError net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkError) || pgconn.Timeout(err) || pgconn.SafeToRetry(err) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// maximumUnread bounds the runs kept for another read; past it they are dropped for one
// resynchronisation, which reads every open run.
const maximumUnread = 1000

// readFailed handles a failed read of the record by the dispatcher. A run that is gone, or a
// server that stops, needs nothing. A transient failure keeps the runs, or the whole
// resynchronisation, for one retry timer with backoff that brings them back through
// handleChanges, ordered with whatever else changed (B71); a run read again while it waits is
// kept once. A permanent failure is reported (the event, a metric, readiness) and nothing is tried
// again: the runs stay as the record has them, queued runs queued, until a resynchronisation
// reads them.
func (d *Dispatcher) readFailed(ctx context.Context, err error, resync bool, ids ...uuid.UUID) {
	if ctx.Err() != nil || errors.Is(err, model.ErrNotFound) {
		return
	}
	if !transientFailure(err) {
		wideevent.FromContext(ctx).Bool("read.permanent", true)
		d.readFailures.Inc()
		d.mutex.Lock()
		d.unreadable = err
		d.mutex.Unlock()
		return
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.stopped {
		return
	}
	d.resyncLater = d.resyncLater || resync
	for _, id := range ids {
		d.unread[id] = true
	}
	if len(d.unread) > d.maximumUnread {
		clear(d.unread)
		d.resyncLater = true
	}
	if d.retryStop == nil {
		d.retryAttempt++
		d.retryStop = d.afterFunc(retryBackoff(d.retryAttempt), d.retryReads)
	}
}

// retryReads brings the runs whose read failed, and a resynchronisation that failed, back to
// handleChanges.
func (d *Dispatcher) retryReads() {
	d.mutex.Lock()
	for id := range d.unread {
		d.pending[id] = true
	}
	clear(d.unread)
	d.resync = d.resync || d.resyncLater
	d.resyncLater, d.retryStop = false, nil
	d.mutex.Unlock()
	d.signal()
}

// readsAnswered notes reads that all succeeded: the next failure waits the first backoff again.
func (d *Dispatcher) readsAnswered() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.retryStop == nil {
		d.retryAttempt = 0
	}
}
