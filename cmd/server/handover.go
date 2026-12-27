package main

import (
	"context"
	"time"

	"github.com/govengers/jobs"
	wideevent "github.com/govengers/wide-event-logger"
)

// The bounds of the drain of a server with standbys (B160): the next leader waits for this one's
// lock, so what is under way gets little time. handoverCut after the stop it is cut; a server
// that is still there handoverEnd after the stop is one too many: it ends itself, which frees the
// lock. An output that hangs holds that end lastWriteBound longer at most (B173).
const (
	handoverCut = 3 * time.Second
	handoverEnd = 4 * time.Second
	// handoverSlack is what the hand over leaves before handoverEnd for the rest of the stop.
	handoverSlack = 300 * time.Millisecond
)

// workerDrain is the job worker's own bound on a job under way at the server's stop. With standbys
// it never fires: the drain's cut ends the job first, or the process is gone.
func workerDrain(standbys bool) time.Duration {
	if standbys {
		return handoverEnd
	}
	return workerDrainTimeout
}

// boundByCut is the job worker's middleware that ends a job under way at the cut of a drain, with
// the requests and everything else that writes (B160). The job runs again, and the attempt it was
// cut in does not count.
func boundByCut(cut context.Context) jobs.Middleware {
	return func(next jobs.Handler) jobs.Handler {
		return func(ctx context.Context, claim *jobs.Claim) error {
			if cut.Err() != nil {
				return jobs.Snooze(0) // claimed before the cut, here after it
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(cut, cancel)()
			err := next(ctx, claim)
			if err != nil && cut.Err() != nil {
				return jobs.Snooze(0)
			}
			return err
		}
	}
}

// jobMiddleware is the job worker's middleware, outermost first. A server with standbys has a cut:
// its event is outside it, so a claim that came behind the cut has one too and a job cut short
// says how it was answered, snoozed and not failed.
func jobMiddleware(cut context.Context, fence, events jobs.Middleware) []jobs.Middleware {
	if cut == nil {
		return []jobs.Middleware{fence, events}
	}
	return []jobs.Middleware{events, boundByCut(cut), fence}
}

// work runs the job worker while the server leads, and says by f.jobs when it returned.
func (f *front) work(ctx context.Context, running *application) error {
	worked := make(chan struct{})
	defer close(worked)
	f.jobs.Store(&worked)
	return running.leader.WhileLeading(ctx, running.worker.Run)
}

// drainProgress is where a drain is, for the event of a last resort that overtakes it.
type drainProgress struct {
	stage   string
	started time.Time
	// waited is when the waiting for what was under way ended, 0 before; past handoverCut the
	// drain got its time late.
	waited time.Duration
}

// reached notes the drain's next stage.
func (f *front) reached(stage string) {
	if progress := f.drain.Load(); progress != nil {
		next := *progress
		next.stage = stage
		f.drain.Store(&next)
	}
}

// drainForStandby drains a server with standbys, up to the cut: it answers new requests 503 from
// now on, closes every socket, and waits for the requests and the jobs under way and for the
// sockets' closing until handoverCut, never longer than they take, and none of them holds the cut
// up. What is left then is reset. Only once it returned, every reset done, may the writers'
// context end: a handler whose work is cancelled can no longer end its answer as if it had done it.
func (f *front) drainForStandby(ctx context.Context, accepted *acceptedConnections, sockets socketCloser, handOver func(context.Context)) {
	f.lastResort = time.AfterFunc(handoverEnd, f.endNow)
	started := time.Now()
	f.drain.Store(&drainProgress{stage: "answers", started: started})
	f.SetDraining()
	we := wideevent.Begin(f.emitter, "shutdown.handover")
	defer we.Emit()
	bounded, cancel := context.WithTimeout(ctx, handoverCut)
	defer cancel()
	answered := accepted.answered()
	closed := make(chan error, 1)
	go func() { closed <- recovering(func() error { return sockets.Close(bounded) })() }()
	select {
	case <-answered:
	case <-bounded.Done():
	}
	f.reached("jobs")
	if running := f.jobs.Load(); running != nil {
		select {
		case <-*running:
		case <-bounded.Done():
		}
	}
	f.reached("sockets")
	switch err, ok := closedBy(bounded, closed); {
	case !ok:
		we.Bool("shutdown.sockets_unclosed", true).Bool("degraded", true)
	case err != nil:
		we.Err("shutdown.socket_error", err).Bool("degraded", true) // cut with the rest
	}
	f.drain.Store(&drainProgress{stage: "cut", started: started, waited: time.Since(started)})
	we.Int("shutdown.cut_connections", accepted.cut()).Int64("shutdown.in_flight_ms", time.Since(started).Milliseconds()).Success()
	// What was answered is all there is to hand over now; the last resort must not overtake it.
	last, stop := context.WithDeadline(ctx, started.Add(handoverEnd-handoverSlack))
	defer stop()
	f.reached("hand_over")
	handOver(last)
	f.reached("writers")
}

// closedBy waits for the sockets' closing until ctx ends, and answers its result and whether
// there is one: a result that is there counts, also when ctx has ended.
func closedBy(ctx context.Context, closed <-chan error) (error, bool) {
	select {
	case err := <-closed:
		return err, true
	default:
	}
	select {
	case err := <-closed:
		return err, true
	case <-ctx.Done():
		return nil, false
	}
}

// endNow ends a process whose drain did not: its end closes every connection, the lock's session
// with it, so nothing is written after the lock is free (B161, LAY-003).
func (f *front) endNow() {
	f.leave(handoverEnd)
}

// ended says that everything stopped and was released: the last resort is not needed.
func (f *front) ended() {
	if f.lastResort != nil {
		f.lastResort.Stop()
	}
}
