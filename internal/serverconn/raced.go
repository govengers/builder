package serverconn

import (
	"context"
	"net"
	"time"
)

// DialContext is net.Dialer's.
type DialContext = func(ctx context.Context, network, address string) (net.Conn, error)

// dialAgainAfter is how long a raced dial waits for a connection before it starts another
// attempt beside the ones on their way.
const dialAgainAfter = 2 * time.Second

// Raced is dialer's DialContext that, while no attempt is connected, starts another one every
// 2 s beside those on their way, and answers the first that connects. Behind a name with
// several pods a new attempt draws again, so one that hangs on a dead pod costs seconds. No
// attempt is given up before the dialer's own limit or ctx's, which bounds the whole dial.
func Raced(dialer *net.Dialer) DialContext {
	return raced(dialer.DialContext, dialer.Timeout, dialAgainAfter)
}

func raced(dial DialContext, limit, every time.Duration) DialContext {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		if limit > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, limit)
			defer cancel()
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel() // gives up the attempts that lost
		running := &race{results: make(chan dialled), over: make(chan struct{})}
		defer close(running.over)
		attempt := func() {
			running.start(func() (net.Conn, error) { return dial(ctx, network, address) })
		}
		attempt()
		return running.first(ctx, every, attempt)
	}
}

// race is the attempts of one raced dial.
type race struct {
	results chan dialled
	over    chan struct{} // closed once nobody takes a result any more
	started int
	pending int
}

// dialled is what one attempt ended with.
type dialled struct {
	attempt    int // from 0, in the order of their start
	connection net.Conn
	err        error
}

func (r *race) start(dial func() (net.Conn, error)) {
	attempt := r.started
	r.started++
	r.pending++
	go func() {
		connection, err := dial()
		select {
		case r.results <- dialled{attempt, connection, err}:
		case <-r.over:
			if connection != nil {
				_ = connection.Close() // another attempt won
			}
		}
	}()
}

// first answers the first attempt that connects, starting another one every while ctx lasts, or,
// once none is on its way, the failure of the oldest one that failed: it had the longest to
// get through, and what a later one met need not be what keeps the server away.
func (r *race) first(ctx context.Context, every time.Duration, attempt func()) (net.Conn, error) {
	again := time.NewTicker(every)
	defer again.Stop()
	var failed *dialled
	for {
		select {
		case <-again.C:
			if ctx.Err() == nil {
				attempt()
			}
		case got := <-r.results:
			if got.err == nil {
				return got.connection, nil
			}
			if failed == nil || got.attempt < failed.attempt {
				failed = &got
			}
			if r.pending--; r.pending == 0 {
				return nil, failed.err
			}
		}
	}
}
