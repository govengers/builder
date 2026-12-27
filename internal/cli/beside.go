package cli

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
)

// secondAfter is how long a request that is safe to repeat waits for its answer before a second
// one is sent beside it.
const secondAfter = 5 * time.Second

// second is the one request a ride may send beside another.
type second struct {
	spent atomic.Bool
	// ended is the Err of the context the ride was to end with: no second request is sent once
	// it says why.
	ended func() error
}

// answer is what one of the two requests of beside came back with.
type answer[T any] struct {
	value T
	err   error
	first bool
	// mayHaveRun says that the request, which failed, may have taken effect all the same.
	mayHaveRun bool
}

// beside makes send, and when its request was written and no answer came after secondAfter,
// makes it once more beside the first: a request held on its way to a server that is gone is
// answered by the one that took over, and nothing slow is cut off (B181). A ride sends one
// such second request at most, so a server that is slow because it is overloaded is not asked
// every few seconds. The first success wins and the other request is given up. A failure waits
// for the other request, unless it is the first one's refusal that both get alike. Of two
// failures, whatever may still have made a run wins over whatever surely has not, and else the
// first request's stands. Only for requests under a ride: a run's request under its id, and
// reads.
func beside[T any](ctx context.Context, send func(context.Context) (T, error)) (T, error) {
	current, rides := ctx.Value(exchangeKey{}).(*exchange)
	if !rides || current.second == nil {
		return send(ctx)
	}
	sending, giveUp := context.WithCancel(ctx)
	var asked sync.WaitGroup
	// both requests have ended when beside returns: the exchange they fill is read after it
	defer asked.Wait()
	defer giveUp()
	answers := make(chan answer[T], 2)
	ask := func(first bool) {
		asked.Go(func() { answers <- request(sending, first, send) })
	}
	ask(true)
	open := 1
	due := time.NewTimer(secondAfter)
	defer due.Stop()
	var held *answer[T] // the failure that waits for the other request
	for {
		select {
		case <-due.C:
			switch {
			case !current.sent.Load(): // still dialling, which the raced dial sees to
				due.Reset(secondAfter)
			case current.second.claim():
				ask(false)
				open++
			}
		case got := <-answers:
			open--
			if got.err == nil || (got.first && alike(got.err)) {
				return got.value, got.err
			}
			if open > 0 {
				held = &got
				continue
			}
			if held != nil {
				got = telling(*held, got)
			}
			return got.value, got.err
		}
	}
}

// request makes one of the two requests and says what became of it.
func request[T any](ctx context.Context, first bool, send func(context.Context) (T, error)) answer[T] {
	got := answer[T]{first: first}
	var written atomic.Bool // of this request alone: the exchange says it of either
	own := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteRequest: func(wrote httptrace.WroteRequestInfo) {
		if wrote.Err == nil {
			written.Store(true)
		}
	}})
	got.err = recovering(func() (err error) {
		got.value, err = send(own)
		return err
	})()
	got.mayHaveRun = got.err != nil && fateOf(got.err, written.Load()) == unknownFate
	return got
}

// claim takes the ride's one second request, unless it is gone or none may be sent any more.
func (s *second) claim() bool {
	return s.ended() == nil && s.spent.CompareAndSwap(false, true)
}

// telling is the one of two failed requests whose failure the ride hears.
func telling[T any](one, other answer[T]) answer[T] {
	if !one.first {
		one, other = other, one
	}
	if other.mayHaveRun && !one.mayHaveRun {
		return other
	}
	return one
}

// alike says that a failure is a refusal of the request itself, which the other one of the two
// gets as well: not one of the moment, as a rate limit, a server's own failure or a request
// still running are.
func alike(err error) bool {
	var refusal *client.Error
	return errors.As(err, &refusal) && !client.IsNotReplayable(err) && refusal.Code != livewire.CodeInProgress &&
		refusal.Status >= http.StatusBadRequest && refusal.Status < http.StatusInternalServerError && refusal.Status != http.StatusTooManyRequests
}
