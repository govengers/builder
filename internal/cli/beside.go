package cli

import (
	"context"
	"errors"
	"net/http"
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
}

// beside makes send, and when its request was written and no answer came after secondAfter,
// makes it once more beside the first: a request held on its way to a server that is gone is
// answered by the one that took over, and nothing slow is cut off (B181). A ride sends one
// such second request at most, so a server that is slow because it is overloaded is not asked
// every few seconds. The first success wins and the other request is given up. A failure waits
// for the other request, unless it is the first one's refusal that both get alike; of two
// failures the first request's stands, since what became of it is what the ride must know. Only
// for requests under a ride: a run's request under its id, and reads.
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
		asked.Go(func() {
			got := answer[T]{first: first}
			got.err = recovering(func() (err error) {
				got.value, err = send(sending)
				return err
			})()
			answers <- got
		})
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
			if !got.first && held != nil {
				got = *held
			}
			return got.value, got.err
		}
	}
}

// claim takes the ride's one second request, unless it is gone or none may be sent any more.
func (s *second) claim() bool {
	return s.ended() == nil && s.spent.CompareAndSwap(false, true)
}

// alike says that a failure is a refusal of the request itself, which the other one of the two
// gets as well: not one of the moment, as a rate limit, a server's own failure or a request
// still running are.
func alike(err error) bool {
	var refusal *client.Error
	return errors.As(err, &refusal) && !client.IsNotReplayable(err) && refusal.Code != livewire.CodeInProgress &&
		refusal.Status >= http.StatusBadRequest && refusal.Status < http.StatusInternalServerError && refusal.Status != http.StatusTooManyRequests
}
