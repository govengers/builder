package cli

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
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
	// final says that a failure is the server's answer, which no repeat changes.
	final func(error) bool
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
// every few seconds. The first answer wins and the other request is given up; a failure waits
// for the other request, unless it is the first request's final one. Only for requests under a
// ride: a run's request under its id, and reads.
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
	var failed *answer[T]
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
			if got.err == nil || (got.first && current.second.final(got.err)) {
				return got.value, got.err
			}
			if open > 0 {
				failed = &got
				continue
			}
			if failed != nil {
				got = telling(*failed, got, current.second.final)
			}
			return got.value, got.err
		}
	}
}

// claim takes the ride's one second request, unless it is gone or none may be sent any more.
func (s *second) claim() bool {
	return s.ended() == nil && s.spent.CompareAndSwap(false, true)
}

// telling is the answer of two failed requests that says more: the first request's failure,
// unless the second one heard the server's answer.
func telling[T any](one, other answer[T], final func(error) bool) answer[T] {
	if !one.first {
		one, other = other, one
	}
	if final(other.err) {
		return other
	}
	return one
}
