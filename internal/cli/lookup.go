// What the CLI rides out a server's absence with besides the follow of a log: the request of a
// run and the reads `builder log` needs before it can follow.
package cli

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/govengers/livewire/client"

	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
)

// ride is a row of attempts against a server that may be away: one patience.Budget decides how
// long it goes on.
type ride struct {
	limits patience.Limits
	// classify says whether a failed attempt may be tried again, and whether the server gave no
	// answer.
	classify func(error) (unanswered, again bool)
	// lost hears once of the failure the row goes on after, with how long it is tried.
	lost func(cause error, patience time.Duration)
	// quiet keeps lost to the failures without an answer.
	quiet bool
	// back hears of the success that follows a lost.
	back func()
	// open says whether a failed attempt, sent or not, may have taken effect all the same.
	open func(err error, sent bool) bool
	// searching hears once that the row goes on although it was to end, for at most recovery.
	searching func(recovery time.Duration)
	recovery  time.Duration
	// doubt bounds the certificates that do not verify, which the patience would outlast longer.
	doubt *netfail.Doubt
	// alone keeps every request of the row by itself; else one of them may get a second beside
	// it (see beside).
	alone bool
}

// connectGrace is how long an attempt without a connection goes on once its row was to end.
const connectGrace = time.Second

// run makes attempts, each on attempts, until one succeeds, fails for good, or the budget is
// spent. Once ctx ends, no attempt is made or waited for, unless one may have taken effect: then
// the row goes on for as long as attempts lasts, to learn what became of it. An attempt on its
// way is not cut, but one that has no connection connectGrace later. run answers whether an
// attempt may have taken effect.
func (r ride) run(ctx, attempts context.Context, attempt func(context.Context) error) (open bool, _ error) {
	budget := patience.New(r.limits)
	ending := &ending{ride: r}
	defer ending.watch(ctx, attempts)()
	if !r.alone {
		ending.second = &second{ended: ctx.Err}
	}
	told := false
	var answered *client.Error // the last refusal the row went on after
	for {
		started := time.Now()
		current, spent, err := ending.once(attempts, budget, attempt)
		if err == nil {
			r.answersAgain(told)
			return open, nil
		}
		if r.open != nil && r.open(err, current.sent.Load()) {
			open = true
			ending.mayHaveRun()
		}
		unanswered, again := r.classify(err)
		unverified := netfail.Unverified(err)
		if r.doubt.Over(unverified) || !again || attempts.Err() != nil {
			return open, err
		}
		errors.As(err, &answered) // leaves the earlier one where err is none
		waits := ctx
		if open {
			waits = attempts
		}
		if !told && ctx.Err() == nil && (unanswered || !r.quiet) {
			told = true
			r.lost(err, r.doubt.Patience(unverified, r.limits.WithDefaults().Patience))
		}
		failure := patience.Failure{Since: started, Unanswered: unanswered, Cause: err, Cut: spent, RetryAfter: time.Duration(current.asked.Load())}
		if err = pauseAfter(waits, budget, failure); err != nil {
			return open, keepingAnswer(err, answered)
		}
	}
}

// answersAgain says that the success followed a loss that was told.
func (r ride) answersAgain(told bool) {
	if told && r.back != nil {
		r.back()
	}
}

// ending is what a row does once it is to end: it says that it searches on, or cuts the attempt
// that has no connection.
type ending struct {
	ride ride
	// second is the row's one second request, nil for a row whose requests go alone.
	second *second

	mutex   sync.Mutex
	ended   bool // the row is over: nothing is said or cut any more
	toEnd   bool // ctx ended
	open    bool
	told    bool
	current *exchange
	cut     context.CancelFunc
}

// watch starts to watch ctx, when attempts may outlast it; the returned function ends the watch.
func (e *ending) watch(ctx, attempts context.Context) (stop func()) {
	if ctx == attempts {
		return func() {}
	}
	var later *time.Timer
	unwatch := context.AfterFunc(ctx, func() {
		e.mutex.Lock()
		defer e.mutex.Unlock()
		e.toEnd = true
		if e.open || (e.current != nil && e.current.connected.Load()) {
			e.say()
			return
		}
		later = time.AfterFunc(connectGrace, func() {
			e.mutex.Lock()
			defer e.mutex.Unlock()
			e.cutUnconnected()
		})
	})
	return func() {
		unwatch()
		e.mutex.Lock()
		defer e.mutex.Unlock()
		e.ended = true
		if later != nil {
			later.Stop()
		}
	}
}

// once makes one attempt within the budget, which the ending may cut, and answers what the
// transport learned of it and whether the budget ended meanwhile.
func (e *ending) once(attempts context.Context, budget *patience.Budget, attempt func(context.Context) error) (*exchange, bool, error) {
	bounded, stop := budget.Bound(attempts)
	defer stop()
	current := &exchange{second: e.second}
	carrying, cut := context.WithCancel(context.WithValue(bounded, exchangeKey{}, current))
	defer cut()
	e.mutex.Lock()
	e.current, e.cut = current, cut
	e.mutex.Unlock()
	err := attempt(carrying)
	return current, budget.Over(), err
}

func (e *ending) mayHaveRun() {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.open = true
	if e.toEnd {
		e.say()
	}
}

// cutUnconnected runs connectGrace after ctx ended, with the mutex held.
func (e *ending) cutUnconnected() {
	switch {
	case e.ended:
	case e.open || e.current.connected.Load():
		e.say()
	default:
		e.cut()
	}
}

// say tells once that the row searches on, with the mutex held.
func (e *ending) say() {
	if e.ended || e.told || e.ride.searching == nil {
		return
	}
	e.told = true
	e.ride.searching(e.ride.recovery)
}

// outlive answers a context that ends bound after ctx does.
func outlive(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	outliving, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(bound):
			cancel()
		case <-outliving.Done():
		}
	})
	return outliving, func() {
		stop()
		cancel()
	}
}

// exchange is what the transport learns of one attempt: whether it got a connection, whether its
// request was written whole, and the wait the answer asked for.
type exchange struct {
	connected, sent atomic.Bool
	// asked is the wait in nanoseconds; two requests of one attempt may answer at once.
	asked  atomic.Int64
	second *second
}

// anew forgets what the attempt carried on ctx learned, before it sends a second request: what
// the first one got through says nothing of it.
func anew(ctx context.Context) {
	if current, rides := ctx.Value(exchangeKey{}).(*exchange); rides {
		current.connected.Store(false)
		current.sent.Store(false)
		current.asked.Store(0)
	}
}

// exchangeKey is the context key under which an attempt carries its exchange to the transport.
type exchangeKey struct{}

// heeding answers base filling the exchange of the attempt a request belongs to: the generated
// client's errors carry neither how far a request came nor a header (RES-003).
func heeding(base http.RoundTripper) http.RoundTripper { return heed{base: base} }

type heed struct{ base http.RoundTripper }

func (h heed) RoundTrip(request *http.Request) (*http.Response, error) {
	current, rides := request.Context().Value(exchangeKey{}).(*exchange)
	if !rides {
		return h.base.RoundTrip(request)
	}
	request = request.WithContext(httptrace.WithClientTrace(request.Context(), &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { current.connected.Store(true) },
		WroteRequest: func(written httptrace.WroteRequestInfo) {
			if written.Err == nil {
				current.sent.Store(true)
			}
		},
	}))
	response, err := h.base.RoundTrip(request)
	if err == nil {
		// a wait one of two requests was asked for stands, whatever the other one answers
		if asked := askedWait(response.Header.Get("Retry-After"), time.Now()); asked > 0 {
			current.asked.Store(int64(asked))
		}
	}
	return response, err
}

// askedWait is the wait a Retry-After header asks for, in seconds or as a date; none for no such
// header or one that asks for no wait, the longest duration for one beyond it.
func askedWait(header string, now time.Time) time.Duration {
	// a number out of range comes back as the nearest one in range
	if seconds, err := strconv.Atoi(header); err == nil || errors.Is(err, strconv.ErrRange) {
		return time.Duration(max(0, min(int64(seconds), int64(math.MaxInt64/time.Second)))) * time.Second
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(at.Sub(now), 0)
	}
	return 0
}

// pauseAfter waits for the attempt after failure, within ctx, or answers why there is none: the
// budget is spent, or ctx ended.
func pauseAfter(ctx context.Context, budget *patience.Budget, failure patience.Failure) error {
	wait, err := budget.Next(failure)
	if err == nil {
		err = budget.Await(ctx, wait)
	}
	var spent *patience.SpentError
	switch {
	case errors.As(err, &spent):
		return fmt.Errorf("%w: %w", spent, spent.Cause)
	case err != nil:
		return fmt.Errorf("%w: %w", err, failure.Cause)
	}
	return nil
}

// keepingAnswer adds the server's last answer to the error of a row that ends on an attempt
// without one, such as one still open when the patience ran out: what the server said all along
// stays said.
func keepingAnswer(err error, answered *client.Error) error {
	var newest *client.Error
	if answered == nil || errors.As(err, &newest) {
		return err
	}
	return fmt.Errorf("%w; the server's last answer: %w", err, answered)
}

// lookUp runs read until it succeeds, fails for good, or the budget is spent.
func (l logVerb) lookUp(ctx context.Context, runID string, read func(context.Context) error) error {
	_, err := ride{
		limits:   l.limits,
		classify: l.lookupFailure,
		lost:     func(cause error, patience time.Duration) { l.reporter.serverLost(runID, cause, patience) },
		quiet:    true,
		back:     l.reporter.serverAnswers,
		doubt:    l.trust.Doubt(),
	}.run(ctx, ctx, read)
	return err
}

// lookupFailure says whether a failed read may be tried again, as a follow's handshake may, and
// whether the server gave no answer.
func (l logVerb) lookupFailure(err error) (unanswered, again bool) {
	var refusal *client.Error
	if errors.As(err, &refusal) {
		if noServer(refusal) {
			return true, true
		}
		return false, refusal.Status == http.StatusTooManyRequests || refusal.Status >= http.StatusInternalServerError
	}
	// an answer that was read whole and does not decode is neither away nor worth asking again
	away := noAnswer(l.trust, err)
	return away, away
}

// noServer is a refusal that says nobody serves: a proxy without its server, or a server paused.
func noServer(refusal *client.Error) bool {
	switch refusal.Status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// noAnswer is a transport failure or timeout, or an answer that stopped on its way, that a server
// which is back may not repeat (see netfail.Trust.Unhealable).
func noAnswer(trust *netfail.Trust, err error) bool {
	var (
		transport   net.Error
		interrupted *netfail.InterruptedError
	)
	return (errors.As(err, &transport) || errors.As(err, &interrupted)) && !trust.Unhealable(err)
}

// followAgain ends the error of a lookup whose budget was spent with the command to repeat.
func (l logVerb) followAgain(err error) string {
	var spent *patience.SpentError
	if !errors.As(err, &spent) {
		return ""
	}
	return "; follow it again with: " + l.again
}
