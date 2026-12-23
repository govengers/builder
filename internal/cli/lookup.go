// The reads `builder log` needs before it can follow. The run exists there, so they have the
// patience of a follow while the server is away.
package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/govengers/livewire/client"

	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
)

// lookUp runs read until it succeeds, fails for good, or the budget is spent.
func (l logVerb) lookUp(ctx context.Context, runID string, read func(context.Context) error) error {
	budget := patience.New(l.limits)
	lost := false
	for {
		started := time.Now()
		bounded, stop := budget.Bound(ctx)
		err := read(bounded)
		cut := budget.Over()
		stop()
		if err == nil {
			if lost {
				l.reporter.serverAnswers()
			}
			return nil
		}
		unanswered, again := lookupFailure(err)
		if !again || ctx.Err() != nil {
			return err
		}
		if unanswered && !lost {
			lost = true
			l.reporter.serverLost(runID, err, l.limits.WithDefaults().Patience)
		}
		wait, next := budget.Next(patience.Failure{Since: started, Unanswered: unanswered, Cause: err, Cut: cut})
		if next == nil {
			next = budget.Await(ctx, wait)
		}
		var spent *patience.SpentError
		if errors.As(next, &spent) {
			return fmt.Errorf("%w: %w", spent, spent.Cause)
		}
		if next != nil {
			return next
		}
	}
}

// lookupFailure says whether a failed read may be tried again, as a follow's handshake may, and
// whether the server gave no answer.
func lookupFailure(err error) (unanswered, again bool) {
	var refusal *client.Error
	if errors.As(err, &refusal) {
		switch refusal.Status {
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true, true
		}
		return false, refusal.Status == http.StatusTooManyRequests || refusal.Status >= http.StatusInternalServerError
	}
	// no answer (a transport failure or timeout), or one that stopped on its way. An answer that
	// was read whole and does not decode is neither.
	var (
		transport   net.Error
		interrupted *netfail.InterruptedError
	)
	away := (errors.As(err, &transport) || errors.As(err, &interrupted)) && !netfail.Unhealable(err)
	return away, away
}

// followAgain ends the error of a lookup whose budget was spent with the command to repeat.
func (l logVerb) followAgain(err error) string {
	var spent *patience.SpentError
	if !errors.As(err, &spent) {
		return ""
	}
	return "; follow it again with: " + l.again
}
