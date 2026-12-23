package pods

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// The pauses between the tries of a question a registry did not answer for now.
const (
	firstPause   = 500 * time.Millisecond
	longestPause = 8 * time.Second
)

// forNow are the statuses a registry answers for now only: it limits, or something before it or
// behind it is away. Every other answer is final, a refused login and a missing image among them.
var forNow = map[int]bool{
	http.StatusTooManyRequests: true, http.StatusBadGateway: true,
	http.StatusServiceUnavailable: true, http.StatusGatewayTimeout: true,
}

// do sends a request and reads its answer's body, within bodyLimit; every request of this package
// goes through it. All of them only read, so one the registry did not answer for now, by its
// status or by a connection that broke, is sent again after a pause: the registry's Retry-After
// where it names one, a doubling one otherwise. It ends with the last answer once the request's
// context would end before the next try, so at once where the registry asks to be left alone for
// longer than that: it is not asked inside that time.
func (p *Pods) do(request *http.Request) (answer, error) {
	ctx, pause, reason := request.Context(), p.pause, ""
	for tries := 1; ; tries++ {
		got, err := p.once(request)
		again := unanswered(got, err)
		if again == "" || ctx.Err() != nil {
			p.sayTries(request, tries, reason, got, err)
			return got, err
		}
		reason = again
		wait := pause
		if named, known := retryAfter(got.header); known {
			wait = max(named, p.pause)
		}
		if !waited(ctx, wait) {
			p.sayTries(request, tries, reason, got, err)
			return got, err
		}
		pause = min(2*pause, longestPause)
	}
}

// once sends a request once.
func (p *Pods) once(request *http.Request) (answer, error) {
	response, err := p.options.HTTP.Do(request)
	if err != nil {
		return answer{}, transportError{err}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, bodyLimit))
	if err := errors.Join(err, response.Body.Close()); err != nil {
		return answer{}, transportError{err}
	}
	return answer{status: response.StatusCode, header: response.Header, body: body}, nil
}

// unanswered says why a try is worth another, "" where its end is final.
func unanswered(got answer, err error) string {
	if err == nil {
		if forNow[got.status] {
			return "it answers " + strconv.Itoa(got.status)
		}
		return ""
	}
	var broken *net.OpError
	if errors.As(err, &broken) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return err.Error()
	}
	return ""
}

// retryAfter is the wait a Retry-After header names, in seconds or until a time.
func retryAfter(header http.Header) (time.Duration, bool) {
	value := header.Get("Retry-After")
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 && seconds < 1<<31 {
		return time.Duration(seconds) * time.Second, true
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(time.Until(at), 0), true
	}
	return 0, false
}

// leftAlone is what an error says of the time a registry asked for, "" where it asked for none.
func leftAlone(header http.Header) string {
	if named, known := retryAfter(header); known {
		return " and asks to be left alone for " + named.Round(time.Second).String()
	}
	return ""
}

// waited waits for pause; false, at once, where ctx ends before that, and where pause is longer
// than any lookup may take.
func waited(ctx context.Context, pause time.Duration) bool {
	if deadline, bounded := ctx.Deadline(); pause > lookupBound || bounded && time.Until(deadline) <= pause {
		return false
	}
	select {
	case <-time.After(pause):
		return true
	case <-ctx.Done():
		return false
	}
}

// sayTries emits one event for a request that was not answered at its first try: how often it was
// sent, why last, and whether it was answered in the end.
func (p *Pods) sayTries(request *http.Request, tries int, reason string, got answer, err error) {
	if reason == "" || p.options.Emitter == nil {
		return
	}
	we := wideevent.Begin(p.options.Emitter, "agent.registry_retry")
	defer we.Emit()
	we.String("registry.host", request.URL.Host).Int("registry.tries", tries).String("registry.reason", reason)
	switch {
	case unanswered(got, err) == "":
		we.Success()
	case err != nil:
		we.Bool("degraded", true).Failure(err)
	default:
		we.Bool("degraded", true).Failure(errors.New("it was not answered: " + reason))
	}
}
