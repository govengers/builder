package origin

import (
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/govengers/builder/internal/retryafter"
)

// outgoingRequest is what the relay sends beside the route: git's forwarded headers and body,
// or its own.
type outgoingRequest struct {
	header        http.Header
	body          io.Reader // nil: no body
	contentLength int64     // -1: unknown, sent chunked
	// limit bounds this exchange's answer apart from the session's bound; 0 sets none.
	limit int64
}

// exchange sends one request to the origin and answers the checked answer's body. The stall
// window runs from the moment the request goes out: an origin that accepts and never answers is
// cut like one that stops in the middle (B111). cancel ends the request; the caller holds it.
func (s *Session) exchange(ctx context.Context, cancel context.CancelFunc, route route, outgoing outgoingRequest) (*answerBody, error) {
	built := s.upstreamURL(route.path, route.query)
	watch := s.watch(cancel)
	var body io.Reader = http.NoBody
	if outgoing.body != nil {
		body = &uploadReader{reader: outgoing.body, watch: watch} // an upload in progress is no stall
	}
	request, err := http.NewRequestWithContext(ctx, route.method, built, body)
	if err != nil {
		watch.stop()
		return nil, fmt.Errorf("origin: build the request: %w", err)
	}
	request.ContentLength = outgoing.contentLength
	if outgoing.body == nil {
		request.ContentLength = 0
	}
	for name, values := range outgoing.header {
		request.Header[name] = values
	}
	s.authorize(request)
	response, err := s.relay.upstream.Do(request)
	if err != nil {
		watch.stop()
		if watch.stalled.Load() {
			return nil, s.refusal(ReasonStall, fmt.Sprintf("no answer for %s", s.relay.stallTimeout))
		}
		return nil, &UpstreamError{Err: err}
	}
	watch.reset() // the head is a sign of life
	if err := s.checkAnswer(response, route, built); err != nil {
		watch.stop()
		_ = response.Body.Close() // refused before reading
		return nil, err
	}
	return &answerBody{
		reader: &watchedReader{session: s, watch: watch, reader: response.Body, limit: outgoing.limit},
		body:   response.Body,
	}, nil
}

// checkAnswer is the relay's check of an answer's request, status and head.
func (s *Session) checkAnswer(response *http.Response, route route, built string) error {
	if response.Request != nil && response.Request.URL.String() != built {
		return s.refusal(ReasonRedirect, "the answer came from another URL")
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		return s.refusal(ReasonRedirect, fmt.Sprintf("the origin answered HTTP %d", response.StatusCode))
	}
	if response.StatusCode != http.StatusOK {
		after, _ := retryafter.Of(response.Header)
		return &StatusError{Status: response.StatusCode, RetryAfter: after}
	}
	if contentType := response.Header.Get("Content-Type"); !hasMediaType(contentType, route.answerType) {
		return s.refusal(route.wrongAnswer, "content type "+printable(contentType))
	}
	if encoding := response.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "identity") {
		return s.refusal(ReasonEncoding, "content encoding "+printable(encoding))
	}
	return nil
}

// hasMediaType compares a Content-Type with a media type, parameters and case aside, as git does.
func hasMediaType(contentType, want string) bool {
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && mediaType == want
}

// stallWatch cancels a request when no byte came for the stall window.
type stallWatch struct {
	timer   *time.Timer
	window  time.Duration
	stalled atomic.Bool
}

// watch starts the stall window of one request.
func (s *Session) watch(cancel context.CancelFunc) *stallWatch {
	watch := &stallWatch{window: s.relay.stallTimeout}
	watch.timer = time.AfterFunc(watch.window, func() {
		watch.stalled.Store(true)
		cancel()
	})
	return watch
}

func (w *stallWatch) reset() { w.timer.Reset(w.window) }
func (w *stallWatch) stop()  { w.timer.Stop() }

// uploadReader resets the stall window on every byte of the request that goes out: git's request
// body may take its time to arrive while the origin waits for it.
type uploadReader struct {
	reader io.Reader
	watch  *stallWatch
}

func (r *uploadReader) Read(buffer []byte) (int, error) {
	count, err := r.reader.Read(buffer)
	if count > 0 {
		r.watch.reset()
	}
	return count, err
}

// answerBody is an answer the relay reads, for git or for itself.
type answerBody struct {
	reader *watchedReader
	body   io.Closer
}

func (b *answerBody) Read(buffer []byte) (int, error) { return b.reader.Read(buffer) }

func (b *answerBody) close() {
	b.reader.watch.stop()
	_ = b.body.Close() // read to its end or abandoned on purpose
}

// watchedReader counts the session's answer bytes and its own, and resets the stall window on
// every byte. Its errors are a RefusalError (stall, bytes) or an UpstreamError, counted where
// they happen.
type watchedReader struct {
	session *Session
	watch   *stallWatch
	reader  io.Reader
	limit   int64
	read    int64
}

func (w *watchedReader) Read(buffer []byte) (int, error) {
	count, err := w.reader.Read(buffer)
	session := w.session
	if count > 0 {
		w.watch.reset()
		w.read += int64(count)
		if w.limit > 0 && w.read > w.limit {
			return 0, session.refusal(ReasonBytes, fmt.Sprintf("the listing passed %d bytes", w.limit))
		}
		if session.answerBytes.Add(int64(count)) > session.target.MaximumAnswerBytes {
			return 0, session.refusal(ReasonBytes, fmt.Sprintf("the answers passed %d bytes", session.target.MaximumAnswerBytes))
		}
	}
	switch {
	case err == nil || err == io.EOF:
		return count, err
	case w.watch.stalled.Load():
		return count, session.refusal(ReasonStall, fmt.Sprintf("no byte for %s", session.relay.stallTimeout))
	default:
		return count, &UpstreamError{Err: err}
	}
}

// refusal counts a refusal and returns it.
func (s *Session) refusal(reason Reason, detail string) *RefusalError {
	s.relay.metrics.refused(reason)
	return &RefusalError{Reason: reason, Detail: detail}
}

// boundedBody fails a request body read past its bound.
type boundedBody struct {
	reader    io.Reader
	remaining int64
	exceeded  bool
}

func (b *boundedBody) Read(buffer []byte) (int, error) {
	if b.remaining <= 0 {
		var probe [1]byte
		count, err := b.reader.Read(probe[:])
		if count > 0 {
			b.exceeded = true
			return 0, errOverBound
		}
		return 0, err
	}
	if int64(len(buffer)) > b.remaining {
		buffer = buffer[:b.remaining]
	}
	count, err := b.reader.Read(buffer)
	b.remaining -= int64(count)
	return count, err
}

var errOverBound = fmt.Errorf("origin: a request over its bound")
