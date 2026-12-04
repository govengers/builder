package origin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// route is one of the two requests the relay forwards.
type route struct {
	method      string
	path        string // below the origin's URL
	query       string
	answerType  string
	wrongAnswer Reason // what an answer of another content type means
}

var (
	advertisementRoute = route{
		method: http.MethodGet, path: "/info/refs", query: "service=git-upload-pack",
		answerType: advertisementType, wrongAnswer: ReasonDumb, // git falls back on any other type
	}
	uploadPackRoute = route{
		method: http.MethodPost, path: "/git-upload-pack",
		answerType: resultType, wrongAnswer: ReasonContentType,
	}
)

// dumbPaths are what git's dumb walker asks for below a repository's URL.
var dumbPaths = []string{"info/refs", "HEAD", "objects/", "info/", "packed-refs"}

// serve answers git's requests to the session's URL.
func (s *Session) serve(writer http.ResponseWriter, request *http.Request) {
	rest, ours := strings.CutPrefix(request.URL.Path, "/"+s.token+"/")
	if !ours {
		s.refuse(writer, ReasonPath, request.Method+" "+request.URL.Path, http.StatusNotFound)
		return
	}
	switch {
	case request.Method == http.MethodGet && rest == "info/refs" && request.URL.RawQuery == advertisementRoute.query:
		s.forward(writer, request, advertisementRoute)
	case request.Method == http.MethodPost && rest == "git-upload-pack":
		s.forward(writer, request, uploadPackRoute)
	case isDumbPath(rest):
		s.refuse(writer, ReasonDumb, request.Method+" "+rest, http.StatusForbidden)
	default:
		s.refuse(writer, ReasonPath, request.Method+" "+rest, http.StatusNotFound)
	}
}

func isDumbPath(rest string) bool {
	for _, path := range dumbPaths {
		if rest == path || strings.HasSuffix(path, "/") && strings.HasPrefix(rest, path) {
			return true
		}
	}
	return false
}

// forward sends git's request to the origin and streams the answer back while it counts.
func (s *Session) forward(writer http.ResponseWriter, request *http.Request, route route) {
	requestContext, cancel := context.WithCancel(request.Context()) // the session's, through BaseContext
	defer cancel()
	body := &boundedBody{reader: request.Body, remaining: s.relay.maximumRequestBytes}
	var upstreamBody io.Reader = http.NoBody
	if route.method == http.MethodPost {
		upstreamBody = body
	}
	upstream, err := http.NewRequestWithContext(requestContext, route.method, s.upstreamURL(route.path, route.query), upstreamBody)
	if err != nil {
		s.fail(fmt.Errorf("origin: build the request: %w", err))
		http.Error(writer, "relay failed", http.StatusBadGateway)
		return
	}
	if route.method == http.MethodPost && request.ContentLength >= 0 && request.ContentLength <= s.relay.maximumRequestBytes {
		upstream.ContentLength = request.ContentLength // a chunked request of git stays chunked
	}
	for _, name := range forwardedRequestHeaders {
		if value := request.Header.Get(name); value != "" {
			upstream.Header.Set(name, value)
		}
	}
	s.authorize(upstream)
	response, err := s.relay.upstream.Do(upstream) //nolint:bodyclose // closed by answer
	switch {
	case body.exceeded:
		s.refuse(writer, ReasonBytes, "a request of git over its bound", http.StatusRequestEntityTooLarge)
		return
	case err != nil:
		s.fail(&UpstreamError{Err: err})
		http.Error(writer, "the origin could not be reached", http.StatusBadGateway)
		return
	}
	s.answer(writer, response, route, cancel)
}

// answer checks the origin's answer and streams it to git.
func (s *Session) answer(writer http.ResponseWriter, response *http.Response, route route, cancel context.CancelFunc) {
	defer func() { _ = response.Body.Close() }() // read to its end or abandoned on purpose
	if err := s.checkAnswer(response, route); err != nil {
		s.fail(err)
		http.Error(writer, "the origin's answer was refused", http.StatusBadGateway)
		return
	}
	writer.Header().Set("Content-Type", route.answerType)
	writer.Header().Set("Cache-Control", "no-cache")
	writer.WriteHeader(http.StatusOK)
	if err := s.copyAnswer(response.Request.Context(), writer, s.watched(response.Body, cancel)); err != nil {
		s.fail(err)
		// The status is sent; only a broken connection tells git that the answer is incomplete.
		panic(http.ErrAbortHandler)
	}
}

// copyAnswer streams an answer to git, flushing as it comes so that keepalives reach git too.
func (s *Session) copyAnswer(ctx context.Context, writer http.ResponseWriter, reader *watchedReader) error {
	defer reader.stop()
	flusher, _ := writer.(http.Flusher)
	buffer := make([]byte, 64<<10)
	for {
		count, err := reader.Read(buffer)
		if count > 0 {
			if _, writeErr := writer.Write(buffer[:count]); writeErr != nil {
				return fmt.Errorf("origin: write to git: %w", writeErr)
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if errors.Is(err, io.EOF) {
			if ctx.Err() != nil { // an end the session's close caused is no complete answer
				return &UpstreamError{Err: ctx.Err()}
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// watchedReader counts the session's answer bytes and cancels the request when it stalls. Its
// errors are a RefusalError (stall, bytes) or an UpstreamError, counted where they happen.
type watchedReader struct {
	session *Session
	reader  io.Reader
	timer   *time.Timer
	stalled atomic.Bool
}

// watched wraps an answer's body; stop releases its timer.
func (s *Session) watched(body io.Reader, cancel context.CancelFunc) *watchedReader {
	watched := &watchedReader{session: s, reader: body}
	watched.timer = time.AfterFunc(s.relay.stallTimeout, func() {
		watched.stalled.Store(true)
		cancel()
	})
	return watched
}

func (w *watchedReader) Read(buffer []byte) (int, error) {
	count, err := w.reader.Read(buffer)
	session := w.session
	if count > 0 {
		w.timer.Reset(session.relay.stallTimeout)
		if session.answerBytes.Add(int64(count)) > session.target.MaximumAnswerBytes {
			return 0, session.refusal(ReasonBytes, fmt.Sprintf("the answers passed %d bytes", session.target.MaximumAnswerBytes))
		}
	}
	switch {
	case err == nil || errors.Is(err, io.EOF):
		return count, err
	case w.stalled.Load():
		return count, session.refusal(ReasonStall, fmt.Sprintf("no byte for %s", session.relay.stallTimeout))
	default:
		return count, &UpstreamError{Err: err}
	}
}

func (w *watchedReader) stop() {
	w.timer.Stop()
}

// refusal counts a refusal and returns it.
func (s *Session) refusal(reason Reason, detail string) *RefusalError {
	s.relay.metrics.refused(reason)
	return &RefusalError{Reason: reason, Detail: detail}
}

var errOverBound = errors.New("origin: over the answers' bound")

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
