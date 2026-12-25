package origin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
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

// serve answers git's requests to the session's URL. A request without the session's token is
// no request of its git: it is refused and counted, never the session's failure.
func (s *Session) serve(writer http.ResponseWriter, request *http.Request) {
	rest, ours := strings.CutPrefix(request.URL.Path, "/"+s.token+"/")
	if !ours {
		s.relay.metrics.refused(ReasonPath)
		http.Error(writer, "refused by the relay", http.StatusNotFound)
		return
	}
	switch {
	case request.Method == http.MethodGet && rest == "info/refs" && request.URL.RawQuery == advertisementRoute.query:
		s.forward(writer, request, advertisementRoute)
	case request.Method == http.MethodPost && rest == "git-upload-pack":
		if !hasMediaType(request.Header.Get("Content-Type"), requestType) {
			s.refuse(writer, ReasonContentType, "request content type "+printable(request.Header.Get("Content-Type")), http.StatusUnsupportedMediaType)
			return
		}
		s.forward(writer, request, uploadPackRoute)
	case isDumbPath(rest):
		s.refuse(writer, ReasonDumb, request.Method+" "+printable(rest), http.StatusForbidden)
	default:
		s.refuse(writer, ReasonPath, request.Method+" "+printable(rest), http.StatusNotFound)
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
	outgoing := outgoingRequest{header: http.Header{}, contentLength: -1}
	for _, name := range forwardedRequestHeaders {
		if value := request.Header.Get(name); value != "" {
			outgoing.header.Set(name, value)
		}
	}
	var body *boundedBody
	if route.method == http.MethodPost {
		body = &boundedBody{reader: request.Body, remaining: s.relay.maximumRequestBytes}
		outgoing.body = body
		if request.ContentLength >= 0 && request.ContentLength <= s.relay.maximumRequestBytes {
			outgoing.contentLength = request.ContentLength // a chunked request of git stays chunked
			// The transport reads once past the length. The origin may have answered by then, and
			// this server closed git's request with the answer's first bytes: the failed read would
			// drop the connection the answer comes on. So the body ends at its length.
			outgoing.body = io.LimitReader(body, request.ContentLength)
		}
	}
	answer, err := s.exchange(requestContext, cancel, route, outgoing)
	switch {
	case body != nil && body.exceeded:
		if answer != nil {
			answer.close()
		}
		s.fail(s.refusal(ReasonBytes, "a request of git over its bound"))
		http.Error(writer, "the request is over the relay's bound", http.StatusRequestEntityTooLarge)
		return
	case err != nil:
		s.failUnlessHungUp(request, err)
		http.Error(writer, "the origin's answer was refused or did not come", http.StatusBadGateway)
		return
	}
	defer answer.close()
	writer.Header().Set("Content-Type", route.answerType)
	writer.Header().Set("Cache-Control", "no-cache")
	writer.WriteHeader(http.StatusOK)
	if err := copyAnswer(requestContext, writer, answer); err != nil {
		s.failUnlessHungUp(request, err)
		// The status is sent; only a broken connection tells git that the answer is incomplete.
		panic(http.ErrAbortHandler)
	}
}

// errWriteToGit is an answer git no longer took.
var errWriteToGit = errors.New("origin: write to git")

// failUnlessHungUp records a request's failure as the session's, but not one that followed from
// git hanging up: its end of the answer closed, its request gone while the session was open, or
// the request cancelled by Close. Git ends for reasons of its own host, a full disk among them,
// and the origin is not at fault. Its caller closes the session as soon as git has ended, maybe
// before the hang-up reached the request's context.
func (s *Session) failUnlessHungUp(request *http.Request, err error) {
	cutByClose := s.closed.Load() && errors.Is(err, context.Canceled)
	if errors.Is(err, errWriteToGit) || cutByClose || request.Context().Err() != nil && s.ended() == nil {
		return
	}
	s.fail(err)
}

// copyAnswer streams an answer to git, flushing as it comes so that keepalives reach git too.
func copyAnswer(ctx context.Context, writer http.ResponseWriter, answer *answerBody) error {
	flusher, _ := writer.(http.Flusher)
	buffer := make([]byte, 64<<10)
	for {
		count, err := answer.Read(buffer)
		if count > 0 {
			if _, writeErr := writer.Write(buffer[:count]); writeErr != nil {
				return fmt.Errorf("%w: %w", errWriteToGit, writeErr)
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
