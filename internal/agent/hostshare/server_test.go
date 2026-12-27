package hostshare_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/testprocess"
)

// objectsKey is the agent key the test server admits.
const objectsKey = "bld_the_agents_key_of_the_tests"

// remoteServer serves a data directory's repositories as the server's two routes do, with the real
// upload-pack. intercept, when set, answers a request instead (true) or lets it through.
type remoteServer struct {
	url       string
	intercept atomic.Pointer[func(writer http.ResponseWriter, request *http.Request) bool]
	requests  atomic.Int64
}

func serveObjects(t *testing.T, data string) *remoteServer {
	t.Helper()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 1 << 30})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	remote := &remoteServer{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		remote.requests.Add(1)
		if intercept := remote.intercept.Load(); intercept != nil && (*intercept)(writer, request) {
			return
		}
		serveUpload(repositories, writer, request)
	}))
	t.Cleanup(server.Close)
	remote.url = server.URL
	return remote
}

// sentWriter counts an answer's bytes: a failure after the first cuts the connection, as the
// server's controller does.
type sentWriter struct {
	http.ResponseWriter
	sent int
}

func (w *sentWriter) Write(data []byte) (int, error) {
	written, err := w.ResponseWriter.Write(data)
	w.sent += written
	w.ResponseWriter.(http.Flusher).Flush() //nolint:forcetypeassert // httptest's writer flushes
	return written, err
}

func serveUpload(repositories *git.Repositories, response http.ResponseWriter, request *http.Request) {
	writer := &sentWriter{ResponseWriter: response}
	rest, _ := strings.CutPrefix(request.URL.Path, "/api/v1/agents/objects/")
	name, route, _ := strings.Cut(rest, ".git/")
	project, err := uuid.Parse(name)
	user, key, _ := request.BasicAuth()
	switch {
	case user != "agent" || key != objectsKey:
		writer.WriteHeader(http.StatusUnauthorized)
		return
	case err != nil || request.Header.Get("Git-Protocol") != "version=2":
		writer.WriteHeader(http.StatusBadRequest)
		return
	}
	var serve func() error
	switch route {
	case "info/refs":
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		serve = func() error { return repositories.AdvertiseUpload(request.Context(), project, writer) }
	default:
		body := io.Reader(request.Body)
		if request.Header.Get("Content-Encoding") == "gzip" {
			if body, err = gzip.NewReader(request.Body); err != nil {
				writer.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		content, err := io.ReadAll(body)
		if err != nil || git.CheckFetchRequest(content) != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		serve = func() error {
			return repositories.UploadPack(request.Context(), project, bytes.NewReader(content), writer)
		}
	}
	err = serve()
	switch {
	case err != nil && writer.sent > 0:
		panic(http.ErrAbortHandler)
	case errors.Is(err, model.ErrNotFound):
		writer.WriteHeader(http.StatusNotFound)
	case errors.Is(err, model.ErrObjectsCollected):
		writer.WriteHeader(http.StatusServiceUnavailable)
	case err != nil:
		writer.WriteHeader(http.StatusInternalServerError)
	}
}

func (r *remoteServer) source(t *testing.T, key string) hostshare.Source {
	t.Helper()
	source, err := hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: r.url, Key: key})
	require.NoError(t, err)
	return source
}

// answerUploads answers every upload-pack request by answer, the advertisement passing through.
func (r *remoteServer) answerUploads(answer func(writer http.ResponseWriter)) {
	intercept := func(writer http.ResponseWriter, request *http.Request) bool {
		if request.Method != http.MethodPost {
			return false
		}
		_, _ = io.Copy(io.Discard, request.Body)
		answer(writer)
		return true
	}
	r.intercept.Store(&intercept)
}

// What the server or the way to it answers names the fetch's failure (B134).
func TestAFetchFromTheServerNamesWhatFailed(t *testing.T) {
	t.Parallel()
	status := func(code int) func(http.ResponseWriter) {
		return func(writer http.ResponseWriter) { writer.WriteHeader(code) }
	}
	cut := func(writer http.ResponseWriter) {
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		_, _ = writer.Write([]byte("000dpackfile\n"))
		writer.(http.Flusher).Flush() //nolint:forcetypeassert // httptest's writer flushes
		panic(http.ErrAbortHandler)
	}
	cases := []struct {
		name   string
		answer func(http.ResponseWriter)
		is     []error // none: a final failure
		after  time.Duration
	}{
		{name: "under maintenance", answer: func(writer http.ResponseWriter) {
			writer.Header().Set("Retry-After", "5") // not taken: a 503's (B164)
			writer.WriteHeader(http.StatusServiceUnavailable)
		}, is: []error{hostshare.ErrHeld, hostshare.ErrUnavailable}},
		{name: "a rate limit", answer: func(writer http.ResponseWriter) {
			writer.Header().Set("Retry-After", "7")
			writer.WriteHeader(http.StatusTooManyRequests)
		}, is: []error{hostshare.ErrHeld, hostshare.ErrUnavailable}, after: 7 * time.Second},
		{name: "a server error", answer: status(http.StatusInternalServerError), is: []error{hostshare.ErrUnavailable}},
		{name: "a gateway error", answer: status(http.StatusBadGateway), is: []error{hostshare.ErrUnavailable}},
		{name: "no such project", answer: status(http.StatusNotFound), is: []error{hostshare.ErrNoRepository}},
		{name: "a cut connection", answer: cut, is: []error{hostshare.ErrUnavailable}},
		{name: "a refused key", answer: status(http.StatusUnauthorized)},
		{name: "a refused request", answer: status(http.StatusRequestEntityTooLarge)},
	}
	for _, tried := range cases {
		t.Run(tried.name, func(t *testing.T) {
			t.Parallel()
			server := newServerOn(t, sourceServer, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			store := server.store(t)
			server.remote.answerUploads(tried.answer)

			_, err := store.Fetch(t.Context(), server.project, "run", commit)

			require.Error(t, err)
			require.False(t, hostshare.OfTheHost(err), "no failure of the server's counts against the host: %v", err)
			named := []error{hostshare.ErrHeld, hostshare.ErrUnavailable, hostshare.ErrNoRepository, hostshare.ErrCommitMissing}
			for _, sentinel := range named {
				require.Equal(t, slices.Contains(tried.is, sentinel), errors.Is(err, sentinel), "%v: %v", sentinel, err)
			}
			require.NotContains(t, err.Error(), objectsKey)
			require.Equal(t, tried.after, hostshare.RetryAfter(err), "%v", err)

			server.remote.intercept.Store(nil)
			_, err = store.Fetch(t.Context(), server.project, "run", commit)
			require.NoError(t, err, "the next try on the same store")
		})
	}
}

// A server that stays silent is cut after the stall window and ErrUnavailable (B134).
func TestASilentServerIsUnavailable(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, sourceServer, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	ended := make(chan struct{})
	server.remote.answerUploads(func(http.ResponseWriter) { <-ended })
	t.Cleanup(func() { close(ended) }) // before the server's Close
	source, err := hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: server.remote.url, Key: objectsKey, StallTimeout: 200 * time.Millisecond})
	require.NoError(t, err)

	_, err = server.storeWith(t, func(options *hostshare.Options) { options.Source = source }).Fetch(t.Context(), server.project, "run", commit)

	require.ErrorIs(t, err, hostshare.ErrUnavailable)
}

// A server that is not there, or that stops in the middle, is ErrUnavailable (B134).
func TestAServerThatCannotBeReachedIsUnavailable(t *testing.T) {
	t.Parallel()
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	server := newServerOn(t, sourceServer, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	source, err := hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: gone.URL, Key: objectsKey})
	require.NoError(t, err)

	_, err = server.storeWith(t, func(options *hostshare.Options) { options.Source = source }).Fetch(t.Context(), server.project, "run", commit)

	require.ErrorIs(t, err, hostshare.ErrUnavailable)
}

// The agent key reaches no git process: not its arguments, its environment or a configuration it
// writes (B134); and the agent's data directory holds nothing of the server's.
func TestTheKeyNeverReachesGit(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, sourceServer, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	directory := t.TempDir()
	recorded := filepath.Join(directory, "recorded")
	wrapper := filepath.Join(directory, "git")
	script := "#!/bin/sh\n{ echo \"$*\"; env; } >> '" + recorded + "'\nexec git \"$@\"\n"
	testprocess.WriteExecutable(t, wrapper, script)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git = wrapper })

	_, err := store.Fetch(t.Context(), server.project, "run", commit)

	require.NoError(t, err)
	content, err := os.ReadFile(recorded) //nolint:gosec // G304: a test's file
	require.NoError(t, err)
	require.Contains(t, string(content), "fetch --quiet", "the fetch was recorded")
	require.NotContains(t, string(content), objectsKey)
	require.NotContains(t, string(content), "YWdlbnQ6", "nor the basic credential's encoding")
	configuration, err := os.ReadFile(filepath.Join(store.GitDirectory(server.project), "config"))
	require.NoError(t, err)
	require.NotContains(t, string(configuration), objectsKey)
	require.NoDirExists(t, filepath.Join(server.agentData, "git"))
}

// A fetch from a server under a collection waits server-side; an agent that ends it first leaves
// no process.
func TestAFetchFromAHeldServerEndsWithItsContext(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, sourceServer, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	collection := server.lockExclusively(t)
	store := server.store(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	_, err := store.Fetch(ctx, server.project, "run", commit)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, collection.Close())
	_, err = store.Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)
}

// Concurrent fetches of several projects share the source and its relay.
func TestTheServerSourceServesProjectsAtOnce(t *testing.T) {
	t.Parallel()
	first := newServerOn(t, sourceServer, "sha1")
	second := first.another(t, "sha256")
	store := first.store(t)
	var group sync.WaitGroup
	failures := make([]error, 2)
	for index, server := range []*server{first, second} {
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		group.Go(func() { _, failures[index] = store.Fetch(t.Context(), server.project, "run", commit) })
	}
	group.Wait()
	require.NoError(t, failures[0])
	require.NoError(t, failures[1])
}

func TestAFetchsFailureDoesNotNameTheRelaysToken(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	remote := serveObjects(t, server.data)
	broken := func(writer http.ResponseWriter, _ *http.Request) bool {
		writer.WriteHeader(http.StatusInternalServerError)
		return true
	}
	remote.intercept.Store(&broken)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Source = remote.source(t, objectsKey) })

	we := wideevent.Begin(nil, "agent.execution")
	_, err := store.Fetch(wideevent.NewContext(t.Context(), we), server.project, "pin", commit)
	we.Err("fetch.error", err)

	require.ErrorIs(t, err, hostshare.ErrUnavailable)
	require.Contains(t, err.Error(), "unable to access 'http://127.0.0.1:", "git's words are kept")
	require.Contains(t, err.Error(), "/[withheld]/")
	require.NotRegexp(t, `[0-9a-f]{32}/`, fmt.Sprint(we.FieldsMap()), "nothing on the event names it")
}
