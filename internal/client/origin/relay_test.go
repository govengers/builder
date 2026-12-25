package origin_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cgi" //nolint:gosec // G504 is about Go before 1.6.3; the tests serve git's http-backend with it
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/client/origin"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// gitCommand runs git with an empty configuration, as the server's own calls do.
func gitCommand(t *testing.T, directory string, arguments ...string) *exec.Cmd {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", arguments...)
	command.Dir = directory
	command.Env = []string{
		"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "LANG=C", "GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@example.com", "GIT_COMMITTER_NAME=a", "GIT_COMMITTER_EMAIL=a@example.com",
	}
	return command
}

func runGit(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	output, err := gitCommand(t, directory, arguments...).CombinedOutput()
	require.NoError(t, err, "git %v: %s", arguments, output)
	return strings.TrimSpace(string(output))
}

// bareOrigin is a bare repository with two branches, served below /project.git.
type bareOrigin struct {
	root   string // GIT_PROJECT_ROOT
	path   string // the bare repository
	main   string // main's commit
	branch string // feature's commit
}

func newBareOrigin(t *testing.T) *bareOrigin {
	t.Helper()
	work := t.TempDir()
	runGit(t, work, "init", "--quiet", "--initial-branch=main", ".")
	require.NoError(t, os.WriteFile(filepath.Join(work, "README"), []byte("first\n"), 0o600))
	runGit(t, work, "add", "README")
	runGit(t, work, "commit", "--quiet", "-m", "first")
	main := runGit(t, work, "rev-parse", "HEAD")
	runGit(t, work, "checkout", "--quiet", "-b", "feature")
	require.NoError(t, os.WriteFile(filepath.Join(work, "README"), []byte("second\n"), 0o600))
	runGit(t, work, "commit", "--quiet", "-am", "second")
	branch := runGit(t, work, "rev-parse", "HEAD")
	root := t.TempDir()
	path := filepath.Join(root, "project.git")
	runGit(t, root, "clone", "--quiet", "--bare", work, path)
	return &bareOrigin{root: root, path: path, main: main, branch: branch}
}

// smartHandler serves the origin through git's own http-backend, protocol version 2 included.
func (o *bareOrigin) smartHandler(t *testing.T) http.Handler {
	t.Helper()
	program, err := exec.LookPath("git")
	require.NoError(t, err)
	return &cgi.Handler{
		Path: program,
		Args: []string{"http-backend"},
		Env: []string{
			"GIT_PROJECT_ROOT=" + o.root, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=" + os.DevNull, "HOME=" + t.TempDir(),
		},
	}
}

func serve(t *testing.T, handler http.Handler) *url.URL {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL + "/project.git")
	require.NoError(t, err)
	return address
}

func newRelay(t *testing.T, options *origin.Options) *origin.Relay {
	t.Helper()
	if options.Upstream == nil {
		options.Upstream = &http.Client{Timeout: 30 * time.Second} // test origins listen on loopback
	}
	relay, err := origin.NewRelay(origin.AllowHTTP(options))
	require.NoError(t, err)
	return relay
}

func open(t *testing.T, relay *origin.Relay, target origin.Target) *origin.Session {
	t.Helper()
	if target.MaximumAnswerBytes == 0 {
		target.MaximumAnswerBytes = 64 << 20
	}
	session, err := relay.Open(t.Context(), target)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

// fetch fetches every branch of the session into a new bare repository with B111's restrictions
// of protocols, and returns the repository and git's error.
func fetch(t *testing.T, session *origin.Session) (string, error) {
	t.Helper()
	scratch := t.TempDir()
	runGit(t, scratch, "init", "--quiet", "--bare", "--template=", ".")
	output, err := gitCommand(t, scratch,
		"-c", "protocol.allow=never", "-c", "protocol.http.allow=always", "-c", "http.followRedirects=false",
		"-c", "fetch.unpackLimit=1", "-c", "http.lowSpeedLimit=1", "-c", "http.lowSpeedTime=60",
		"fetch", "--quiet", "--atomic", "--no-tags", "--no-write-fetch-head", session.URL(),
		"+refs/heads/*:refs/heads/*").CombinedOutput()
	if err != nil {
		return scratch, errors.New(string(output))
	}
	return scratch, nil
}

func TestGitFetchesThroughTheRelay(t *testing.T) {
	served := newBareOrigin(t)
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: serve(t, served.smartHandler(t))})

	scratch, err := fetch(t, session)
	require.NoError(t, err, "relay: %v", session.Failure())

	require.Equal(t, served.main, runGit(t, scratch, "rev-parse", "refs/heads/main"))
	require.Equal(t, served.branch, runGit(t, scratch, "rev-parse", "refs/heads/feature"))
	require.NoError(t, session.Close())
	require.Positive(t, session.AnswerBytes())
}

func TestADumbOnlyOriginIsRefusedBeforeGitWritesAnObject(t *testing.T) {
	served := newBareOrigin(t)
	runGit(t, served.path, "update-server-info")
	metrics, registry := newMetrics(t)
	session := open(t, newRelay(t, &origin.Options{Metrics: metrics}),
		origin.Target{URL: serve(t, http.StripPrefix("/project.git", http.FileServer(http.Dir(served.path))))})

	scratch, err := fetch(t, session)

	require.Error(t, err)
	objects, readErr := os.ReadDir(filepath.Join(scratch, "objects"))
	require.NoError(t, readErr)
	for _, entry := range objects {
		require.Contains(t, []string{"info", "pack"}, entry.Name(), "git wrote an object")
	}
	var refusal *origin.RefusalError
	require.ErrorAs(t, session.Close(), &refusal)
	require.Equal(t, origin.ReasonDumb, refusal.Reason)
	require.InDelta(t, 1, testutil.ToFloat64(registry.WithLabelValues("dumb")), 0)
}

func TestRequestsOutsideTheSmartProtocolAreRefused(t *testing.T) {
	served := newBareOrigin(t)
	address := serve(t, served.smartHandler(t))
	relay := newRelay(t, &origin.Options{})
	cases := []struct {
		method, path, contentType string
		status                    int
		reason                    origin.Reason
	}{
		{method: http.MethodGet, path: "info/refs", status: http.StatusForbidden, reason: origin.ReasonDumb},
		{method: http.MethodGet, path: "HEAD", status: http.StatusForbidden, reason: origin.ReasonDumb},
		{method: http.MethodGet, path: "objects/info/packs", status: http.StatusForbidden, reason: origin.ReasonDumb},
		{method: http.MethodGet, path: "info/refs?service=git-receive-pack", status: http.StatusForbidden, reason: origin.ReasonDumb},
		{method: http.MethodPost, path: "git-receive-pack", status: http.StatusNotFound, reason: origin.ReasonPath},
		{method: http.MethodPost, path: "git-upload-pack", contentType: "text/plain", status: http.StatusUnsupportedMediaType, reason: origin.ReasonContentType},
	}
	for _, test := range cases {
		t.Run(test.method+" "+test.path, func(t *testing.T) {
			session := open(t, relay, origin.Target{URL: address})
			request, err := http.NewRequestWithContext(t.Context(), test.method, session.URL()+test.path, strings.NewReader("0000"))
			require.NoError(t, err)
			if test.contentType != "" {
				request.Header.Set("Content-Type", test.contentType)
			}

			response := send(t, request)

			require.Equal(t, test.status, response.status)
			var refusal *origin.RefusalError
			require.ErrorAs(t, session.Close(), &refusal)
			require.Equal(t, test.reason, refusal.Reason)
		})
	}
}

func TestARequestWithoutTheTokenIsNoFailureOfTheSession(t *testing.T) {
	served := newBareOrigin(t)
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: serve(t, served.smartHandler(t))})
	other, err := url.Parse(session.URL())
	require.NoError(t, err)
	other.Path, other.RawQuery = "/not-the-token/info/refs", "service=git-upload-pack"

	response := get(t, other.String())

	require.Equal(t, http.StatusNotFound, response.status)
	_, err = fetch(t, session)
	require.NoError(t, err)
	require.NoError(t, session.Close(), "a stray request on loopback is not the fetch's failure")
}

func TestTheRelayAddsTheCredentialAndGitNeverSeesIt(t *testing.T) {
	served := newBareOrigin(t)
	smart := served.smartHandler(t)
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		user, token, ok := request.BasicAuth()
		if !ok || user != "builder" || token != "secret-token" {
			http.Error(writer, "authentication required", http.StatusUnauthorized)
			return
		}
		smart.ServeHTTP(writer, request)
	}))
	relay := newRelay(t, &origin.Options{})

	without := open(t, relay, origin.Target{URL: address})
	_, err := fetch(t, without)
	require.Error(t, err)
	var status *origin.StatusError
	require.ErrorAs(t, without.Close(), &status)
	require.Equal(t, http.StatusUnauthorized, status.Status)

	with := open(t, relay, origin.Target{URL: address, Credential: &origin.Credential{User: "builder", Token: "secret-token"}})
	scratch, err := fetch(t, with)
	require.NoError(t, err)
	require.Equal(t, served.main, runGit(t, scratch, "rev-parse", "refs/heads/main"))
	require.NotContains(t, with.URL(), "secret-token")
	require.NoError(t, with.Close())
}

func TestListRefsAsksTheOriginOnlyForThePrefixes(t *testing.T) {
	served := newBareOrigin(t)
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: serve(t, served.smartHandler(t))})

	refs, err := session.ListRefs(t.Context(), []string{"refs/heads/main"}, nil, 10)
	require.NoError(t, err)
	require.Equal(t, []origin.Ref{{Name: "refs/heads/main", ID: served.main}}, refs)

	all, err := session.ListRefs(t.Context(), []string{"refs/heads/"}, nil, 10)
	require.NoError(t, err)
	require.ElementsMatch(t, []origin.Ref{
		{Name: "refs/heads/main", ID: served.main},
		{Name: "refs/heads/feature", ID: served.branch},
	}, all)

	none, err := session.ListRefs(t.Context(), []string{"refs/heads/missing"}, nil, 10)
	require.NoError(t, err)
	require.Empty(t, none)
}

func TestListRefsRefusesAnOriginWithoutVersion2(t *testing.T) {
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		_, _ = io.WriteString(writer, "001e# service=git-upload-pack\n0000"+
			"003f0123456789012345678901234567890123456789 refs/heads/main\x00\n0000")
	}))
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})

	_, err := session.ListRefs(t.Context(), []string{"refs/heads/"}, nil, 10)

	require.ErrorIs(t, err, origin.ErrProtocol)
}

// trickle answers the advertisement in pieces with a pause between them.
func trickle(pieces int, pause time.Duration) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		writer.WriteHeader(http.StatusOK)
		for range pieces {
			_, _ = writer.Write([]byte("0005\x01")) // a keepalive's size
			writer.(http.Flusher).Flush()
			select {
			case <-time.After(pause):
			case <-request.Context().Done():
				return
			}
		}
	})
}

func TestKeepalivesAreNoStallButSilenceIs(t *testing.T) {
	relay := newRelay(t, &origin.Options{StallTimeout: 300 * time.Millisecond})

	steady := open(t, relay, origin.Target{URL: serve(t, trickle(6, 100*time.Millisecond))})
	response := get(t, steady.URL()+"info/refs?service=git-upload-pack")
	require.NoError(t, response.readErr)
	require.Len(t, response.body, 30)
	require.NoError(t, steady.Close())

	silent := open(t, relay, origin.Target{URL: serve(t, trickle(2, 2*time.Second))})
	response = get(t, silent.URL()+"info/refs?service=git-upload-pack")
	require.Error(t, response.readErr, "the relay breaks the connection of an answer it ended")
	var refusal *origin.RefusalError
	require.ErrorAs(t, silent.Close(), &refusal)
	require.Equal(t, origin.ReasonStall, refusal.Reason)
}

func TestTheAnswersOfASessionAreBounded(t *testing.T) {
	served := newBareOrigin(t)
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: serve(t, served.smartHandler(t)), MaximumAnswerBytes: 100})

	_, err := fetch(t, session)

	require.Error(t, err)
	var refusal *origin.RefusalError
	require.ErrorAs(t, session.Close(), &refusal)
	require.Equal(t, origin.ReasonBytes, refusal.Reason)
}

func TestAnAnswerWithAContentEncodingIsRefused(t *testing.T) {
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		writer.Header().Set("Content-Encoding", "gzip")
		_, _ = writer.Write([]byte{0x1f, 0x8b})
	}))
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})

	response := get(t, session.URL()+"info/refs?service=git-upload-pack")

	require.Equal(t, http.StatusBadGateway, response.status)
	var refusal *origin.RefusalError
	require.ErrorAs(t, session.Close(), &refusal)
	require.Equal(t, origin.ReasonEncoding, refusal.Reason)
}

func TestCompressedAndChunkedRequestsPassAsGitSentThem(t *testing.T) {
	var compressed bytes.Buffer
	gzipWriter := gzip.NewWriter(&compressed)
	_, _ = gzipWriter.Write(bytes.Repeat([]byte("0032have 0123456789012345678901234567890123456789\n"), 100))
	require.NoError(t, gzipWriter.Close())
	received := make(chan []byte, 1)
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if request.Header.Get("Content-Encoding") == "gzip" {
			received <- body
		}
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		_, _ = io.WriteString(writer, "0000")
	}))
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})

	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, session.URL()+"git-upload-pack",
		io.MultiReader(bytes.NewReader(compressed.Bytes()))) // no length: sent chunked
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	request.Header.Set("Content-Encoding", "gzip")
	response := send(t, request)

	require.Equal(t, http.StatusOK, response.status)
	require.Equal(t, compressed.Bytes(), <-received)
	require.NoError(t, session.Close())
}

func TestARequestOverItsBoundIsRefused(t *testing.T) {
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
	}))
	session := open(t, newRelay(t, &origin.Options{MaximumRequestBytes: 10}), origin.Target{URL: address})

	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, session.URL()+"git-upload-pack",
		strings.NewReader(strings.Repeat("x", 100)))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	response := send(t, request)

	require.Equal(t, http.StatusRequestEntityTooLarge, response.status)
	var refusal *origin.RefusalError
	require.ErrorAs(t, session.Close(), &refusal)
	require.Equal(t, origin.ReasonBytes, refusal.Reason)
}

func TestAnUnreachableOriginIsAnUpstreamError(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	address, err := url.Parse(server.URL + "/project.git")
	require.NoError(t, err)
	server.Close()
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})

	_, err = session.ListRefs(t.Context(), nil, nil, 10)

	var upstream *origin.UpstreamError
	require.ErrorAs(t, err, &upstream)
}

func TestClosingASessionEndsItsRequests(t *testing.T) {
	started := make(chan struct{})
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
		writer.WriteHeader(http.StatusOK)
		writer.(http.Flusher).Flush()
		close(started)
		<-request.Context().Done()
	}))
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, session.URL()+"info/refs?service=git-upload-pack", nil)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		response, err := (&http.Client{Timeout: 30 * time.Second}).Do(request)
		if err == nil {
			_, err = io.ReadAll(response.Body)
			_ = response.Body.Close()
			if err == nil && response.StatusCode != http.StatusOK {
				err = errors.New(response.Status)
			}
		}
		done <- err
	}()
	<-started

	_ = session.Close()

	select {
	case err := <-done:
		require.Error(t, err, "a request the close ended is refused or cut, never complete")
	case <-time.After(10 * time.Second):
		t.Fatal("a request outlived its session")
	}
}

// A git that ends for a fault of its own host is closed at once, and the relay may not have seen
// it hang up yet: what the close then cuts is not the origin's failure. One that the origin itself
// brought is, also where the relay sees it only after the close.
func TestWhatTheCloseCutIsNotTheOriginsFailure(t *testing.T) {
	// late answers only once the close has cancelled the request
	late := func(request *http.Request, answered chan<- struct{}, err error) error {
		close(answered)
		<-request.Context().Done()
		return err
	}
	for name, test := range map[string]struct {
		upstream func(request *http.Request, asked chan<- struct{}) (*http.Response, error)
		recorded error
	}{
		"before the head": {upstream: func(request *http.Request, asked chan<- struct{}) (*http.Response, error) {
			return nil, late(request, asked, context.Canceled)
		}},
		"in the answer": {upstream: func(request *http.Request, asked chan<- struct{}) (*http.Response, error) {
			return advertisement(request, func([]byte) (int, error) { return 0, late(request, asked, context.Canceled) }), nil
		}},
		"the origin had gone": {recorded: io.ErrUnexpectedEOF, upstream: func(request *http.Request, asked chan<- struct{}) (*http.Response, error) {
			return advertisement(request, func([]byte) (int, error) { return 0, late(request, asked, io.ErrUnexpectedEOF) }), nil
		}},
	} {
		t.Run(name, func(t *testing.T) {
			asked := make(chan struct{})
			upstream := upstreamFunc(func(request *http.Request) (*http.Response, error) { return test.upstream(request, asked) })
			address, err := url.Parse("http://example.com/project.git")
			require.NoError(t, err)
			session := open(t, newRelay(t, &origin.Options{Upstream: upstream}), origin.Target{URL: address})
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, session.URL()+"info/refs?service=git-upload-pack", nil)
			require.NoError(t, err)
			done := make(chan struct{})
			go func() {
				defer close(done)
				response, err := (&http.Client{Timeout: 30 * time.Second}).Do(request)
				if err == nil {
					_, _ = io.Copy(io.Discard, response.Body)
					_ = response.Body.Close()
				}
			}()
			<-asked

			failed := session.Close()

			<-done
			if test.recorded == nil {
				require.NoError(t, failed)
				return
			}
			require.ErrorIs(t, failed, test.recorded)
		})
	}
}

// advertisement is an origin's answer to info/refs whose bytes read brings.
func advertisement(request *http.Request, read readerFunc) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK, Request: request, Body: io.NopCloser(read),
		Header: http.Header{"Content-Type": {"application/x-git-upload-pack-advertisement"}},
	}
}

func TestNewRelayNeedsAnUpstream(t *testing.T) {
	_, err := origin.NewRelay(&origin.Options{})
	require.Error(t, err)
	_, err = origin.NewRelay(nil)
	require.Error(t, err)
	_, err = newRelay(t, &origin.Options{}).Open(context.Background(), origin.Target{URL: &url.URL{Scheme: "ssh", Host: "example.com"}, MaximumAnswerBytes: 1})
	require.Error(t, err)
}

func newMetrics(t *testing.T) (*origin.Metrics, *prometheus.CounterVec) {
	t.Helper()
	registry := prometheus.NewRegistry()
	metrics, err := origin.NewMetrics(registry, "builder")
	require.NoError(t, err)
	families, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	return metrics, origin.RefusalsOf(metrics)
}

// answer is a response read to its end.
type answer struct {
	status  int
	body    []byte
	readErr error
}

func get(t *testing.T, address string) answer {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, address, nil)
	require.NoError(t, err)
	return send(t, request)
}

func send(t *testing.T, request *http.Request) answer {
	t.Helper()
	response, err := (&http.Client{Timeout: 30 * time.Second}).Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	body, readErr := io.ReadAll(response.Body)
	return answer{status: response.StatusCode, body: body, readErr: readErr}
}

// upstreamFunc is an Upstream of a test's own.
type upstreamFunc func(request *http.Request) (*http.Response, error)

func (f upstreamFunc) Do(request *http.Request) (*http.Response, error) { return f(request) }

// readerFunc is an io.Reader of a test's own.
type readerFunc func(data []byte) (int, error)

func (f readerFunc) Read(data []byte) (int, error) { return f(data) }

// A transport reads once past a body's length, when the origin may have answered already and the
// relay's server has closed git's request: that read ends like the body, or the transport drops
// the connection the answer is still coming on ("use of closed network connection").
func TestTheRequestOfKnownLengthEndsThoughTheAnswerHasBegun(t *testing.T) {
	t.Parallel()
	past := make(chan error, 1)
	upstream := upstreamFunc(func(request *http.Request) (*http.Response, error) {
		if _, err := io.ReadFull(request.Body, make([]byte, request.ContentLength)); err != nil {
			return nil, err
		}
		answered := false
		answer := readerFunc(func(data []byte) (int, error) {
			if !answered {
				answered = true
				return copy(data, "first"), nil // the relay sends it on before it reads again
			}
			_, err := request.Body.Read(make([]byte, 1))
			past <- err
			return 0, io.EOF
		})
		header := http.Header{"Content-Type": {"application/x-git-upload-pack-result"}}
		return &http.Response{StatusCode: http.StatusOK, Header: header, Body: io.NopCloser(answer), Request: request}, nil
	})
	address, err := url.Parse("http://origin.example.com/project.git")
	require.NoError(t, err)
	session := open(t, newRelay(t, &origin.Options{Upstream: upstream}), origin.Target{URL: address})
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, session.URL()+"git-upload-pack", strings.NewReader("0000"))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-git-upload-pack-request")

	client := &http.Client{Transport: &http.Transport{}}
	t.Cleanup(client.CloseIdleConnections)
	response, err := client.Do(request)
	require.NoError(t, err)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())

	require.Equal(t, "first", string(body))
	require.Equal(t, io.EOF, <-past)
}
