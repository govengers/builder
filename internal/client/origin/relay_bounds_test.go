package origin_test

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/testprocess"
)

// silentBeforeHead accepts every request and never sends its head.
func silentBeforeHead() http.Handler {
	return http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		<-request.Context().Done()
	})
}

func TestSilenceBeforeTheHeadIsAStall(t *testing.T) {
	relay := newRelay(t, &origin.Options{StallTimeout: 300 * time.Millisecond})
	address := serve(t, silentBeforeHead())
	requests := map[string]func(session *origin.Session) error{
		"GET info/refs": func(session *origin.Session) error {
			response := get(t, session.URL()+"info/refs?service=git-upload-pack")
			if response.status != http.StatusBadGateway {
				return fmt.Errorf("status %d", response.status)
			}
			return nil
		},
		"POST git-upload-pack": func(session *origin.Session) error {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, session.URL()+"git-upload-pack", strings.NewReader("0000"))
			require.NoError(t, err)
			request.Header.Set("Content-Type", "application/x-git-upload-pack-request")
			if response := send(t, request); response.status != http.StatusBadGateway {
				return fmt.Errorf("status %d", response.status)
			}
			return nil
		},
		"ListRefs": func(session *origin.Session) error {
			_, err := session.ListRefs(t.Context(), []string{"refs/heads/"}, nil, 10)
			if err == nil {
				return fmt.Errorf("no error")
			}
			return nil
		},
	}
	for name, request := range requests {
		t.Run(name, func(t *testing.T) {
			session := open(t, relay, origin.Target{URL: address})
			began := time.Now()

			require.NoError(t, request(session))

			require.Less(t, time.Since(began), 5*time.Second, "cut by the stall window, not by a deadline")
			var refusal *origin.RefusalError
			require.ErrorAs(t, session.Close(), &refusal)
			require.Equal(t, origin.ReasonStall, refusal.Reason)
		})
	}
}

func TestARedirectIsNeverFollowedAndTheCredentialStaysWithTheOrigin(t *testing.T) {
	var reached atomic.Int64
	second := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		reached.Add(1)
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
	}))
	defer second.Close()
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				http.Redirect(writer, request, second.URL+request.URL.RequestURI(), status) //nolint:gosec // G710: the test origin redirects on purpose
			}))
			session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address, Credential: &origin.Credential{User: "u", Token: "t"}})

			_, err := session.ListRefs(t.Context(), nil, nil, 10)

			var refusal *origin.RefusalError
			require.ErrorAs(t, err, &refusal)
			require.Equal(t, origin.ReasonRedirect, refusal.Reason)
			require.Zero(t, reached.Load(), "no request reached the second server")
		})
	}
}

// redirectingUpstream follows a redirect itself, as a client the relay does not know might.
type redirectingUpstream struct{ to string }

func (u redirectingUpstream) Do(request *http.Request) (*http.Response, error) {
	followed := request.Clone(request.Context())
	followed.URL, _ = url.Parse(u.to)
	return (&http.Response{
		StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/x-git-upload-pack-advertisement"}},
		Body: io.NopCloser(strings.NewReader("")), Request: followed,
	}), nil
}

func TestAnAnswerFromAnotherURLIsRefused(t *testing.T) {
	relay := newRelay(t, &origin.Options{Upstream: redirectingUpstream{to: "https://elsewhere.example.com/x"}})
	session := open(t, relay, origin.Target{URL: &url.URL{Scheme: "https", Host: "example.com", Path: "/project.git"}})

	_, err := session.ListRefs(t.Context(), nil, nil, 10)

	var refusal *origin.RefusalError
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, origin.ReasonRedirect, refusal.Reason)
}

func TestOnlyAnHTTPSURLWithoutUserQueryOrFragmentIsATarget(t *testing.T) {
	strict, err := origin.NewRelay(&origin.Options{Upstream: &http.Client{Timeout: time.Second}})
	require.NoError(t, err)
	for _, address := range []string{
		"http://example.com/project.git", "ssh://example.com/project.git", "https://user:token@example.com/project.git",
		"https://example.com/project.git?x=1", "https://example.com/project.git?", "https://example.com/project.git#x", "https:///project.git",
	} {
		parsed, err := url.Parse(address)
		require.NoError(t, err)
		_, err = strict.Open(t.Context(), origin.Target{URL: parsed, MaximumAnswerBytes: 1})
		require.Error(t, err, address)
	}
	parsed, err := url.Parse("https://example.com/project.git")
	require.NoError(t, err)
	session, err := strict.Open(t.Context(), origin.Target{URL: parsed, MaximumAnswerBytes: 1})
	require.NoError(t, err)
	require.NoError(t, session.Close())
}

func TestAnEscapedPathOfTheOriginKeepsItsEscapes(t *testing.T) {
	seen := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		seen <- request.URL.EscapedPath()
		writer.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	address, err := url.Parse(server.URL + "/group%2Fproject.git")
	require.NoError(t, err)
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})

	_, _ = session.ListRefs(t.Context(), nil, nil, 10)

	require.Equal(t, "/group%2Fproject.git/info/refs", <-seen)
}

func TestAContentTypeWithParametersIsTheSmartType(t *testing.T) {
	served := newBareOrigin(t)
	smart := served.smartHandler(t)
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		recorder := httptest.NewRecorder()
		smart.ServeHTTP(recorder, request)
		for name, values := range recorder.Header() {
			writer.Header()[name] = values
		}
		writer.Header().Set("Content-Type", recorder.Header().Get("Content-Type")+"; charset=utf-8")
		writer.WriteHeader(recorder.Code)
		_, _ = writer.Write(recorder.Body.Bytes())
	}))
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})

	refs, err := session.ListRefs(t.Context(), []string{"refs/heads/main"}, nil, 10)

	require.NoError(t, err)
	require.Len(t, refs, 1)
}

// listingOrigin answers version 2's capabilities and an ls-refs of count refs, ignoring the
// prefixes as a server may.
func listingOrigin(count int) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet {
			writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
			_, _ = io.WriteString(writer, "000eversion 2\n000cls-refs\n0000")
			return
		}
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		for index := range count {
			line := fmt.Sprintf("%040x refs/heads/branch-%d\n", index, index)
			_, _ = fmt.Fprintf(writer, "%04x%s", len(line)+4, line)
		}
		_, _ = io.WriteString(writer, "0000")
	})
}

func TestTheListingIsBoundedInBytesAndInRefs(t *testing.T) {
	address := serve(t, listingOrigin(1000))

	small := open(t, newRelay(t, &origin.Options{MaximumListingBytes: 4 << 10}), origin.Target{URL: address})
	_, err := small.ListRefs(t.Context(), nil, nil, 10000)
	var refusal *origin.RefusalError
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, origin.ReasonBytes, refusal.Reason)

	few := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})
	_, err = few.ListRefs(t.Context(), nil, nil, 999)
	var tooMany *origin.TooManyRefsError
	require.ErrorAs(t, err, &tooMany)
	require.Equal(t, 999, tooMany.Maximum)

	selective := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})
	refs, err := selective.ListRefs(t.Context(), nil, func(name string) bool { return strings.HasSuffix(name, "-7") }, 1)
	require.NoError(t, err, "names the selection does not keep count against the bytes alone")
	require.Equal(t, []origin.Ref{{Name: "refs/heads/branch-7", ID: fmt.Sprintf("%040x", 7)}}, refs)

	enough := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: address})
	refs, err = enough.ListRefs(t.Context(), nil, nil, 1000)
	require.NoError(t, err)
	require.Len(t, refs, 1000)
}

func TestListRefsKeepsOnlyTheAskedPrefixesWhateverTheOriginSends(t *testing.T) {
	session := open(t, newRelay(t, &origin.Options{}), origin.Target{URL: serve(t, listingOrigin(20))})

	refs, err := session.ListRefs(t.Context(), []string{"refs/heads/branch-1"}, nil, 11)

	require.NoError(t, err)
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.Name)
	}
	require.ElementsMatch(t, []string{
		"refs/heads/branch-1", "refs/heads/branch-10", "refs/heads/branch-11", "refs/heads/branch-12",
		"refs/heads/branch-13", "refs/heads/branch-14", "refs/heads/branch-15", "refs/heads/branch-16", "refs/heads/branch-17",
		"refs/heads/branch-18", "refs/heads/branch-19",
	}, names, "the matching ones only, the others not counted against maximumRefs")
	_, err = session.ListRefs(t.Context(), nil, nil, 0)
	require.Error(t, err)
}

// flushingBackend runs git's http-backend as CGI and flushes every read of its output, so the
// keepalives upload-pack sends while it prepares a pack reach the relay as they come (net/http/cgi
// buffers them). keepAlive is uploadpack.keepAlive in seconds; preparation is how long the pack's
// preparation takes.
func flushingBackend(t *testing.T, served *bareOrigin, keepAlive int, preparation time.Duration) http.Handler {
	t.Helper()
	directory := t.TempDir()
	hook := filepath.Join(directory, "slow-pack-objects")
	testprocess.WriteExecutable(t, hook, fmt.Sprintf("#!/bin/sh\nsleep %g\nexec \"$@\"\n", preparation.Seconds()))
	configuration := filepath.Join(directory, "gitconfig")
	require.NoError(t, os.WriteFile(configuration, fmt.Appendf(nil, "[uploadpack]\n\tpackObjectsHook = %s\n\tkeepAlive = %d\n", hook, keepAlive), 0o600))
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		command := exec.CommandContext(request.Context(), "git", "http-backend") //nolint:gosec // G702: a fixed command; the request goes into its environment as CGI says
		command.Env = []string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + directory, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + configuration,
			"GIT_PROJECT_ROOT=" + served.root, "GIT_HTTP_EXPORT_ALL=1", "GATEWAY_INTERFACE=CGI/1.1", "REMOTE_ADDR=127.0.0.1",
			"REQUEST_METHOD=" + request.Method, "PATH_INFO=" + request.URL.Path, "QUERY_STRING=" + request.URL.RawQuery,
			"CONTENT_TYPE=" + request.Header.Get("Content-Type"), "CONTENT_LENGTH=" + strconv.Itoa(len(body)),
			"HTTP_GIT_PROTOCOL=" + request.Header.Get("Git-Protocol"), "HTTP_CONTENT_ENCODING=" + request.Header.Get("Content-Encoding"),
		}
		command.Stdin = bytes.NewReader(body)
		output, err := command.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, command.Start())
		defer func() { _ = command.Wait() }()
		reader := bufio.NewReader(output)
		head, err := textproto.NewReader(reader).ReadMIMEHeader()
		if err != nil {
			http.Error(writer, err.Error(), http.StatusInternalServerError)
			return
		}
		status := http.StatusOK
		if line := head.Get("Status"); line != "" {
			status, _ = strconv.Atoi(strings.Fields(line)[0])
		}
		for name, values := range head {
			if name != "Status" {
				writer.Header()[name] = values
			}
		}
		writer.WriteHeader(status)
		buffer := make([]byte, 32<<10)
		for {
			count, err := reader.Read(buffer)
			if count > 0 {
				_, _ = writer.Write(buffer[:count])
				writer.(http.Flusher).Flush()
			}
			if err != nil {
				return
			}
		}
	})
}

// upload-pack's keepalives, one a second, keep a fetch whose pack takes longer than the stall
// timeout to prepare alive; the same preparation without them is a stall. The stall timeout is four
// keepalives long: a loaded host delays a keepalive through upload-pack, http-backend's pipe and the
// relay's reader by up to seconds, and at twice the interval such a delay alone failed the fetch.
func TestUploadPacksKeepalivesAreNoStallButItsSilenceIs(t *testing.T) {
	t.Parallel()
	served := newBareOrigin(t)
	relay := newRelay(t, &origin.Options{StallTimeout: 4 * time.Second})

	// Both wait a preparation out: side by side.
	t.Run("keepalives", func(t *testing.T) {
		t.Parallel()
		alive := open(t, relay, origin.Target{URL: serve(t, flushingBackend(t, served, 1, 6*time.Second))})
		scratch, err := fetch(t, alive)
		require.NoError(t, err, "relay: %v", alive.Failure())
		require.Equal(t, served.main, runGit(t, scratch, "rev-parse", "refs/heads/main"))
		require.NoError(t, alive.Close())
	})
	t.Run("silence", func(t *testing.T) {
		t.Parallel()
		silent := open(t, relay, origin.Target{URL: serve(t, flushingBackend(t, served, 0, 6*time.Second))})
		_, err := fetch(t, silent)
		require.Error(t, err)
		var refusal *origin.RefusalError
		require.ErrorAs(t, silent.Close(), &refusal)
		require.Equal(t, origin.ReasonStall, refusal.Reason)
	})
}

func TestASlowUploadOfGitsRequestIsNoStall(t *testing.T) {
	address := serve(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		_, _ = io.WriteString(writer, "0000")
	}))
	session := open(t, newRelay(t, &origin.Options{StallTimeout: 300 * time.Millisecond}), origin.Target{URL: address})
	reader, writer := io.Pipe()
	go func() {
		for range 6 {
			_, _ = writer.Write([]byte("0004"))
			time.Sleep(100 * time.Millisecond)
		}
		_ = writer.Close()
	}()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, session.URL()+"git-upload-pack", reader)
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-git-upload-pack-request")

	response := send(t, request)

	require.Equal(t, http.StatusOK, response.status, "relay: %v", session.Failure())
	require.NoError(t, session.Close())
}
