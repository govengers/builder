package pods

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// scripted is a TLS registry of one test: it answers each question of a manifest as the next step
// of its script says, and with the digest once the script is over.
type scripted struct {
	mutex sync.Mutex
	steps []func(http.ResponseWriter)
	asked int
}

func (s *scripted) ServeHTTP(writer http.ResponseWriter, _ *http.Request) {
	s.mutex.Lock()
	s.asked++
	var step func(http.ResponseWriter)
	if len(s.steps) > 0 {
		step, s.steps = s.steps[0], s.steps[1:]
	}
	s.mutex.Unlock()
	if step != nil {
		step(writer)
		return
	}
	writer.Header().Set("Docker-Content-Digest", digest)
}

func (s *scripted) questions() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.asked
}

func status(code int, header ...string) func(http.ResponseWriter) {
	return func(writer http.ResponseWriter) {
		for index := 0; index+1 < len(header); index += 2 {
			writer.Header().Set(header[index], header[index+1])
		}
		writer.WriteHeader(code)
	}
}

// broken closes the connection without an answer.
func broken(writer http.ResponseWriter) {
	connection, _, err := http.NewResponseController(writer).Hijack()
	if err == nil {
		_ = connection.Close()
	}
}

// ofScripted is a runtime on a registry of these steps, with short pauses, and the image there.
func ofScripted(t *testing.T, steps ...func(http.ResponseWriter)) (*Pods, *scripted, string) {
	t.Helper()
	script := &scripted{steps: steps}
	server := httptest.NewTLSServer(script)
	t.Cleanup(server.Close)
	runtime := lookup(t, server, nil)
	runtime.pause = time.Millisecond
	return runtime, script, strings.TrimPrefix(server.URL, "https://") + "/team/sandbox:1"
}

// A registry that limits, has something away before or behind it, or breaks the connection is
// asked again, and the lookup answers as if it had not.
func TestARegistryThatDoesNotAnswerForNowIsAskedAgain(t *testing.T) {
	t.Parallel()
	for name, step := range map[string]func(http.ResponseWriter){
		"429": status(http.StatusTooManyRequests), "502": status(http.StatusBadGateway), "503": status(http.StatusServiceUnavailable),
		"504": status(http.StatusGatewayTimeout), "a broken connection": broken,
	} {
		runtime, script, image := ofScripted(t, step, step)
		got, err := runtime.Digest(t.Context(), image)
		require.NoError(t, err, name)
		require.Equal(t, digest, got, name)
		require.Equal(t, 3, script.questions(), name)
	}
}

// A refused login, a missing image and every other answer are final at once.
func TestAFinalAnswerIsAskedOnce(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusInternalServerError} {
		runtime, script, image := ofScripted(t, status(code))
		_, err := runtime.Digest(t.Context(), image)
		require.Error(t, err, code)
		require.Equal(t, code == http.StatusNotFound, errors.Is(err, model.ErrImageMissing), code)
		require.Equal(t, 1, script.questions(), code)
	}
}

// A Retry-After is waited for where it fits the bound; where it does not, the lookup ends at once,
// asks no second time and names the time the registry gave.
func TestRetryAfterIsRespected(t *testing.T) {
	t.Parallel()
	runtime, script, image := ofScripted(t, status(http.StatusTooManyRequests, "Retry-After", "1"))
	began := time.Now()
	_, err := runtime.Digest(t.Context(), image)
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(began), time.Second)
	require.Equal(t, 2, script.questions())

	for header, bound := range map[string]time.Duration{"3600": time.Minute, "20": 2 * time.Second} {
		runtime, script, image = ofScripted(t, status(http.StatusTooManyRequests, "Retry-After", header))
		bounded, cancel := context.WithTimeout(t.Context(), bound)
		began = time.Now()
		_, err = runtime.Digest(bounded, image)
		cancel()
		require.ErrorContains(t, err, "answers 429 and asks to be left alone for", header)
		require.Less(t, time.Since(began), time.Second, header)
		require.Equal(t, 1, script.questions(), header)
	}
}

// The tries end within the caller's bound, with the registry's last answer as the reason.
func TestTheTriesEndWithinTheCallersBound(t *testing.T) {
	t.Parallel()
	steps := make([]func(http.ResponseWriter), 1000)
	for index := range steps {
		steps[index] = status(http.StatusTooManyRequests)
	}
	runtime, script, image := ofScripted(t, steps...)
	runtime.pause = 100 * time.Millisecond
	bounded, cancel := context.WithTimeout(t.Context(), 10*time.Second) // no try is cut on a busy host
	defer cancel()
	_, err := runtime.Digest(bounded, image)
	require.ErrorContains(t, err, "answers 429")
	require.Greater(t, script.questions(), 1)
	require.NoError(t, bounded.Err(), "it gives up before the bound, with the answer it has")
}

// Lookups of one image at once ask once; the answer serves for a while and then not; a failure
// serves nobody.
func TestOneAnswerServesTheLookupsOfAShortWhile(t *testing.T) {
	t.Parallel()
	runtime, script, image := ofScripted(t, status(http.StatusInternalServerError))
	_, err := runtime.Digest(t.Context(), image)
	require.Error(t, err)

	var parts sync.WaitGroup
	for range 8 {
		parts.Go(func() {
			got, err := runtime.Digest(t.Context(), image)
			assert.NoError(t, err)
			assert.Equal(t, digest, got)
		})
	}
	parts.Wait()
	require.Equal(t, 2, script.questions(), "the failed one and one for all eight")

	runtime.fresh = 0
	_, err = runtime.Digest(t.Context(), image)
	require.NoError(t, err)
	require.Equal(t, 3, script.questions())
}
