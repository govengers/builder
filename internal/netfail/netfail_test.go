package netfail_test

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/netfail"
)

// What net/http and crypto/tls report by their text alone: a wrong setting is told from a server
// that is away. An HTTP status line that was cut off is a lost connection, not another protocol.
func TestUnhealableKnowsFailuresByTheirText(t *testing.T) {
	t.Parallel()
	const broken = "net/http: HTTP/1.x transport connection broken: "
	testCases := map[string]bool{
		"http: server gave HTTP response to HTTPS client":       true,
		broken + `malformed HTTP response "SSH-2.0"`:            true,
		broken + `malformed HTTP status code "smtp"`:            true,
		broken + `malformed HTTP version "220-ready"`:           true,
		broken + `malformed HTTP response "H"`:                  false,
		broken + `malformed HTTP response "HTTP/1"`:             false,
		broken + `malformed HTTP response "HTTP/1.1"`:           false,
		broken + `malformed HTTP status code "20"`:              false,
		broken + `malformed HTTP status code ""`:                false,
		broken + `malformed HTTP version "HTTP/1."`:             false,
		"remote error: tls: protocol version not supported":     true,
		"tls: server selected unsupported protocol version 302": true,
		"remote error: tls: handshake failure":                  true,
		"remote error: tls: certificate required":               true,
		"remote error: tls: expired certificate":                true,
		"remote error: tls: internal error":                     false,
		"read: connection reset by peer":                        false,
		"EOF":                                                   false,
	}
	for text, unhealable := range testCases {
		require.Equal(t, unhealable, netfail.Unhealable(errors.New(text)), "%s", text)
	}
	require.True(t, netfail.Unhealable(&netfail.RedirectError{}))
	require.True(t, netfail.Unhealable(netfail.ErrProxyRefusal))
}

// An answer of success cut inside its JSON did not arrive whole, though nothing on the wire said
// how long it was; one that is whole, or no JSON at all, is left to its reader.
func TestAnAnswerCutInsideItsJSONIsInterrupted(t *testing.T) {
	t.Parallel()
	for body, cut := range map[string]bool{
		`{"run":`: true, `{"run":{"verdict":nu`: true, `{"run":{"verdict":null`: true,
		`{"run":{}}`: false, "<html>sign in</html>": false, "": false,
	} {
		answer := &http.Response{StatusCode: http.StatusCreated, ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}
		response, err := netfail.Transport(roundTrip(func(*http.Request) (*http.Response, error) { return answer, nil })).RoundTrip(&http.Request{})
		require.NoError(t, err)

		defer func() { _ = response.Body.Close() }()
		_, err = io.ReadAll(response.Body)

		var interrupted *netfail.InterruptedError
		require.Equal(t, cut, errors.As(err, &interrupted), "%q: %v", body, err)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (r roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return r(request) }

// So is a refusal cut short: the client of the API reads it without asking how it ended, and would
// take what is left for the server's word.
func TestARefusalCutShortIsInterrupted(t *testing.T) {
	t.Parallel()
	for body, cut := range map[string]bool{`{"code":"conf`: true, `{"code":"conflict"}`: false, "Bad Gateway": false, "": false} {
		answer := &http.Response{StatusCode: http.StatusConflict, Status: "409 Conflict", ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}

		response, err := netfail.Transport(roundTrip(func(*http.Request) (*http.Response, error) { return answer, nil })).RoundTrip(&http.Request{})

		var interrupted *netfail.InterruptedError
		require.Equal(t, cut, errors.As(err, &interrupted), "%q: %v", body, err)
		if !cut {
			read, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, body, string(read), "handed on as it came")
			require.NoError(t, response.Body.Close())
		}
	}
}
