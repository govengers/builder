package cli

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/netfail"
)

// The table of what became of a failed attempt of a run's request. Only an attempt of unknown
// fate is looked for after an interrupt.
func TestWhatBecameOfAFailedRequest(t *testing.T) {
	t.Parallel()
	refusal := func(status int, code livewire.Code) error { return &client.Error{Status: status, Code: code} }
	transport := func(cause error) error {
		return &url.Error{Op: "Post", URL: "http://builder.example.com", Err: cause}
	}
	// decoded reads an answer of success as the generated client does, over netfail's transport.
	decoded := func(body string) error {
		answer := &http.Response{StatusCode: http.StatusCreated, ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}
		response, err := netfail.Transport(roundTrip(func(*http.Request) (*http.Response, error) { return answer, nil })).RoundTrip(&http.Request{})
		require.NoError(t, err)
		defer func() { _ = response.Body.Close() }()
		content, err := io.ReadAll(response.Body)
		if err != nil {
			return fmt.Errorf("the response was cut off: %w", err)
		}
		var into struct{}
		return fmt.Errorf("decode: %w", json.Unmarshal(content, &into))
	}
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	testCases := []struct {
		name string
		err  error
		sent bool
		fate fate
	}{
		{"a refusal", refusal(http.StatusForbidden, ""), true, answered},
		{"a conflict", refusal(http.StatusConflict, livewire.CodeConflict), true, answered},
		{"too many requests", refusal(http.StatusTooManyRequests, ""), true, answered},
		{"a server error", refusal(http.StatusInternalServerError, ""), true, answered},
		{"a paused server", refusal(http.StatusServiceUnavailable, ""), true, unknownFate},
		{"a proxy without its server", refusal(http.StatusBadGateway, ""), true, unknownFate},
		{"a proxy that gave up", refusal(http.StatusGatewayTimeout, ""), true, unknownFate},
		{"still running", refusal(http.StatusConflict, livewire.CodeInProgress), true, unknownFate},
		{"nothing connected", transport(refused), false, neverSent},
		{"a dial that hung", transport(context.DeadlineExceeded), false, neverSent},
		{"a request cut while it was written", transport(io.ErrClosedPipe), false, neverSent},
		{"no answer", transport(context.DeadlineExceeded), true, unknownFate},
		{"a connection closed for an answer", transport(io.EOF), true, unknownFate},
		{"a status line cut", transport(errors.New(`malformed HTTP status code "20"`)), true, unknownFate},
		{"a body cut", &netfail.InterruptedError{Cause: io.ErrUnexpectedEOF}, true, unknownFate},
		{"a body that ends early", decoded(`{"run":`), true, unknownFate},
		{"a body that ends in a literal", decoded(`{"run":{"verdict":nu`), true, unknownFate},
		{"a resend refused a replay", &client.Error{Status: http.StatusConflict, Code: livewire.CodeConflict, Fields: map[string]string{"idempotencyKey": livewire.NotReplayable}}, true, unknownFate},
		{"a page of something else", decoded(`<html>`), true, answered},
		{"a success that names no run", errNoRun, true, unknownFate},
		{"another protocol", transport(errors.New(`malformed HTTP response "SSH-2.0"`)), true, neverSent},
		{"a certificate demanded", transport(&net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")}), true, neverSent},
		{"a handshake that failed", transport(&tls.CertificateVerificationError{Err: errors.New("unknown")}), false, neverSent},
		{"a redirect", transport(&netfail.RedirectError{To: "https://builder.example.com"}), true, neverSent},
		{"a proxy that wants credentials", transport(netfail.ErrProxyRefusal), false, neverSent},
	}
	for _, testCase := range testCases {
		require.Equal(t, testCase.fate, fateOf(testCase.err, testCase.sent), testCase.name)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (r roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return r(request) }

// Retry-After is a number of seconds or a date (RES-003).
func TestTheWaitAServerAsksFor(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	longest := time.Duration(math.MaxInt64).Truncate(time.Second)
	for header, wait := range map[string]time.Duration{
		"3": 3 * time.Second, "0": 0, "-1": 0, "": 0, "soon": 0,
		// beyond what a duration holds: the longest one, never one that wrapped around
		"9999999999": longest, "99999999999999999999": longest, "-99999999999999999999": 0,
		now.Add(10 * time.Second).Format(http.TimeFormat): 10 * time.Second,
		now.Add(-time.Hour).Format(http.TimeFormat):       0,
	} {
		require.Equal(t, wait, askedWait(header, now), "%q", header)
	}
}
