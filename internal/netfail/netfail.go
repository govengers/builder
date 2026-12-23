// Package netfail tells apart the network failures of a request.
package netfail

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Unhealable says whether a failure without an answer proves a setting wrong rather than a
// server away: a name that does not resolve, or a TLS handshake that failed (a certificate the
// CLI does not trust or that names another host, a server that speaks no TLS or no version of it
// the CLI does, an alert that refuses it), a redirect, a server that does not speak HTTP, or a
// proxy that refuses the tunnel.
// A retry would only hide a mistyped server URL for the whole time a request is tried again.
func Unhealable(err error) bool {
	var (
		dnsError           *net.DNSError
		certificateError   *tls.CertificateVerificationError
		unknownAuthority   x509.UnknownAuthorityError
		hostnameError      x509.HostnameError
		invalidCertificate x509.CertificateInvalidError
		recordHeaderError  tls.RecordHeaderError
		alertError         tls.AlertError
		redirect           *RedirectError
	)
	return (errors.As(err, &dnsError) && dnsError.IsNotFound) ||
		knownByText(err) ||
		otherProtocol(err) || errors.As(err, &redirect) || errors.Is(err, ErrProxyRefusal) ||
		errors.As(err, &certificateError) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameError) || errors.As(err, &invalidCertificate) ||
		errors.As(err, &recordHeaderError) || errors.As(err, &alertError)
}

// byTextAlone are the unhealable failures that crypto/tls and net/http give no type of their own:
// no common version, and the alerts by which a server refuses a handshake for good.
var byTextAlone = []string{
	"server gave HTTP response to HTTPS client",
	"tls: server selected unsupported protocol version",
	"remote error: tls: protocol version not supported",
	"remote error: tls: handshake failure",
	"remote error: tls: certificate required",
	"remote error: tls: bad certificate",
	"remote error: tls: unknown certificate",
	"remote error: tls: expired certificate",
	"remote error: tls: revoked certificate",
	"remote error: tls: unsupported certificate",
	"remote error: tls: access denied",
	"remote error: tls: unrecognized name",
	"remote error: tls: no application protocol",
	"remote error: tls: insufficient security level",
}

func knownByText(err error) bool {
	message := err.Error()
	for _, text := range byTextAlone {
		if strings.Contains(message, text) {
			return true
		}
	}
	return false
}

// otherProtocol says whether what came back is not HTTP, rather than HTTP cut off: net/http
// quotes the word of the status line it stopped at, and a cut line leaves a beginning of one.
func otherProtocol(err error) bool {
	message := err.Error()
	for _, part := range []string{"response ", "version ", "status code "} {
		_, rest, found := strings.Cut(message, "malformed HTTP "+part)
		if !found {
			continue
		}
		quoted, quoteError := strconv.QuotedPrefix(rest)
		word, unquoteError := strconv.Unquote(quoted)
		if quoteError != nil || unquoteError != nil {
			return false
		}
		if part == "status code " {
			return strings.Trim(word, "0123456789") != ""
		}
		cutBeforeSlash := strings.Index("HTTP/", word) == 0
		return !cutBeforeSlash && !strings.HasPrefix(word, "HTTP/")
	}
	return false
}

// RedirectError is an answer that redirects. To is the scheme and host it leads to, empty when it
// names none: a path or a query may hold a secret and is in no message.
type RedirectError struct{ To string }

func (e *RedirectError) Error() string {
	target := ""
	if e.To != "" {
		target = " to " + e.To
	}
	return "the server answered with a redirect" + target + "; set the server's URL to where it leads"
}

// ErrProxyRefusal is a proxy that opens no tunnel to the server for this caller: it asks for
// credentials, does not take them, or forbids the server.
var ErrProxyRefusal = errors.New("the proxy opens no tunnel to the server")

// InterruptedError is the body of an answer that could not be read to its end, whatever broke it:
// a lost connection, a reset stream, a timeout.
type InterruptedError struct{ Cause error }

func (e *InterruptedError) Error() string { return e.Cause.Error() }

// Unwrap answers what broke the body off.
func (e *InterruptedError) Unwrap() error { return e.Cause }

// Transport is base for a client of one server's API. Every failure to read a body is marked as
// an InterruptedError, so that a caller tells an answer that stopped on its way from one that
// does not decode; an answer that ends before its JSON does is one that stopped, also where
// nothing on the wire said how long it was, and one that is no success fails the RoundTrip then. A redirect is a RedirectError before the client reads where it leads: the
// client follows none, it being a wrong server URL. A proxy's 401, 403 or 407 to a CONNECT is
// ErrProxyRefusal.
func Transport(base http.RoundTripper) http.RoundTripper {
	if standard, ok := base.(*http.Transport); ok {
		standard = standard.Clone()
		standard.OnProxyConnectResponse = func(_ context.Context, _ *url.URL, _ *http.Request, answer *http.Response) error {
			switch answer.StatusCode {
			case http.StatusUnauthorized, http.StatusForbidden, http.StatusProxyAuthRequired:
				return fmt.Errorf("%w (%d %s)", ErrProxyRefusal, answer.StatusCode, http.StatusText(answer.StatusCode))
			}
			return nil
		}
		base = standard
	}
	return marking{base: base}
}

type marking struct{ base http.RoundTripper }

func (m marking) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := m.base.RoundTrip(request)
	if err != nil {
		return response, err
	}
	if redirects(response.StatusCode) {
		_ = response.Body.Close() // nothing of it is read
		return nil, &RedirectError{To: origin(response.Header.Get("Location"))}
	}
	switch {
	case response.StatusCode == http.StatusSwitchingProtocols:
		// its body is the connection itself, which the caller also writes
	case response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices:
		response.Body = &markedBody{ReadCloser: response.Body, document: &bytes.Buffer{}}
	default:
		if err := readWhole(response); err != nil {
			return nil, err
		}
	}
	return response, nil
}

// maximumRefusalBytes bounds what is read of a refusal, far above any error body.
const maximumRefusalBytes = 1 << 20

// readWhole reads the body of an answer that is no success before the client does, which asks
// only for its status and ignores how the body ended: cut short it is no word of the server's,
// and RoundTrip fails with it.
func readWhole(response *http.Response) error {
	content, err := io.ReadAll(io.LimitReader(response.Body, maximumRefusalBytes))
	_ = response.Body.Close() // read to its end, or broken
	if err == nil && len(content) < maximumRefusalBytes && endsEarly(content) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return &InterruptedError{Cause: fmt.Errorf("the answer %q was cut off: %w", response.Status, err)}
	}
	response.Body = io.NopCloser(bytes.NewReader(content))
	return nil
}

func redirects(status int) bool {
	switch status {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	}
	return false
}

// origin is the scheme and host of a redirect's target, empty when it names none or is none.
func origin(location string) string {
	target, err := url.Parse(location)
	if err != nil || target.Scheme == "" || target.Host == "" {
		return ""
	}
	return target.Scheme + "://" + target.Host
}

// markedBody is the body of an answer of success.
type markedBody struct {
	io.ReadCloser
	// document is what was read of it.
	document *bytes.Buffer
}

func (b *markedBody) Read(data []byte) (int, error) {
	read, err := b.ReadCloser.Read(data)
	b.document.Write(data[:read])
	if err == io.EOF && endsEarly(b.document.Bytes()) {
		err = io.ErrUnexpectedEOF
	}
	if err != nil && err != io.EOF {
		err = &InterruptedError{Cause: err}
	}
	return read, err
}

// endsEarly says whether document stops inside its first JSON value: a decoder of a stream says
// so by type, where the words for a whole document differ between releases.
func endsEarly(document []byte) bool {
	var value json.RawMessage
	return errors.Is(json.NewDecoder(bytes.NewReader(document)).Decode(&value), io.ErrUnexpectedEOF)
}
