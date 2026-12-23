// Package netfail tells apart the network failures of a request.
package netfail

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
)

// Unhealable says whether a failure without an answer proves a setting wrong rather than a
// server away: a name that does not resolve, or a TLS handshake that failed (a certificate the
// CLI does not trust or that names another host, a server that speaks no TLS, an alert). A retry
// would only hide a mistyped server URL for the whole time a request is tried again.
func Unhealable(err error) bool {
	var (
		dnsError           *net.DNSError
		certificateError   *tls.CertificateVerificationError
		unknownAuthority   x509.UnknownAuthorityError
		hostnameError      x509.HostnameError
		invalidCertificate x509.CertificateInvalidError
		recordHeaderError  tls.RecordHeaderError
		alertError         tls.AlertError
	)
	// net/http turns a TLS record that is plain HTTP into an error of its own, by its text only.
	return (errors.As(err, &dnsError) && dnsError.IsNotFound) ||
		strings.Contains(err.Error(), "server gave HTTP response to HTTPS client") ||
		errors.As(err, &certificateError) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameError) || errors.As(err, &invalidCertificate) ||
		errors.As(err, &recordHeaderError) || errors.As(err, &alertError)
}

// InterruptedError is the body of an answer that could not be read to its end, whatever broke it:
// a lost connection, a reset stream, a timeout.
type InterruptedError struct{ Cause error }

func (e *InterruptedError) Error() string { return e.Cause.Error() }

// Unwrap answers what broke the body off.
func (e *InterruptedError) Unwrap() error { return e.Cause }

// Transport answers base with every failure to read a body marked as an InterruptedError, so
// that a caller tells an answer that stopped on its way from one that does not decode.
func Transport(base http.RoundTripper) http.RoundTripper { return marking{base: base} }

type marking struct{ base http.RoundTripper }

func (m marking) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := m.base.RoundTrip(request)
	// the body of a switched protocol is the connection itself, which the caller also writes
	if err == nil && response.StatusCode != http.StatusSwitchingProtocols {
		response.Body = &markedBody{ReadCloser: response.Body}
	}
	return response, err
}

type markedBody struct{ io.ReadCloser }

func (b *markedBody) Read(data []byte) (int, error) {
	read, err := b.ReadCloser.Read(data)
	if err != nil && err != io.EOF {
		err = &InterruptedError{Cause: err}
	}
	return read, err
}
