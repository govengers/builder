package netfail

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"sync/atomic"
)

// Trust is what one command knows of its server's certificate. Once one has verified, one that
// does not is a passing state of the way, as of a proxy that answers before it has loaded the
// server's certificate, and worth another attempt; before that it proves a setting wrong. No
// verification is loosened by it: nothing is sent on a connection whose certificate does not
// verify. The nil Trust has seen none.
type Trust struct{ verified atomic.Bool }

// Verified records that a certificate of the server has verified.
func (t *Trust) Verified() {
	if t != nil {
		t.verified.Store(true)
	}
}

// Reached says whether a certificate of the server has verified.
func (t *Trust) Reached() bool { return t != nil && t.verified.Load() }

// Unhealable is Unhealable for this command: a certificate that does not verify is none once one
// has.
func (t *Trust) Unhealable(err error) bool {
	if t.Reached() && unverified(err) {
		return false
	}
	return Unhealable(err)
}

// unverified says whether a handshake failed because the certificate does not verify.
func unverified(err error) bool {
	var (
		certificateError   *tls.CertificateVerificationError
		unknownAuthority   x509.UnknownAuthorityError
		hostnameError      x509.HostnameError
		invalidCertificate x509.CertificateInvalidError
	)
	return errors.As(err, &certificateError) || errors.As(err, &unknownAuthority) ||
		errors.As(err, &hostnameError) || errors.As(err, &invalidCertificate)
}

// Watching is base recording an answer that came over a verified connection.
func (t *Trust) Watching(base http.RoundTripper) http.RoundTripper {
	return watching{base: base, trust: t}
}

type watching struct {
	base  http.RoundTripper
	trust *Trust
}

func (w watching) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := w.base.RoundTrip(request)
	if response != nil && response.TLS != nil && len(response.TLS.VerifiedChains) > 0 {
		w.trust.Verified()
	}
	return response, err
}
