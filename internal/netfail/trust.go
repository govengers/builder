package netfail

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"sync/atomic"
	"time"
)

// certificateBound is how long certificates that do not verify are outlasted, where the patience
// is longer: a proxy loads its certificate within seconds, and a wrong setting stays wrong.
const certificateBound = time.Minute

// Trust is what one command knows of its server's certificate. Once one has verified, one that
// does not is a passing state of the way, as of a proxy that answers before it has loaded the
// server's certificate, and worth another attempt; before that it proves a setting wrong. No
// verification is loosened by it: nothing is sent on a connection whose certificate does not
// verify. The nil Trust has seen none.
type Trust struct {
	// Bound is how long one retry loop outlasts certificates that do not verify; 0: a minute.
	Bound time.Duration

	verified atomic.Bool
}

// Doubt is what one retry loop knows of certificates that did not verify.
type Doubt struct {
	bound time.Duration
	since time.Time // the first such failure with no other since; zero: none
}

// Doubt answers a new one.
func (t *Trust) Doubt() *Doubt {
	if t == nil || t.Bound <= 0 {
		return &Doubt{bound: certificateBound}
	}
	return &Doubt{bound: t.Bound}
}

// Over takes the loop's next failure, whether it was a certificate that does not verify, and says
// whether nothing but such failures have met it for the bound. Another failure starts anew.
func (d *Doubt) Over(unverified bool) bool {
	if !unverified {
		d.since = time.Time{}
		return false
	}
	if d.since.IsZero() {
		d.since = time.Now()
	}
	return time.Since(d.since) >= d.bound
}

// Patience is how long a failure is tried again for, of a loop with the given patience.
func (d *Doubt) Patience(unverified bool, patience time.Duration) time.Duration {
	if unverified {
		return min(d.bound, patience)
	}
	return patience
}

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
	if t.Reached() && Unverified(err) {
		return false
	}
	return Unhealable(err)
}

// Unverified says whether a handshake failed because the certificate does not verify.
func Unverified(err error) bool {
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
