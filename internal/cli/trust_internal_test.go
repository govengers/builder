package cli

import (
	"crypto/tls"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/netfail"
)

// The reads of a run (`builder log`) try an unverified certificate again as its request does.
func TestAReadOutlastsAnUnverifiedCertificateAfterAVerifiedOne(t *testing.T) {
	t.Parallel()
	failure := &url.Error{Op: "Get", URL: "https://builder.example.com", Err: &tls.CertificateVerificationError{Err: http509{}}}
	trust := &netfail.Trust{}
	verb := logVerb{trust: trust}

	_, again := verb.lookupFailure(failure)
	require.False(t, again, "the first contact")

	trust.Verified()
	unanswered, again := verb.lookupFailure(failure)
	require.True(t, again)
	require.True(t, unanswered)
}

type http509 struct{}

func (http509) Error() string { return "x509: certificate signed by unknown authority" }
