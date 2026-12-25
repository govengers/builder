package netfail_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/netfail"
)

// An answer that came over no verified connection tells nothing of a certificate.
func TestAPlainAnswerVerifiesNoCertificate(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	trust := &netfail.Trust{}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	require.NoError(t, err)

	response, err := trust.Watching(http.DefaultTransport).RoundTrip(request)

	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.False(t, trust.Reached())
}
