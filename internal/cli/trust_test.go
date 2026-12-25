package cli_test

import (
	"crypto/tls"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/netfail/netfailtest"
)

// The request of a run that meets a certificate that does not verify: once the command has
// verified one, it is tried again within its patience and nothing of it arrives meanwhile; as the
// first contact it is final at once. A patience that ends names the certificate.
func TestARunsRequestOutlastsAnUnverifiedCertificateAfterAVerifiedOne(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		reached   bool
		strangers int
		patience  time.Duration
		// certificates is the trust's own bound, 0 for its default
		certificates time.Duration
		handshakes   int
		arrived      int32
		failures     []string
	}{
		{name: "after a verified answer", reached: true, strangers: 2, patience: patienceOfTests, handshakes: 3, arrived: 1},
		{name: "first contact", strangers: 2, patience: patienceOfTests, handshakes: 1, failures: []string{"x509"}},
		{name: "never right again", reached: true, strangers: 1 << 20, patience: 300 * time.Millisecond, failures: []string{"300ms", "x509"}},
		{name: "wrong for good", reached: true, strangers: 1 << 20, patience: time.Hour, certificates: 200 * time.Millisecond, failures: []string{"x509"}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			var posted atomic.Int32
			server := netfailtest.New(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodPost {
					http.NotFound(writer, request)
					return
				}
				posted.Add(1)
				writer.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(writer, requestedRunJSON)
			}))
			apiClient, err := cli.NewAPIClient(&cli.APIClientOptions{
				ServerURL: server.URL, APIKey: "key", Trust: &netfail.Trust{Bound: testCase.certificates}, Patience: quick(testCase.patience),
				Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: server.Roots()}},
			})
			require.NoError(t, err)
			before := 0
			if testCase.reached {
				_, err = apiClient.Run(t.Context(), runID) // any answer of the server's: not found
				require.Error(t, err)
				before = server.Handshakes()
			}
			server.Stranger(testCase.strangers)

			_, err = apiClient.RequestRun(t.Context(), cli.RunRequest{Project: "builder", Recipe: "check", RequestID: uuid.Must(uuid.NewV7())})

			for _, failure := range testCase.failures {
				require.ErrorContains(t, err, failure)
			}
			if len(testCase.failures) == 0 {
				require.NoError(t, err)
			}
			if testCase.handshakes > 0 {
				require.Equal(t, testCase.handshakes, server.Handshakes()-before)
			}
			require.Equal(t, testCase.arrived, posted.Load(), "requests that reached the server")
		})
	}
}

// Every connection of a command shares what it has verified: the follower's can count on the
// request's (the case that ended a followed run without its verdict).
func TestAVerbsConnectionsShareTheirTrust(t *testing.T) {
	t.Parallel()
	harness := newHarness(t)
	var api, follower *netfail.Trust
	newAPI, newFollower := harness.options.NewAPI, harness.options.NewFollower
	harness.options.NewAPI = func(connection cli.Connection) (cli.API, error) {
		api = connection.Trust
		return newAPI(connection)
	}
	harness.options.NewFollower = func(connection cli.Connection) (cli.LogFollower, error) {
		follower = connection.Trust
		return newFollower(connection)
	}

	harness.run("run", "check")

	require.NotNil(t, api)
	require.Same(t, api, follower)
}
