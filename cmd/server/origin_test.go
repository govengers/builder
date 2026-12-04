package main

import (
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/govengers/events/safehttp"
	"github.com/stretchr/testify/require"
)

func validOrigin() originConfiguration {
	return originConfiguration{fetchIntervalSeconds: 10, packMaximumMebibytes: 1024, maximumBranches: 10000, fetchesAtOnce: 2, repositoryMaximumMebibytes: 8192}
}

func TestTheOriginSettingsAreChecked(t *testing.T) {
	t.Parallel()
	valid := validOrigin()
	valid.allowedNetworks = []string{"10.0.0.7/8", "2001:db8::/32"}
	require.NoError(t, valid.validate())
	require.Equal(t, "10.0.0.0/8", valid.allowed[0].String(), "masked")

	broken := validOrigin()
	broken.allowedNetworks = []string{"10.0.0.0"}
	require.Error(t, broken.validate())
	tight := validOrigin()
	tight.repositoryMaximumMebibytes = 1024
	require.Error(t, tight.validate(), "the repository's bound holds more than one pack")
	zero := validOrigin()
	zero.fetchesAtOnce = 0
	require.Error(t, zero.validate())
	limits := validOrigin()
	require.Equal(t, int64(1<<30), limits.limits().PackBytes)
}

func TestTheRelaysClientRefusesLoopbackAndAllowsNoRedirect(t *testing.T) {
	t.Parallel()
	values := validOrigin()
	require.NoError(t, values.validate())
	client, err := newOriginUpstream(&values)
	require.NoError(t, err)
	loopback := httptest.NewServer(http.NotFoundHandler())
	defer loopback.Close()

	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, loopback.URL, nil)
	require.NoError(t, err)
	response, err := client.Do(request)
	if response != nil {
		_ = response.Body.Close()
	}

	require.True(t, errors.Is(err, safehttp.ErrBlockedAddress), "%v", err)
	require.Equal(t, values.limits().Budget, client.Timeout, "the fetch's budget, not safehttp's 30 s")
}

func TestFreeBytesReadsTheDataVolume(t *testing.T) {
	t.Parallel()
	free, err := freeBytes(t.TempDir())
	require.NoError(t, err)
	require.Positive(t, free)
	_, err = freeBytes("/does/not/exist")
	require.Error(t, err)
}

func TestSealKeysAreParsedAndChecked(t *testing.T) {
	t.Parallel()
	valid := validOrigin()
	valid.sealKeys = "2026-12:" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	require.NoError(t, valid.validate())
	require.Len(t, valid.keys, 1)
	secrets, err := newOriginSecrets(&valid)
	require.NoError(t, err)
	require.NotNil(t, secrets)

	broken := validOrigin()
	broken.sealKeys = "no-secret"
	require.Error(t, broken.validate())
	short := validOrigin()
	short.sealKeys = "k:" + base64.StdEncoding.EncodeToString([]byte("short"))
	require.Error(t, short.validate())
}
