package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/events/safehttp"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

func validOrigin() originConfiguration {
	return originConfiguration{fetchIntervalSeconds: 10, packMaximumMebibytes: 1024, maximumBranches: 10000, fetchesAtOnce: 2, repositoryMaximumMebibytes: 8192, trustPerBranch: 50000, trustPerProject: 200000}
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
	both := validOrigin()
	both.allowedNetworks = []string{"10.0.0.0/8", "140.82.112.0/20", "fd00::/8", "100.64.0.0/10"}
	require.NoError(t, both.validate(), "private and public networks as entries of their own")
	for _, mixed := range []string{"0.0.0.0/0", "::/0", "10.0.0.0/7", "172.0.0.0/8", "192.0.0.0/8", "fc00::/6"} {
		wide := validOrigin()
		wide.allowedNetworks = []string{"10.0.0.0/8", mixed}
		err := wide.validate()
		require.ErrorContains(t, err, mixed, "an entry holding private and public addresses is named and refused")
	}
	tight := validOrigin()
	tight.repositoryMaximumMebibytes = 1024
	require.Error(t, tight.validate(), "the repository's bound holds more than one pack")
	zero := validOrigin()
	zero.fetchesAtOnce = 0
	require.Error(t, zero.validate())
	narrow := validOrigin()
	narrow.trustPerProject = narrow.trustPerBranch - 1
	require.ErrorContains(t, narrow.validate(), "TRUST_MAXIMUM_COMMITS", "the project holds at least one branch's marks")
	limits := validOrigin()
	require.Equal(t, int64(1<<30), limits.limits().PackBytes)
}

// dial asks the relay's client for an address that nothing answers within a moment: a refusal
// comes before any connection.
func dial(t *testing.T, client *http.Client, address string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+"/", nil)
	require.NoError(t, err)
	response, err := client.Do(request)
	if response != nil {
		_ = response.Body.Close()
	}
	require.Error(t, err)
	return err
}

func TestWithoutAnAllowlistTheRelaysClientRefusesEveryPrivateNetwork(t *testing.T) {
	t.Parallel()
	values := validOrigin()
	require.NoError(t, values.validate())
	client, err := newOriginUpstream(&values)
	require.NoError(t, err)

	for _, address := range []string{"10.255.255.1:9", "192.168.255.1:9", "100.64.255.1:9"} {
		require.ErrorIs(t, dial(t, client, address), safehttp.ErrBlockedAddress, address)
	}
}

func TestTheAllowlistIsTheRelaysOnlyDestinations(t *testing.T) {
	t.Parallel()
	values := validOrigin()
	values.allowedNetworks = []string{"10.0.0.0/8"}
	require.NoError(t, values.validate())
	client, err := newOriginUpstream(&values)
	require.NoError(t, err)

	require.NotErrorIs(t, dial(t, client, "10.255.255.1:9"), safehttp.ErrBlockedAddress, "a listed private network is reached")
	require.ErrorIs(t, dial(t, client, "192.168.255.1:9"), safehttp.ErrBlockedAddress, "an unlisted private network is not")
	require.ErrorIs(t, dial(t, client, "198.51.100.1:9"), safehttp.ErrBlockedAddress, "nor an unlisted public address")
}

func TestTheRelayFetchesThroughTheRelaysClient(t *testing.T) {
	t.Parallel()
	values := validOrigin()
	require.NoError(t, values.validate())
	relay, err := newOriginRelay(&values, prometheus.NewRegistry())
	require.NoError(t, err)
	address, err := url.Parse("https://127.0.0.1:9/repository.git")
	require.NoError(t, err)
	session, err := relay.Open(t.Context(), origin.Target{URL: address, MaximumAnswerBytes: 1 << 20})
	require.NoError(t, err)
	defer func() { _ = session.Close() }()

	_, err = session.ListRefs(t.Context(), nil, func(string) bool { return true }, 10)

	require.ErrorIs(t, err, safehttp.ErrBlockedAddress, "the relay's requests go through the client that refuses loopback")
}

// The mirror's relay never takes an origin on plain HTTP (B110): origin.Options.AllowHTTP is the
// agent's (B134) alone.
func TestTheMirrorsRelayRefusesAnOriginOnPlainHTTP(t *testing.T) {
	t.Parallel()
	values := validOrigin()
	require.NoError(t, values.validate())
	relay, err := newOriginRelay(&values, prometheus.NewRegistry())
	require.NoError(t, err)
	address, err := url.Parse("http://origin.example.com/repository.git")
	require.NoError(t, err)

	_, err = relay.Open(t.Context(), origin.Target{URL: address, MaximumAnswerBytes: 1 << 20})

	require.ErrorContains(t, err, "is not https")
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

// TestTheDeploymentGuidesAllowlistIsAccepted reads the example of docs/deployment.md, every public
// address plus one internal network, and proves the start takes it and it means what it says.
func TestTheDeploymentGuidesAllowlistIsAccepted(t *testing.T) {
	t.Parallel()
	guide, err := os.ReadFile("../../docs/deployment.md")
	require.NoError(t, err)
	example := regexp.MustCompile(`(?m)^ORIGIN_ALLOWED_NETWORKS=(\S+)$`).FindSubmatch(guide)
	require.NotNil(t, example, "the guide's example")
	values := validOrigin()
	values.allowedNetworks = strings.Split(string(example[1]), ",")

	require.NoError(t, values.validate())

	allowed := func(address string) bool {
		return slices.ContainsFunc(values.allowed, func(prefix netip.Prefix) bool { return prefix.Contains(netip.MustParseAddr(address)) })
	}
	for _, public := range []string{"8.8.8.8", "140.82.112.3", "172.32.0.1", "192.169.0.1", "198.20.0.1", "100.128.0.1", "2001:db8::1"} {
		require.True(t, allowed(public), public)
	}
	require.True(t, allowed("10.20.0.7"), "the internal network")
	for _, private := range []string{"10.0.0.1", "10.21.0.1", "172.16.0.1", "192.168.0.1", "100.64.0.1", "198.18.0.1", "fd00::1"} {
		require.False(t, allowed(private), private)
	}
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

// sealedRows answer the sealed secrets (or the error) they hold and record the context they
// were asked on.
type sealedRows struct {
	sealed []model.SealedSecret
	err    error
	asked  []context.Context
}

func (p *sealedRows) SealedSecrets(ctx context.Context) ([]model.SealedSecret, error) {
	p.asked = append(p.asked, ctx)
	return p.sealed, p.err
}

func TestAStartRefusesSealKeysThatCannotOpenTheStoredSecrets(t *testing.T) {
	t.Parallel()
	type startKey struct{}
	start := context.WithValue(t.Context(), startKey{}, "the start's")
	material := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	ring := func(keys string) *service.OriginSecrets {
		values := validOrigin()
		values.sealKeys = keys
		require.NoError(t, values.validate())
		secrets, err := newOriginSecrets(&values)
		require.NoError(t, err)
		return secrets
	}
	discarded := wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard})
	project := uuid.New()
	sealedUnderOld, err := ring("old:"+material).RotateWebhookSecret(model.Project{ID: project}, time.Now())
	require.NoError(t, err)
	rows := &sealedRows{sealed: []model.SealedSecret{{KeyID: "old", Project: project, Webhook: true, Value: *sealedUnderOld.Secrets.WebhookSecret}}}

	require.NoError(t, requireSealKeys(start, ring("new:"+base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210"))+",old:"+material), rows, discarded))
	require.Equal(t, "the start's", rows.asked[0].Value(startKey{}), "the read runs on the start's context")
	_, bounded := rows.asked[0].Deadline()
	require.False(t, bounded, "with no bound of its own: the start's budget decides")

	for keys, want := range map[string]string{
		"": "SEAL_KEYS is required: origin secrets are sealed under the keys old",
		"new:" + base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210")): "SEAL_KEYS lacks the keys old",
		"old:" + base64.StdEncoding.EncodeToString([]byte("another key of 32 bytes, same ID")): "the keys old of SEAL_KEYS do not open",
	} {
		err := requireSealKeys(start, ring(keys), rows, discarded)
		require.ErrorContains(t, err, want, keys)
		require.NotContains(t, err.Error(), material, "no key material")
		require.NotContains(t, err.Error(), sealedUnderOld.Secret, "no secret")
	}

	require.NoError(t, requireSealKeys(start, ring(""), &sealedRows{}, discarded), "nothing sealed: a server without keys starts")
	down := errors.New("the record is down")
	require.ErrorIs(t, requireSealKeys(start, ring("old:"+material), &sealedRows{err: down}, discarded), down, "a failed read fails the start, never counts as nothing sealed")
}

func TestAKeyThatOnlyAFormerWebhookSecretNamesIsDegradedNotNeeded(t *testing.T) {
	t.Parallel()
	ring := func(keys string) *service.OriginSecrets {
		values := validOrigin()
		values.sealKeys = keys
		require.NoError(t, values.validate())
		secrets, err := newOriginSecrets(&values)
		require.NoError(t, err)
		return secrets
	}
	oldKeys := "old:" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	newKeys := "new:" + base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210"))
	project := model.Project{ID: uuid.New()}
	former, err := ring(oldKeys).RotateWebhookSecret(project, time.Now())
	require.NoError(t, err)
	current, err := ring(newKeys+","+oldKeys).RotateWebhookSecret(model.Project{ID: project.ID, Secrets: former.Secrets}, time.Now())
	require.NoError(t, err)
	rows := &sealedRows{sealed: []model.SealedSecret{
		{KeyID: "new", Project: project.ID, Webhook: true, Value: *current.Secrets.WebhookSecret},
		{KeyID: "old", Project: project.ID, Webhook: true, Former: true, Value: *current.Secrets.FormerWebhookSecret},
	}}
	var events bytes.Buffer

	err = requireSealKeys(t.Context(), ring(newKeys), rows, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}))

	require.NoError(t, err, "the rotation's order, new key, rotation, old key dropped, starts at once")
	require.Contains(t, events.String(), `"former_unopened":"old"`)
	require.Contains(t, events.String(), `"degraded":true`)
	require.ErrorContains(t, requireSealKeys(t.Context(), ring(""), rows, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard})),
		"sealed under the keys new", "a current value still needs its key")
}
