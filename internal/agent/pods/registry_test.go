package pods

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/govengers/builder/internal/model"
)

// registry is a TLS registry that asks for a token of realm, which it gives for the login.
func registry(t *testing.T, realm string) (*httptest.Server, string) {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	server.Config.Handler = http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.URL.Path == "/token":
			user, password, _ := request.BasicAuth()
			if user != "puller" || password != "example" || request.URL.Query().Get("scope") != "repository:team/sandbox:pull" {
				writer.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = writer.Write([]byte(`{"token":"granted"}`))
		case request.Header.Get("Authorization") != "Bearer granted":
			named := realm
			if named == "" {
				named = server.URL + "/token"
			}
			writer.Header().Set("Www-Authenticate", `Bearer realm="`+named+`",service="registry",scope="repository:team/sandbox:pull"`)
			writer.WriteHeader(http.StatusUnauthorized)
		case request.URL.Path == "/v2/team/sandbox/manifests/1":
			writer.Header().Set("Docker-Content-Digest", digest)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	})
	server.StartTLS()
	t.Cleanup(server.Close)
	return server, strings.TrimPrefix(server.URL, "https://")
}

func lookup(t *testing.T, server *httptest.Server, logins map[string]Login) *Pods {
	t.Helper()
	runtime, err := New(&Options{
		Client: fake.NewClientset(), Namespace: namespace, Node: "node-1", Instance: "instance-1", Logins: logins, HTTP: server.Client(),
		Volumes: []AgentVolume{{MountedAt: "/data", Claim: "agent-data"}}, Nameservers: []string{"10.96.0.10"}, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	return runtime
}

// A digest is the registry's own answer, with the login's token; an image it does not have, and a
// reference that names no registry, are missing.
func TestADigestIsAskedOfTheRegistry(t *testing.T) {
	t.Parallel()
	server, host := registry(t, "")
	runtime := lookup(t, server, map[string]Login{host: {Username: "puller", Password: "example"}})
	got, err := runtime.Digest(t.Context(), host+"/team/sandbox:1")
	require.NoError(t, err)
	require.Equal(t, digest, got)
	_, err = runtime.Digest(t.Context(), host+"/team/sandbox:2")
	require.ErrorIs(t, err, model.ErrImageMissing)
	_, err = runtime.Digest(t.Context(), "sandbox:1")
	require.ErrorIs(t, err, model.ErrImageMissing)
}

// A refused login is an error, not a missing image, and names no password; a token is never asked
// over plain HTTP.
func TestARefusedLookupIsNoMissingImage(t *testing.T) {
	t.Parallel()
	server, host := registry(t, "")
	_, err := lookup(t, server, nil).Digest(t.Context(), host+"/team/sandbox:1")
	require.ErrorContains(t, err, "gives no token")
	require.NotErrorIs(t, err, model.ErrImageMissing)

	server, host = registry(t, "http://registry.example.com/token")
	_, err = lookup(t, server, map[string]Login{host: {Username: "puller", Password: "example"}}).Digest(t.Context(), host+"/team/sandbox:1")
	require.ErrorContains(t, err, "no way to log in")
	require.NotContains(t, err.Error(), "example\"")
}

// A lookup pinned to one digest takes no other; a reference to docker.io names its registry.
func TestAPinnedDigestAndDockerHubsName(t *testing.T) {
	t.Parallel()
	server, host := registry(t, "")
	runtime := lookup(t, server, map[string]Login{host: {Username: "puller", Password: "example"}})
	_, err := runtime.Digest(t.Context(), host+"/team/sandbox:1@sha256:"+strings.Repeat("9", 64))
	require.Error(t, err, "the registry has no such manifest")

	named, err := registryReference("docker.io/alpine:3.22")
	require.NoError(t, err)
	require.Equal(t, "docker.io/library/alpine", named.Name())
	for _, short := range []string{"alpine:3.22", "library/alpine"} {
		_, err := registryReference(short)
		require.Error(t, err, short)
	}

	other := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Docker-Content-Digest", digestOf("other"))
	}))
	t.Cleanup(other.Close)
	_, err = lookup(t, other, nil).Digest(t.Context(), strings.TrimPrefix(other.URL, "https://")+"/team/sandbox@"+digestOf("wanted"))
	require.ErrorContains(t, err, "answers the digest "+digestOf("other"))
}

// A redirect to plain HTTP is not followed, and another host gets no login.
func TestALoginNeverLeavesItsHost(t *testing.T) {
	t.Parallel()
	got := make(chan string, 4)
	elsewhere := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		got <- request.Header.Get("Authorization")
		writer.Header().Set("Docker-Content-Digest", digest)
	}))
	t.Cleanup(elsewhere.Close)
	target := elsewhere.URL
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") == "" {
			writer.Header().Set("Www-Authenticate", `Basic realm="registry"`)
			writer.WriteHeader(http.StatusUnauthorized)
			return
		}
		http.Redirect(writer, request, target, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	host := strings.TrimPrefix(server.URL, "https://")
	runtime := lookup(t, server, map[string]Login{host: {Username: "puller", Password: "example"}})
	_, err := runtime.Digest(t.Context(), host+"/team/sandbox:1")
	require.NoError(t, err)
	require.Empty(t, <-got, "the other host got no login")

	target = "http://" + host + "/plain"
	runtime.fresh = 0 // asked again, not the answer of a moment ago
	_, err = runtime.Digest(t.Context(), host+"/team/sandbox:1")
	require.ErrorContains(t, err, "plain HTTP")
}
