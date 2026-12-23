package engine

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/moby/moby/api/pkg/authconfig"
	"github.com/moby/moby/api/types/registry"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// imageCalls are the image requests a fake engine took, and how it answers them.
type imageCalls struct {
	mutex   sync.Mutex
	pulls   []string // fromImage and tag
	headers []string // each pull's X-Registry-Auth
	removes []string // path and query
	// pullError is the failure the pull's stream reports, pullStatus a refusal before it.
	pullError  string
	pullStatus int
	removing   int
}

func (c *imageCalls) serve(writer http.ResponseWriter, request *http.Request, path string) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	switch {
	case path == "/images/create":
		c.pulls = append(c.pulls, request.URL.Query().Get("fromImage")+" "+request.URL.Query().Get("tag"))
		c.headers = append(c.headers, request.Header.Get("X-Registry-Auth"))
		writer.Header().Set("Content-Type", "application/json")
		if c.pullStatus != 0 {
			writer.WriteHeader(c.pullStatus)
			_ = json.NewEncoder(writer).Encode(map[string]string{"message": c.pullError})
			return true
		}
		if c.pullError != "" {
			_ = json.NewEncoder(writer).Encode(map[string]any{"errorDetail": map[string]string{"message": c.pullError}, "error": c.pullError})
			return true
		}
		_ = json.NewEncoder(writer).Encode(map[string]string{"status": "Downloaded"})
		return true
	case request.Method == http.MethodDelete && strings.HasPrefix(path, "/images/"):
		c.removes = append(c.removes, path+"?"+request.URL.RawQuery)
		if c.removing != 0 {
			writer.WriteHeader(c.removing)
			_ = json.NewEncoder(writer).Encode(map[string]string{"message": "conflict"})
			return true
		}
		_, _ = writer.Write([]byte("[]"))
		return true
	}
	return false
}

func pulling(t *testing.T, login Login) (*Engine, *imageCalls, *fakeEngine) {
	t.Helper()
	fake, calls := newFakeEngine(t), &imageCalls{}
	fake.sandboxes = calls.serve
	engine, err := New(&Options{Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(), Namespace: "builder", Login: login})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	return engine, calls, fake
}

func TestAReferenceNamesItsRegistryOrNone(t *testing.T) {
	t.Parallel()
	for image, host := range map[string]string{
		"registry.example.com/sandbox:1":              "registry.example.com",
		"registry.example.com:5000/a/b":               "registry.example.com:5000",
		"localhost/sandbox":                           "localhost",
		"docker.io/library/alpine:3":                  "docker.io",
		"registry.example.com/a@sha256:" + hex64('a'): "registry.example.com",
		"sandbox":                                  "",
		"builder-sandbox:abc":                      "",
		"library/alpine":                           "",
		"team/sandbox:1":                           "",
		"Team/sandbox":                             "",
		"registry.example.com":                     "",
		"index.docker.io/library/alpine":           "",
		"registry.example.com/Bad Name":            "",
		"https://registry.example.com/sandbox":     "",
		"user:secret@registry.example.com/sandbox": "",
		"": "",
	} {
		got, named := RegistryOf(image)
		require.Equal(t, host, got, image)
		require.Equal(t, host != "", named, image)
	}
}

func hex64(character byte) string { return strings.Repeat(string(character), 64) }

// The login goes with a pull from exactly its registry and with no other, however alike its name.
func TestTheLoginGoesToItsOwnRegistryOnly(t *testing.T) {
	t.Parallel()
	login := Login{Registry: "registry.example.com", User: "puller", Password: "s3cret-password"}
	engine, calls, _ := pulling(t, login)

	require.NoError(t, engine.Pull(t.Context(), "registry.example.com/sandbox:1"))
	others := []string{
		"registry.example.com.evil.test/sandbox:1", "registry.example.com:443/sandbox:1", "evil.registry.example.com/sandbox:1",
		"registry-example.com/sandbox:1", "Registry.Example.com/sandbox:1", "other.example.com/registry.example.com/sandbox:1",
		"docker.io/library/alpine:3",
	}
	for _, image := range others {
		require.NoError(t, engine.Pull(t.Context(), image), image)
	}

	sent, err := authconfig.Decode(calls.headers[0])
	require.NoError(t, err)
	require.Equal(t, []string{login.User, login.Password, login.Registry}, []string{sent.Username, sent.Password, sent.ServerAddress})
	require.Equal(t, "registry.example.com/sandbox 1", calls.pulls[0])
	require.Len(t, calls.headers, 1+len(others))
	for index, header := range calls.headers[1:] {
		require.Empty(t, header, others[index])
	}
}

func TestAReferenceWithoutARegistryIsNeverAsked(t *testing.T) {
	t.Parallel()
	engine, calls, _ := pulling(t, Login{})

	require.ErrorContains(t, engine.Pull(t.Context(), "builder-sandbox:abc"), "names no registry")

	require.Empty(t, calls.pulls)
}

// A daemon or a registry that echoes what it was sent gets no login into an error text.
func TestAPullsErrorNeverHoldsTheLogin(t *testing.T) {
	t.Parallel()
	login := Login{Registry: "registry.example.com", User: "puller", Password: "s3cret-password"}
	basic := base64.StdEncoding.EncodeToString([]byte(login.User + ":" + login.Password))
	for name, status := range map[string]int{"in the stream": 0, "before it": http.StatusUnauthorized} {
		engine, calls, _ := pulling(t, login)
		header, err := authconfig.Encode(registry.AuthConfig{Username: login.User, Password: login.Password, ServerAddress: login.Registry})
		require.NoError(t, err)
		calls.pullStatus, calls.pullError = status, "denied: password "+login.Password+" header "+header+" basic "+basic

		err = engine.Pull(t.Context(), "registry.example.com/sandbox:1")

		require.ErrorContains(t, err, "denied", name)
		for _, secret := range []string{login.Password, header, basic} {
			require.NotContains(t, err.Error(), secret, name)
		}
	}
}

func TestAnImageIsNamedAndRemovedWithoutForce(t *testing.T) {
	t.Parallel()
	engine, calls, fake := pulling(t, Login{})
	fake.setImage("registry.example.com/sandbox:1", "sha256:aaa")

	id, _, err := engine.ImageNames(t.Context(), "registry.example.com/sandbox:1")
	require.NoError(t, err)
	require.Equal(t, "sha256:aaa", id)
	_, _, err = engine.ImageNames(t.Context(), "registry.example.com/other:1")
	require.ErrorIs(t, err, model.ErrImageMissing)

	require.NoError(t, engine.RemoveImage(t.Context(), "registry.example.com/sandbox:1"))
	require.Equal(t, []string{"/images/registry.example.com/sandbox:1?"}, calls.removes, "no force")
	calls.removing = http.StatusNotFound
	require.NoError(t, engine.RemoveImage(t.Context(), "registry.example.com/sandbox:1"), "an absent image counts as removed")
	calls.removing = http.StatusConflict
	require.Error(t, engine.RemoveImage(t.Context(), "registry.example.com/sandbox:1"), "one in use stays")
}

// Whatever prints or encodes a login, its password stays out.
func TestALoginNeverShowsItsPassword(t *testing.T) {
	t.Parallel()
	login := Login{Registry: "registry.example.com", User: "puller", Password: "s3cret-password"}
	encoded, err := json.Marshal(login)
	require.NoError(t, err)

	for _, shown := range []string{fmt.Sprintf("%v %+v %#v %s %q", login, login, &login, login, login), fmt.Sprint(struct{ Login Login }{login}), string(encoded)} {
		require.NotContains(t, shown, "s3cret")
		require.Contains(t, shown, "registry.example.com")
	}
}
