package controller_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

const (
	originToken = "t0ken-of-the-private-origin" //nolint:gosec // G101: a test's token
	sealedValue = "v1."                         // every sealed value's prefix (govengers/auth seal)
)

// rawAPI sends a request with the admin's key and answers the status and the raw body.
func rawAPI(t *testing.T, application *testapplication.Application, method, path string, body any) (int, string) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(t.Context(), method, application.BaseURL()+path, reader)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+testapplication.AdminKey)
	request.Header.Set("Content-Type", "application/json")
	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	read, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(read)
}

// requireNoSecret requires that an answer or a record holds none of the secrets.
func requireNoSecret(t *testing.T, where, text string, secrets ...string) {
	t.Helper()
	require.NotContains(t, text, sealedValue, "%s holds a sealed value", where)
	for _, secret := range secrets {
		require.NotContains(t, text, secret, "%s holds a secret", where)
	}
}

// credentialState reads the answer's originCredential.
func credentialState(t *testing.T, body string) api.OriginCredentialState {
	t.Helper()
	var item api.ProjectItem
	require.NoError(t, json.Unmarshal([]byte(body), &item), body)
	return item.OriginCredential
}

func TestTheOriginSecretsNeverLeaveTheServer(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	status, _ := rawAPI(t, application, http.MethodPost, "/projects", projectRequest("private"))
	require.Equal(t, http.StatusCreated, status)

	status, updated := rawAPI(t, application, http.MethodPatch, "/projects/private", map[string]any{"originCredential": map[string]string{"user": "builder", "token": originToken}})
	require.Equal(t, http.StatusOK, status, updated)
	requireNoSecret(t, "the update's answer", updated, originToken)
	require.True(t, credentialState(t, updated).Set)
	status, read := rawAPI(t, application, http.MethodGet, "/projects/private", nil)
	require.Equal(t, http.StatusOK, status)
	requireNoSecret(t, "the project's read", read, originToken)
	require.True(t, credentialState(t, read).Set, "set follows the stored credential")
	status, listed := rawAPI(t, application, http.MethodGet, "/projects", nil)
	require.Equal(t, http.StatusOK, status)
	requireNoSecret(t, "the list", listed, originToken)
	require.Contains(t, listed, `"originCredential":{"set":true`)
	var stored string
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT origin_credential FROM projects WHERE name = 'private'").Scan(&stored))
	require.True(t, strings.HasPrefix(stored, sealedValue), "the column holds the sealed value only")
	require.NotContains(t, stored, originToken)

	status, both := rawAPI(t, application, http.MethodPatch, "/projects/private", map[string]any{
		"originCredential": map[string]string{"user": "builder", "token": originToken}, "clearOriginCredential": true,
	})
	require.Equal(t, http.StatusBadRequest, status, both)
	require.Contains(t, both, "clearOriginCredential")
	requireNoSecret(t, "the refusal", both, originToken)

	status, rotated := rawAPI(t, application, http.MethodPost, "/projects/private/origin-webhook-secret", nil)
	require.Equal(t, http.StatusOK, status, rotated)
	var secret api.OriginWebhookSecretItem
	require.NoError(t, json.Unmarshal([]byte(rotated), &secret))
	require.True(t, strings.HasPrefix(secret.Secret, "whsec_"), "the rotation answers its secret once")
	requireNoSecret(t, "the rotation's answer", strings.Replace(rotated, secret.Secret, "", 1), originToken)
	status, again := rawAPI(t, application, http.MethodGet, "/projects/private", nil)
	require.Equal(t, http.StatusOK, status)
	requireNoSecret(t, "a later read", again, originToken, secret.Secret)
	status, next := rawAPI(t, application, http.MethodPost, "/projects/private/origin-webhook-secret", nil)
	require.Equal(t, http.StatusOK, status)
	require.NotContains(t, next, secret.Secret, "a second rotation answers a new secret, never the former one")

	status, cleared := rawAPI(t, application, http.MethodPatch, "/projects/private", map[string]any{"clearOriginCredential": true})
	require.Equal(t, http.StatusOK, status, cleared)
	state := credentialState(t, cleared)
	require.False(t, state.Set, "set follows the stored state")
	require.NotNil(t, state.ClearedAt)
	require.NotNil(t, state.Reason)

	rows, err := application.Pool.Query(t.Context(), "SELECT audit::text FROM livewire_audit AS audit")
	require.NoError(t, err)
	defer rows.Close()
	audited := 0
	for rows.Next() {
		var entry string
		require.NoError(t, rows.Scan(&entry))
		requireNoSecret(t, "the audit", entry, originToken, secret.Secret)
		audited++
	}
	require.NoError(t, rows.Err())
	require.Positive(t, audited)
}
