package controller_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

const (
	originToken = "t0ken-of-the-private-origin"
	sealedValue = "v1." // every sealed value's prefix (govengers/auth seal)
)

// rawAPI sends a request with the admin's key and answers the status and the raw body.
func rawAPI(t *testing.T, application *testapplication.Application, method, path string, body any) (int, string) {
	t.Helper()
	return rawCall(t, application, apiCall{key: testapplication.AdminKey, method: method, path: path, body: body})
}

// apiCall is one request of rawCall: the key, an Idempotency-Key when set, and the body.
type apiCall struct {
	key, idempotencyKey, method, path string
	body                              any
}

// rawCall sends the call and answers the status and the raw body.
func rawCall(t *testing.T, application *testapplication.Application, call apiCall) (int, string) {
	t.Helper()
	var reader io.Reader
	if call.body != nil {
		encoded, err := json.Marshal(call.body)
		require.NoError(t, err)
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(t.Context(), call.method, application.BaseURL()+call.path, reader)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+call.key)
	request.Header.Set("Content-Type", "application/json")
	if call.idempotencyKey != "" {
		request.Header.Set("Idempotency-Key", call.idempotencyKey)
	}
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

	idempotency := uuid.NewString()
	status, rotated := rawCall(t, application, apiCall{key: testapplication.AdminKey, idempotencyKey: idempotency, method: http.MethodPost, path: "/projects/private/origin-webhook-secret"})
	require.Equal(t, http.StatusOK, status, rotated)
	var secret api.OriginWebhookSecretItem
	require.NoError(t, json.Unmarshal([]byte(rotated), &secret))
	require.True(t, strings.HasPrefix(secret.Secret, "whsec_"), "the rotation answers its secret once")
	requireNoSecret(t, "the rotation's answer", strings.Replace(rotated, secret.Secret, "", 1), originToken)
	status, again := rawAPI(t, application, http.MethodGet, "/projects/private", nil)
	require.Equal(t, http.StatusOK, status)
	requireNoSecret(t, "a later read", again, originToken, secret.Secret)
	status, repeated := rawCall(t, application, apiCall{key: testapplication.AdminKey, idempotencyKey: idempotency, method: http.MethodPost, path: "/projects/private/origin-webhook-secret"})
	require.Equal(t, http.StatusConflict, status, "a repeat of the key does not answer the secret again")
	requireNoSecret(t, "a repeat's answer", repeated, secret.Secret)
	var records string
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT coalesce(string_agg(record::text, ' '), '') FROM livewire_idempotency AS record").Scan(&records))
	requireNoSecret(t, "the idempotency records", records, originToken, secret.Secret)
	status, next := rawAPI(t, application, http.MethodPost, "/projects/private/origin-webhook-secret", nil)
	require.Equal(t, http.StatusOK, status)
	require.NotContains(t, next, secret.Secret, "a second rotation answers a new secret, never the former one")

	status, unhooked := rawAPI(t, application, http.MethodPatch, "/projects/private", map[string]any{"clearOriginWebhookSecret": true})
	require.Equal(t, http.StatusOK, status, unhooked)
	var webhookSecrets int
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT count(*) FROM projects WHERE origin_webhook_secret IS NOT NULL OR origin_webhook_secret_former IS NOT NULL").Scan(&webhookSecrets))
	require.Zero(t, webhookSecrets, "clearOriginWebhookSecret removes the secret and the former one")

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

func TestOnlyAnAdminWritesTheOriginSecretsAndOnlyForAnHTTPSOrigin(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	status, _ := rawAPI(t, application, http.MethodPost, "/projects", projectRequest("private"))
	require.Equal(t, http.StatusCreated, status)
	_, memberKey := application.IssueKey(t, "member", model.RoleMember)
	credential := map[string]any{"originCredential": map[string]string{"user": "builder", "token": originToken}}

	status, _ = rawCall(t, application, apiCall{key: memberKey, method: http.MethodPatch, path: "/projects/private", body: credential})
	require.Equal(t, http.StatusForbidden, status, "a member sets no credential")
	status, body := rawCall(t, application, apiCall{key: memberKey, method: http.MethodPost, path: "/projects/private/origin-webhook-secret"})
	require.Equal(t, http.StatusForbidden, status, "a member makes no webhook secret")
	require.NotContains(t, body, "whsec_")

	ssh := projectRequest("by-ssh")
	ssh.OriginURL, ssh.DefaultBranch = new("ssh://example.com/by-ssh.git"), nil
	status, _ = rawAPI(t, application, http.MethodPost, "/projects", ssh)
	require.Equal(t, http.StatusCreated, status)
	status, refused := rawAPI(t, application, http.MethodPatch, "/projects/by-ssh", credential)
	require.Equal(t, http.StatusBadRequest, status, "a credential only with an https origin")
	require.Contains(t, refused, "originCredential")
	requireNoSecret(t, "the refusal", refused, originToken)
	status, _ = rawAPI(t, application, http.MethodPost, "/projects/by-ssh/origin-webhook-secret", nil)
	require.Equal(t, http.StatusBadRequest, status, "a webhook secret only for an https origin")
	status, _ = rawAPI(t, application, http.MethodPost, "/projects/missing/origin-webhook-secret", nil)
	require.Equal(t, http.StatusNotFound, status)
}
