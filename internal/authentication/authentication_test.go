package authentication_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/govengers/auth"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

func newAuthentication(t *testing.T) (*authentication.Authentication, *service.KeyService) {
	t.Helper()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	require.NoError(t, keys.EnsureBootstrapAdmin(t.Context(), testapplication.AdminKey))
	authenticator, err := authentication.New(&authentication.Options{KeyService: keys})
	require.NoError(t, err)
	return authenticator, keys
}

func TestIdentify(t *testing.T) {
	t.Parallel()
	authenticator, keys := newAuthentication(t)
	issued, err := keys.Create(t.Context(), model.NewAPIKey{Name: "ci", Role: model.RoleMember})
	require.NoError(t, err)
	testCases := []struct {
		name      string
		header    string
		value     string
		wantRole  model.Role
		wantError error
	}{
		{name: "a bearer admin key", header: "Authorization", value: "Bearer " + testapplication.AdminKey, wantRole: model.RoleAdmin},
		{name: "a member key in X-API-Key", header: "X-API-Key", value: issued.Secret, wantRole: model.RoleMember},
		{name: "an unknown key", header: "X-API-Key", value: "bld_unknown", wantError: auth.ErrUnauthenticated},
		{name: "no key", header: "Authorization", value: "Basic eDp5", wantError: auth.ErrUnauthenticated},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/socket", nil)
			request.Header.Set(testCase.header, testCase.value)
			identity, err := authenticator.Identify(t.Context(), request)
			require.ErrorIs(t, err, testCase.wantError)
			if testCase.wantError != nil {
				return
			}
			caller, err := actor.Caller(auth.WithIdentity(t.Context(), identity))
			require.NoError(t, err)
			require.Equal(t, testCase.wantRole, caller.Role)
		})
	}
}

func TestMiddlewareNeedsAKey(t *testing.T) {
	t.Parallel()
	authenticator, _ := newAuthentication(t)
	handler := authenticator.Middleware(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusNoContent) }))
	for key, wantStatus := range map[string]int{"": http.StatusUnauthorized, "bld_unknown": http.StatusUnauthorized, testapplication.AdminKey: http.StatusNoContent} {
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/runs", nil)
		if key != "" {
			request.Header.Set("Authorization", "Bearer "+key)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		require.Equal(t, wantStatus, recorder.Code, "key %q", key)
	}
	_, err := authentication.New(&authentication.Options{})
	require.Error(t, err)
}
