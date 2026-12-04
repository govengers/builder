package server_test

import (
	"io"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	gin.SetMode(gin.ReleaseMode)
	goleak.VerifyTestMain(postgres.Main(m))
}

// get answers the status and body of a GET with the key, none when empty.
func get(t *testing.T, application *testapplication.Application, path, key string) (int, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, application.Server.URL+path, nil)
	require.NoError(t, err)
	if key != "" {
		request.Header.Set("X-API-Key", key)
	}
	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }() // read-only response
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(body)
}

func TestRoutes(t *testing.T) {
	t.Parallel()
	gitRemote := func(options *server.Options) {
		options.Public = func(router gin.IRouter) {
			router.GET("/git/:repository/info/refs", func(ginContext *gin.Context) { ginContext.Status(http.StatusNoContent) })
		}
	}
	application := testapplication.New(t, postgres, gitRemote)
	testCases := []struct {
		name       string
		path       string
		key        string
		wantStatus int
		wantBody   string
	}{
		{name: "liveness needs no key", path: "/api/health", wantStatus: http.StatusOK},
		{name: "readiness checks the database", path: "/api/ready", wantStatus: http.StatusOK, wantBody: `"database"`},
		{name: "the version needs no key", path: server.VersionPath, wantStatus: http.StatusOK, wantBody: `{"version":"test"}`},
		{name: "every API route needs a key", path: "/api/v1/runs", wantStatus: http.StatusUnauthorized, wantBody: `"unauthenticated"`},
		{name: "a wrong key is refused", path: "/api/v1/runs", key: "bld_wrong", wantStatus: http.StatusUnauthorized, wantBody: `"invalid_api_key"`},
		{name: "the key in X-API-Key", path: "/api/v1/runs", key: testapplication.AdminKey, wantStatus: http.StatusOK, wantBody: `"items":[]`},
		{name: "the git routes are outside the API key (B64)", path: "/git/builder.git/info/refs", wantStatus: http.StatusNoContent},
		{name: "an unknown git path is 404", path: "/git/builder.git/git-upload-pack", wantStatus: http.StatusNotFound, wantBody: `"not_found"`},
		{name: "an unknown path answers the error body", path: "/api/v1/nothing", key: testapplication.AdminKey, wantStatus: http.StatusNotFound, wantBody: `"not_found"`},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			status, body := get(t, application, testCase.path, testCase.key)
			require.Equal(t, testCase.wantStatus, status, body)
			require.Contains(t, body, testCase.wantBody)
		})
	}
}

func TestEverySocketUnitHasItsWideEvent(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "sandbox:1"}, nil)
	require.NoError(t, err)
	application.Events.Await(t, "project.name", "builder") // the REST request recorded its project (LOG-003)

	pushes, err := admin.SubscribeProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "builder"})
	require.NoError(t, err)
	snapshot := <-pushes
	require.NoError(t, snapshot.Err)
	require.Equal(t, livewire.PushReplace, snapshot.Kind)
	subscribed := application.Events.Await(t, "livewire.target", "projects.item")
	require.Equal(t, "success", subscribed["outcome"], "the subscribe frame emitted its own event")
}

func TestSocketWithoutAKeyIsRefused(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	anonymous := application.Client(t, "bld_unknown")
	pushes, err := anonymous.SubscribeRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err)
	refused := <-pushes
	var ended *client.EndedError
	require.ErrorAs(t, refused.Err, &ended)
}

func TestNewRouterNeedsItsOptions(t *testing.T) {
	t.Parallel()
	_, err := server.NewRouter(&server.Options{})
	require.Error(t, err)
}

func TestTheUIAnswersEveryPathOutsideTheServersOwn(t *testing.T) {
	t.Parallel()
	ui := func(options *server.Options) {
		options.UI = http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(writer, "the ui") })
	}
	application := testapplication.New(t, postgres, ui)
	for path, want := range map[string]struct {
		status int
		body   string
	}{
		"/":                     {http.StatusOK, "the ui"},
		"/runs/0192":            {http.StatusOK, "the ui"},
		"/api/v1/unknown":       {http.StatusNotFound, `"not_found"`},
		"/api/unknown":          {http.StatusNotFound, `"not_found"`},
		"/auth/unknown":         {http.StatusNotFound, `"not_found"`},
		"/git/project.git/HEAD": {http.StatusNotFound, `"not_found"`},
		"/auth/me":              {http.StatusUnauthorized, `"unauthenticated"`},
		"/api":                  {http.StatusNotFound, `"not_found"`},
		"/auth":                 {http.StatusNotFound, `"not_found"`},
		"/git":                  {http.StatusNotFound, `"not_found"`},
		"/apis":                 {http.StatusOK, "the ui"},
	} {
		status, body := get(t, application, path, "")
		require.Equal(t, want.status, status, path+" "+body)
		require.Contains(t, body, want.body, path)
	}
}

func TestAPausedServerServesTheUIsFilesAndRefusesTheSignIn(t *testing.T) {
	t.Parallel()
	paused := func(options *server.Options) {
		options.UI = http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(writer, "the ui") })
		options.Available = func() error { return leadership.ErrNotLeading }
	}
	application := testapplication.New(t, postgres, paused)
	for path, want := range map[string]int{
		"/":                http.StatusOK, // embedded, no record read: the page loads and shows its first request's 503
		"/runs/0192":       http.StatusOK,
		"/api/health":      http.StatusOK,
		"/api/v1/projects": http.StatusServiceUnavailable,
		"/auth/me":         http.StatusServiceUnavailable, // B81: the session reads the keys
		"/api/unknown":     http.StatusServiceUnavailable,
	} {
		status, body := get(t, application, path, "")
		require.Equal(t, want, status, path+" "+body)
	}
	login := send(t, application, browserRequest{method: http.MethodPost, path: "/auth/login", body: `{"key":"` + testapplication.AdminKey + `"}`, headers: map[string]string{"Content-Type": "application/json"}})
	require.Equal(t, http.StatusServiceUnavailable, login, "a sign-in reads the keys, so a paused server refuses it")
}
