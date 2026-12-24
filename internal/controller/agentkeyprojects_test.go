package controller_test

import (
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// openRoutes answer an agent key other than with 401 or 404, each for its reason: none of them
// gives anything of a project, or of the server's record, to the key.
var openRoutes = map[string]string{
	"GET /api/health":           "anybody's",
	"GET /api/ready":            "anybody's",
	"GET /api/v1/version":       "anybody's",
	"GET /auth/methods":         "anybody's",
	"POST /auth/logout":         "ends the caller's session, of which a key in a header has none",
	"POST /auth/login":          "takes a key in its body: tried below",
	"GET /api/v1/socket":        "a websocket, 400 without an upgrade: dialed below",
	"GET /api/v1/agents/socket": "the agents' socket",
}

// askAs sends the request with the key as a bearer token and answers its status.
func askAs(t *testing.T, method, url, body, key string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", "application/json")
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response.StatusCode
}

// An agent key bound to a project, without an assignment, gets nothing over any route the server
// registers, so a route added later falls into this walk (B175).
func TestABoundAgentKeyGetsNothingOverAnyRoute(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	newProject(t, application, "builder")
	projects, err := application.Client(t, testapplication.AdminKey).GetProjects(t.Context(), apiclient.ProjectsListQuery{})
	require.NoError(t, err)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	bindAgentKey(t, application, keyID, "builder")
	router, ok := application.Handler.(*gin.Engine)
	require.True(t, ok)

	// every parameter names something that exists, where the key could know it
	parameters := regexp.MustCompile(`[:*][A-Za-z0-9]+`)
	named := map[string]string{":name": "builder", ":project": projects.Items[0].ID.String(), ":repository": "builder.git", ":sha256": strings.Repeat("a", 64)}
	for _, route := range router.Routes() {
		path := parameters.ReplaceAllStringFunc(route.Path, func(parameter string) string {
			if value, found := named[parameter]; found {
				return value
			}
			return uuid.NewString()
		})
		if _, open := openRoutes[route.Method+" "+route.Path]; open {
			continue
		}
		require.Contains(t, []int{http.StatusUnauthorized, http.StatusNotFound}, askAs(t, route.Method, application.Server.URL+path, "{}", key), "%s %s", route.Method, route.Path)
	}
	require.Equal(t, http.StatusUnauthorized, askAs(t, http.MethodPost, application.Server.URL+"/auth/login", `{"key":"`+key+`"}`, key))
	// the engine upgrades a socket without an identity and closes it as one whose identity is gone
	socket, response, err := websocket.DefaultDialer.DialContext(t.Context(),
		"ws"+strings.TrimPrefix(application.Server.URL, "http")+"/api/v1/socket", http.Header{"Authorization": {"Bearer " + key}})
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	defer func() { _ = socket.Close() }()
	require.NoError(t, socket.SetReadDeadline(time.Now().Add(testapplication.AwaitDeadline)))
	_, _, err = socket.ReadMessage()
	require.True(t, websocket.IsCloseError(err, livewire.CloseIdentityGone), "%v", err)
}

func bindAgentKey(t *testing.T, application *testapplication.Application, key uuid.UUID, projects ...string) {
	t.Helper()
	_, err := application.Client(t, testapplication.AdminKey).SetKeyProjects(t.Context(),
		apiclient.SetKeyProjectsParameters{ID: key}, api.SetKeyProjectsRequest{Projects: projects}, nil)
	require.NoError(t, err)
}

// With an assignment of its project, a bound agent reaches that project alone, over HTTP too, and
// only as long as the assignment runs (B134, B144, B175).
func TestABoundAgentReachesTheProjectOfItsAssignmentAlone(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	own := assignedRunOf(t, application, "builder", "agent-1")
	foreign := assignedRunOf(t, application, "other", "agent-2")
	keys, err := application.Client(t, testapplication.AdminKey).GetKeys(t.Context())
	require.NoError(t, err)
	var ownKey uuid.UUID
	for _, key := range keys.Items {
		if key.Name == "agent-1" {
			ownKey = key.ID
		}
	}
	bindAgentKey(t, application, ownKey, "builder")

	objects := func(project uuid.UUID) int {
		return requestObjects(t, application, objectsRequest{project: project.String(), key: own.key})
	}
	_, hash := writtenFile(t, "a file")
	blob := func(assignment uuid.UUID) int {
		return requestBlob(t, application, blobRequest{method: http.MethodPut, hash: hash, assignment: assignment.String(), key: own.key, name: "a", body: "a file"})
	}
	require.Equal(t, http.StatusOK, objects(own.assign.Project))
	require.Equal(t, http.StatusCreated, blob(own.assign.Assignment))
	require.Equal(t, http.StatusNotFound, objects(foreign.assign.Project))
	require.Equal(t, http.StatusNotFound, blob(foreign.assign.Assignment))

	_, err = application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: own.assign.Assignment}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return objects(own.assign.Project) == http.StatusNotFound }, testapplication.AwaitDeadline, 20*time.Millisecond)
}

// A key bound while its agent holds work of another project reaches that project no longer, at
// once and though the agent never dials again, and still reaches its own. A list that cannot be
// checked is a request to come again, never let through (B175).
func TestAKeyBoundAwayFromHeldWorkReachesItNoLonger(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	newProject(t, application, "builder")
	newProject(t, application, "other")
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 2, 0)
	own, _ := pushedTo(t, application, agent, "builder")
	foreign, _ := pushedTo(t, application, agent, "other")
	objects := func(project uuid.UUID) int {
		return requestObjects(t, application, objectsRequest{project: project.String(), key: key})
	}
	_, hash := writtenFile(t, "a file")
	blob := func(assignment uuid.UUID) int {
		return requestBlob(t, application, blobRequest{method: http.MethodPut, hash: hash, assignment: assignment.String(), key: key, name: "a", body: "a file"})
	}
	require.Equal(t, http.StatusOK, objects(foreign.Project))

	bindAgentKey(t, application, keyID, "builder")

	require.Equal(t, http.StatusNotFound, objects(foreign.Project))
	require.Equal(t, http.StatusNotFound, blob(foreign.Assignment))
	require.Equal(t, http.StatusOK, objects(own.Project))
	require.Equal(t, http.StatusCreated, blob(own.Assignment))

	_, err := application.Pool.Exec(t.Context(), "ALTER TABLE projects RENAME COLUMN name TO unreadable")
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, objects(own.Project))
	require.Equal(t, http.StatusServiceUnavailable, blob(own.Assignment))
}

// An upload begun before its agent's key was bound away from the run's project records nothing
// (B144, B175).
func TestAnUploadThatOutlivesItsKeysBindingRecordsNothing(t *testing.T) {
	t.Parallel()
	held := assignedToAnAgent(t)
	application := held.application
	newProject(t, application, "other")
	keys, err := application.Client(t, testapplication.AdminKey).GetKeys(t.Context())
	require.NoError(t, err)
	finish := halfUpload(t, held, "out")
	for _, key := range keys.Items {
		if key.Name == "agent-1" {
			bindAgentKey(t, application, key.ID, "other")
		}
	}

	require.Equal(t, http.StatusNotFound, finish())

	require.Empty(t, blobsOf(t, application, held.assign.Project), "nothing of it is left")
	var recorded int
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM run_blobs").Scan(&recorded))
	require.Zero(t, recorded)
}
