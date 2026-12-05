package server_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	livewireclient "github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// signIn signs a browser in with the key and answers its session cookie.
func signIn(t *testing.T, application *testapplication.Application, key string) *http.Cookie {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, application.Server.URL+"/auth/login", strings.NewReader(`{"key":"`+key+`"}`))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Len(t, response.Cookies(), 1)
	return response.Cookies()[0]
}

// browserRequest is a request as a browser or a script sends it.
type browserRequest struct {
	method, path, body string
	headers            map[string]string
	cookie             *http.Cookie
}

// send sends the request and answers its status.
func send(t *testing.T, application *testapplication.Application, sent browserRequest) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), sent.method, application.Server.URL+sent.path, strings.NewReader(sent.body))
	require.NoError(t, err)
	for name, value := range sent.headers {
		request.Header.Set(name, value)
	}
	if sent.cookie != nil {
		request.AddCookie(sent.cookie)
	}
	response, err := application.Server.Client().Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response.StatusCode
}

// dial opens the live socket with the cookie and the origin; it answers the connection, or nil
// and the status of a refused upgrade.
func dial(t *testing.T, application *testapplication.Application, cookie *http.Cookie, origin string) (*websocket.Conn, int) {
	t.Helper()
	return dialPath(t, application, "/api/v1/socket", http.Header{"Cookie": {cookie.String()}, "Origin": {origin}})
}

// dialPath opens the WebSocket at path with the headers.
func dialPath(t *testing.T, application *testapplication.Application, path string, header http.Header) (*websocket.Conn, int) {
	t.Helper()
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(application.Server.URL, "http")+path, header)
	if response != nil {
		_ = response.Body.Close() // the upgrade's body is empty
	}
	if err != nil {
		require.NotNil(t, response, err)
		return nil, response.StatusCode
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection, http.StatusSwitchingProtocols
}

// closeCode reads the socket until it closes and answers the close code, failing after a second.
func closeCode(t *testing.T, connection *websocket.Conn) int {
	t.Helper()
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(time.Second)))
	for {
		_, _, err := connection.ReadMessage()
		if err == nil {
			continue
		}
		var closed *websocket.CloseError
		require.ErrorAs(t, err, &closed, "the socket did not close within a second")
		return closed.Code
	}
}

func TestACookieCannotCarryAWriteFromAnotherOrigin(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "target", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "target", Recipe: "check"}, nil)
	require.NoError(t, err)
	cookie := signIn(t, application, testapplication.AdminKey)
	// the request of the review: the cookie only, a body a form could send, a sibling origin
	forged := map[string]string{"Content-Type": "text/plain", "Origin": "https://evil.example.com", "Sec-Fetch-Site": "same-site"}
	// every body is valid: the same requests from the page's own origin succeed (below), so only
	// the origin refuses them here
	writes := []struct {
		method, path, body string
		succeeds           int
	}{
		{http.MethodPost, "/api/v1/projects", `{"name":"forged","image":"sandbox:1","recipes":[{"name":"check","command":["true"],"timeoutSeconds":60,"kind":"check"}]}`, http.StatusCreated},
		{http.MethodPost, "/api/v1/runs", `{"project":"target","recipe":"check"}`, http.StatusCreated},
		{http.MethodPost, "/api/v1/runs/" + requested.ID.String() + "/cancel", ``, http.StatusOK},
		{http.MethodPost, "/api/v1/keys", `{"name":"forged","role":"admin"}`, http.StatusCreated},
		{http.MethodPost, "/api/v1/batch", `[{"target":"createKey","body":{"name":"forged-batch","role":"admin"}}]`, http.StatusOK},
		{http.MethodPost, "/auth/logout", ``, http.StatusNoContent},
	}
	withoutOrigin := map[string]string{"Content-Type": "text/plain", "Sec-Fetch-Site": "cross-site"}
	for _, write := range writes {
		require.Equal(t, http.StatusForbidden, send(t, application, browserRequest{method: write.method, path: write.path, body: write.body, headers: forged, cookie: cookie}), write.path)
		require.Equal(t, http.StatusForbidden, send(t, application, browserRequest{method: write.method, path: write.path, body: write.body, headers: withoutOrigin, cookie: cookie}), write.path)
	}
	// nothing happened: no project, the run still waits, no key; the cookie still works
	_, err = admin.GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "forged"})
	require.Error(t, err)
	run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, run.State)
	keys, err := admin.GetKeys(t.Context())
	require.NoError(t, err)
	require.Len(t, keys.Items, 1)
	runs, err := admin.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err)
	require.Len(t, runs.Items, 1)
	require.Equal(t, http.StatusOK, send(t, application, browserRequest{method: http.MethodGet, path: "/api/v1/projects", cookie: cookie}))

	// the same requests, body and type unchanged, from the page's own origin pass, so the bodies
	// were valid and the origin alone refused them above
	same := map[string]string{"Content-Type": "text/plain", "Origin": application.Server.URL, "Sec-Fetch-Site": "same-origin"}
	for _, write := range writes {
		require.Equal(t, write.succeeds, send(t, application, browserRequest{method: write.method, path: write.path, body: write.body, headers: same, cookie: cookie}), write.path)
	}
	keys, err = admin.GetKeys(t.Context())
	require.NoError(t, err)
	require.Len(t, keys.Items, 3, "the key and the batch's key")
	// the CLI's write: a key, no browser headers
	cli := map[string]string{"Content-Type": "application/json", "Authorization": "Bearer " + testapplication.AdminKey}
	require.Equal(t, http.StatusCreated, send(t, application, browserRequest{method: http.MethodPost, path: "/api/v1/runs", body: `{"project":"target","recipe":"check"}`, headers: cli}))
}

func TestACookieCannotOpenASocketFromAnotherOrigin(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	cookie := signIn(t, application, testapplication.AdminKey)
	connection, status := dial(t, application, cookie, "https://evil.example.com")
	require.Nil(t, connection)
	require.Equal(t, http.StatusForbidden, status)
	connection, status = dial(t, application, cookie, application.Server.URL)
	require.NotNil(t, connection)
	require.Equal(t, http.StatusSwitchingProtocols, status)
}

func TestARevokedKeyClosesItsSessionsAndSocketsAtOnce(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	id, key := application.IssueKey(t, "browser", model.RoleMember)
	cookie := signIn(t, application, key)
	connection, _ := dial(t, application, cookie, application.Server.URL)
	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: id}, nil)
	require.NoError(t, err)
	require.Equal(t, 4401, closeCode(t, connection))
	require.Equal(t, http.StatusUnauthorized, send(t, application, browserRequest{method: http.MethodGet, path: "/api/v1/projects", cookie: cookie}))
	require.Equal(t, http.StatusUnauthorized, send(t, application, browserRequest{method: http.MethodGet, path: "/auth/me", cookie: cookie}))
}

func TestASignOutClosesItsSocketsAndKeepsTheOthers(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, key := application.IssueKey(t, "two tabs", model.RoleMember)
	leaving, staying := signIn(t, application, key), signIn(t, application, key)
	closing, _ := dial(t, application, leaving, application.Server.URL)
	open, _ := dial(t, application, staying, application.Server.URL)
	require.Equal(t, http.StatusNoContent, send(t, application, browserRequest{method: http.MethodPost, path: "/auth/logout", cookie: leaving}))
	require.Equal(t, 4401, closeCode(t, closing))
	require.NoError(t, open.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
	_, _, err := open.ReadMessage()
	var closed *websocket.CloseError
	require.NotErrorAs(t, err, &closed, "the other session's socket stays open")
	require.Equal(t, http.StatusOK, send(t, application, browserRequest{method: http.MethodGet, path: "/api/v1/projects", cookie: staying}))
}

func TestAWriteWhoseKeyWasRevokedMeanwhileCommitsNothing(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	actingID, acting := application.IssueKey(t, "slow", model.RoleAdmin)
	body, sending := io.Pipe()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, application.Server.URL+"/api/v1/keys", body)
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+acting)
	answered := make(chan int, 1)
	go func() {
		response, err := application.Server.Client().Do(request)
		if err != nil {
			answered <- 0
			return
		}
		_ = response.Body.Close() // the status is the answer
		answered <- response.StatusCode
	}()
	// the request authenticated and waits for its body; the key is revoked meanwhile
	_, err = sending.Write([]byte(`{"name":"minted",`))
	require.NoError(t, err)
	_, err = application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: actingID}, nil)
	require.NoError(t, err)
	_, err = sending.Write([]byte(`"role":"admin"}`))
	require.NoError(t, err)
	require.NoError(t, sending.Close())
	status := <-answered
	require.Equal(t, http.StatusUnauthorized, status)
	keys, err := application.Client(t, testapplication.AdminKey).GetKeys(t.Context())
	require.NoError(t, err)
	for _, key := range keys.Items {
		require.NotEqual(t, "minted", key.Name, "no key was minted")
	}
}

func TestParallelRevocationsByTwoAdminsNeverDeadlock(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, second := application.IssueKey(t, "second admin", model.RoleAdmin)
	admins := []*apiclient.Client{application.Client(t, testapplication.AdminKey), application.Client(t, second)}
	started := time.Now()
	for round := range 5 {
		members := make([]uuid.UUID, 8)
		for index := range members {
			members[index], _ = application.IssueKey(t, fmt.Sprintf("member %d.%d", round, index), model.RoleMember)
		}
		failures := make(chan error, len(members))
		var revoking sync.WaitGroup
		for index, id := range members {
			revoking.Go(func() {
				_, err := admins[index%2].RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: id}, nil)
				failures <- err
			})
		}
		revoking.Wait()
		close(failures)
		for err := range failures {
			require.NoError(t, err, "round %d", round)
		}
	}
	require.Less(t, time.Since(started), 10*time.Second)
}

// post sends a JSON body with the key and answers the status.
func post(t *testing.T, application *testapplication.Application, key, path, body string) int {
	t.Helper()
	return send(t, application, browserRequest{method: http.MethodPost, path: path, body: body, headers: map[string]string{"Content-Type": "application/json", "Authorization": "Bearer " + key}})
}

func TestABatchThatRevokesMayOnlyRevoke(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, second := application.IssueKey(t, "second admin", model.RoleAdmin)
	admins := []string{testapplication.AdminKey, second}
	for round := range 5 {
		old := make([]uuid.UUID, 2)
		for index := range old {
			old[index], _ = application.IssueKey(t, fmt.Sprintf("old %d.%d", round, index), model.RoleMember)
		}
		statuses := make(chan int, 2)
		var rotating sync.WaitGroup
		for index, key := range admins {
			rotating.Go(func() {
				// a key rotation in one batch: create the new key, revoke the old one
				body := fmt.Sprintf(`[{"target":"createKey","body":{"name":"new %d.%d","role":"member"}},{"target":"revokeKey","params":{"id":"%s"}}]`, round, index, old[index])
				statuses <- post(t, application, key, "/api/v1/batch", body)
			})
		}
		rotating.Wait()
		close(statuses)
		for status := range statuses {
			require.Equal(t, http.StatusBadRequest, status, "round %d", round)
		}
	}
	// nothing of a refused batch stays: no new key, every old key still active
	keys, err := application.Client(t, testapplication.AdminKey).GetKeys(t.Context())
	require.NoError(t, err)
	require.Len(t, keys.Items, 2+5*2)
	for _, key := range keys.Items {
		require.Nil(t, key.RevokedAt, key.Name)
	}
	// the other order is refused too, and a batch of revocations alone runs
	victims := []uuid.UUID{}
	for index := range 2 {
		id, _ := application.IssueKey(t, fmt.Sprintf("victim %d", index), model.RoleMember)
		victims = append(victims, id)
	}
	require.Equal(t, http.StatusBadRequest, post(t, application, testapplication.AdminKey, "/api/v1/batch",
		fmt.Sprintf(`[{"target":"revokeKey","params":{"id":"%s"}},{"target":"createKey","body":{"name":"after","role":"member"}}]`, victims[0])))
	require.Equal(t, http.StatusOK, post(t, application, testapplication.AdminKey, "/api/v1/batch",
		fmt.Sprintf(`[{"target":"revokeKey","params":{"id":"%s"}},{"target":"revokeKey","params":{"id":"%s"}}]`, victims[0], victims[1])))
}

func TestARevocationRacingWritesAndRevocationsNeverDeadlocks(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, writer := application.IssueKey(t, "writing admin", model.RoleAdmin)
	_, batcher := application.IssueKey(t, "batch revoking admin", model.RoleAdmin)
	started := time.Now()
	for round := range 8 {
		targets := make([]uuid.UUID, 3)
		for index := range targets {
			targets[index], _ = application.IssueKey(t, fmt.Sprintf("target %d.%d", round, index), model.RoleMember)
		}
		statuses := make(chan int, 3)
		var racing sync.WaitGroup
		// (b) a batch of ordinary writes by one admin
		racing.Go(func() {
			statuses <- post(t, application, writer, "/api/v1/batch", fmt.Sprintf(
				`[{"target":"createProject","body":{"name":"race-%d","image":"sandbox:1"}},{"target":"createKey","body":{"name":"made %d","role":"member"}}]`, round, round))
		})
		// a plain revocation by another
		racing.Go(func() {
			statuses <- send(t, application, browserRequest{method: http.MethodDelete, path: "/api/v1/keys/" + targets[0].String(), headers: map[string]string{"Authorization": "Bearer " + testapplication.AdminKey}})
		})
		// (c) a batch of revocations alone by a third
		racing.Go(func() {
			statuses <- post(t, application, batcher, "/api/v1/batch", fmt.Sprintf(
				`[{"target":"revokeKey","params":{"id":"%s"}},{"target":"revokeKey","params":{"id":"%s"}}]`, targets[1], targets[2]))
		})
		racing.Wait()
		close(statuses)
		for status := range statuses {
			require.Less(t, status, 300, "round %d", round)
		}
	}
	require.Less(t, time.Since(started), 15*time.Second)
}

func TestTheLogStreamTakesTheCookieOnlyFromItsOwnOriginAndTheKeyFromAnyClient(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "logs", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "logs", Recipe: "check"}, nil)
	require.NoError(t, err)
	path := "/api/v1/runs/" + requested.ID.String() + "/log?offset=0"
	cookie := signIn(t, application, testapplication.AdminKey)

	for name, header := range map[string]http.Header{
		"a sibling origin":       {"Cookie": {cookie.String()}, "Origin": {"https://evil.example.com"}, "Sec-Fetch-Site": {"same-site"}},
		"a cross-site fetch":     {"Cookie": {cookie.String()}, "Sec-Fetch-Site": {"cross-site"}},
		"neither key nor cookie": {"Origin": {application.Server.URL}},
	} {
		connection, status := dialPath(t, application, path, header)
		require.Nil(t, connection, name)
		require.Contains(t, []int{http.StatusForbidden, http.StatusUnauthorized}, status, name)
	}
	// the browser: its cookie from its own origin
	connection, status := dialPath(t, application, path, http.Header{"Cookie": {cookie.String()}, "Origin": {application.Server.URL}, "Sec-Fetch-Site": {"same-origin"}})
	require.NotNil(t, connection)
	require.Equal(t, http.StatusSwitchingProtocols, status)
	// the CLI: the key in a header, no browser headers
	connection, status = dialPath(t, application, path, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.NotNil(t, connection)
	require.Equal(t, http.StatusSwitchingProtocols, status)
}

// openLog opens the log stream of a waiting run with the headers, which stays open; the channel
// gets its close code once it closes (a read with a deadline would break the connection, so one
// reader reads until the end).
func openLog(t *testing.T, application *testapplication.Application, run uuid.UUID, header http.Header) <-chan websocket.CloseError {
	t.Helper()
	connection, status := dialPath(t, application, "/api/v1/runs/"+run.String()+"/log?offset=0", header)
	require.Equal(t, http.StatusSwitchingProtocols, status)
	closed := make(chan websocket.CloseError, 1)
	go func() {
		for {
			_, _, err := connection.ReadMessage()
			if err == nil {
				continue
			}
			var closing *websocket.CloseError
			if errors.As(err, &closing) {
				closed <- *closing
			} else {
				closed <- websocket.CloseError{Text: err.Error()}
			}
			return
		}
	}()
	return closed
}

// closesGone fails unless the stream closes within a second with the live socket's code and
// reason of a gone identity.
func closesGone(t *testing.T, closed <-chan websocket.CloseError) {
	t.Helper()
	select {
	case got := <-closed:
		require.Equal(t, websocket.CloseError{Code: 4401, Text: "the identity is gone"}, got)
	case <-time.After(time.Second):
		t.Fatal("the stream did not close within a second")
	}
}

// staysOpen fails when the stream closes within 200 ms.
func staysOpen(t *testing.T, closed <-chan websocket.CloseError) {
	t.Helper()
	select {
	case got := <-closed:
		t.Fatalf("the stream closed: %v", got)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestAnOpenLogStreamEndsWhenItsIdentityIsGone(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "held", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "held", Recipe: "check"}, nil)
	require.NoError(t, err)
	run := requested.ID
	browser := func(cookie *http.Cookie) http.Header {
		return http.Header{"Cookie": {cookie.String()}, "Origin": {application.Server.URL}}
	}

	// a sign-out ends the streams of its session, not those of the key's other session
	keyID, key := application.IssueKey(t, "reader", model.RoleMember)
	leaving, staying := signIn(t, application, key), signIn(t, application, key)
	leavingStream, stayingStream := openLog(t, application, run, browser(leaving)), openLog(t, application, run, browser(staying))
	_, otherKey := application.IssueKey(t, "other", model.RoleMember)
	otherStream := openLog(t, application, run, http.Header{"Authorization": {"Bearer " + otherKey}})
	require.Equal(t, http.StatusNoContent, send(t, application, browserRequest{method: http.MethodPost, path: "/auth/logout", cookie: leaving}))
	closesGone(t, leavingStream)
	staysOpen(t, stayingStream)

	// a revocation ends every stream of the key, by cookie and by bearer key; another key's stays
	bearerStream := openLog(t, application, run, http.Header{"Authorization": {"Bearer " + key}})
	_, err = admin.RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)
	closesGone(t, stayingStream)
	closesGone(t, bearerStream)
	staysOpen(t, otherStream)
}

func TestAnAgentKeySignsNoBrowserIn(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	issued, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	status := send(t, application, browserRequest{
		method: http.MethodPost, path: "/auth/login", body: `{"key":"` + issued.Key + `"}`, headers: map[string]string{"Content-Type": "application/json"},
	})
	require.Equal(t, http.StatusUnauthorized, status, "an agent key dials only the agents' socket (B82)")
}

// A held log stream ends with its session in every way a session ends without a sign-out in this
// process: a new sign-in in the same browser replaces it (at once), it expires, or its refresh
// finds the key revoked by another process (at the next re-check, as the live socket).
func TestAnOpenLogStreamEndsWithItsReplacedExpiredOrRefusedSession(t *testing.T) {
	t.Parallel()
	open := func(t *testing.T, options testapplication.ExecutionOptions) (*testapplication.Application, uuid.UUID, func(cookie *http.Cookie) http.Header) {
		application := testapplication.NewWithExecution(t, postgres, options)
		admin := application.Client(t, testapplication.AdminKey)
		_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "held", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
		require.NoError(t, err)
		requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "held", Recipe: "check"}, nil)
		require.NoError(t, err)
		return application, requested.ID, func(cookie *http.Cookie) http.Header {
			return http.Header{"Cookie": {cookie.String()}, "Origin": {application.Server.URL}}
		}
	}

	t.Run("replaced by a new sign-in", func(t *testing.T) {
		t.Parallel()
		application, run, browser := open(t, testapplication.ExecutionOptions{})
		_, key := application.IssueKey(t, "reader", model.RoleMember)
		former := signIn(t, application, key)
		stream := openLog(t, application, run, browser(former))
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, application.Server.URL+"/auth/login", strings.NewReader(`{"key":"`+key+`"}`))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(former)
		response, err := application.Server.Client().Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusOK, response.StatusCode)
		closesGone(t, stream)
	})

	t.Run("expired", func(t *testing.T) {
		t.Parallel()
		application, run, browser := open(t, testapplication.ExecutionOptions{SessionRefresh: 100 * time.Millisecond, SessionAge: 2 * time.Second})
		_, key := application.IssueKey(t, "reader", model.RoleMember)
		stream := openLog(t, application, run, browser(signIn(t, application, key)))
		staysOpen(t, stream)
		select {
		case got := <-stream:
			require.Equal(t, websocket.CloseError{Code: 4401, Text: "the identity is gone"}, got)
		case <-time.After(5 * time.Second):
			t.Fatal("the stream outlived its session's expiry")
		}
	})

	t.Run("refused at its refresh", func(t *testing.T) {
		t.Parallel()
		application, run, browser := open(t, testapplication.ExecutionOptions{SessionRefresh: 100 * time.Millisecond})
		keyID, key := application.IssueKey(t, "reader", model.RoleMember)
		stream := openLog(t, application, run, browser(signIn(t, application, key)))
		bearer := openLog(t, application, run, http.Header{"Authorization": {"Bearer " + key}})
		staysOpen(t, stream)
		// revoked by another process: no revocation of this one hears of it
		_, err := application.Pool.Exec(t.Context(), "UPDATE api_keys SET revoked_at = now(), revoked_by = id WHERE id = $1", keyID)
		require.NoError(t, err)
		closesGone(t, stream)
		closesGone(t, bearer)
	})
}

// The UI shows who requested a run by the key's name (docs/ui.md): the answer of requestRun, the
// run's item and the runs list carry it.
func TestARunNamesTheKeyThatRequestedIt(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "named", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	_, key := application.IssueKey(t, "ci-runner", model.RoleMember)
	member := application.Client(t, key)
	requested, err := member.RequestRun(t.Context(), api.RequestRunRequest{Project: "named", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.Equal(t, "ci-runner", requested.Run.RequestedByName, "the answer of requestRun")
	item, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Equal(t, "ci-runner", item.RequestedByName, "the run's item, read by another key")
	list, err := admin.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err)
	found := false
	for _, run := range list.Items {
		if run.ID == requested.ID {
			found = true
			require.Equal(t, "ci-runner", run.RequestedByName, "the runs list")
		}
	}
	require.True(t, found, "the run is in the list")
}

// A caller chooses its key's id (D18), so an answer lost after the create still names the key: the
// repeat of the request is 409 not_replayable without the secret (D91), and the caller revokes
// exactly the key of that id. An id already taken is a conflict, one of another version invalid.
func TestACreatedKeyIsTheOneOfTheCallersID(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	id := livewireclient.NewUUIDv7()
	options := &livewireclient.CallOptions{IdempotencyKey: livewireclient.NewIdempotencyKey()}
	issued, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{ID: &id, Name: "ci", Role: api.RoleMember}, options)
	require.NoError(t, err)
	require.Equal(t, id, issued.ID)

	_, err = admin.CreateKey(t.Context(), api.CreateKeyRequest{ID: &id, Name: "ci", Role: api.RoleMember}, options)
	require.True(t, livewireclient.IsNotReplayable(err), "the repeat answers no secret: %v", err)
	revoked, err := admin.RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: id}, nil)
	require.NoError(t, err)
	require.NotNil(t, revoked.RevokedAt)

	_, err = admin.CreateKey(t.Context(), api.CreateKeyRequest{ID: &id, Name: "ci", Role: api.RoleMember}, nil)
	var refused *livewireclient.Error
	require.ErrorAs(t, err, &refused)
	require.Equal(t, http.StatusConflict, refused.Status, "the id is taken")
	other := uuid.New() // a version 4
	_, err = admin.CreateKey(t.Context(), api.CreateKeyRequest{ID: &other, Name: "ci", Role: api.RoleMember}, nil)
	require.ErrorAs(t, err, &refused)
	require.Equal(t, http.StatusBadRequest, refused.Status, "a create takes a UUIDv7")
}
