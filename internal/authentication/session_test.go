package authentication_test

import (
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/govengers/auth"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// browser is a server with the session routes and one API route behind the middleware, and a
// client that keeps cookies as a browser does.
type browser struct {
	server *httptest.Server
	client *http.Client
	keys   *service.KeyService
	auth   *authentication.Authentication
}

func newBrowser(t *testing.T, refresh time.Duration) *browser {
	t.Helper()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	require.NoError(t, keys.EnsureBootstrapAdmin(t.Context(), testapplication.AdminKey))
	authenticator, err := authentication.New(&authentication.Options{KeyService: keys, InsecureCookie: true, RefreshInterval: refresh})
	require.NoError(t, err)
	serveMux := http.NewServeMux()
	auth.RegisterRoutes(serveMux, authenticator.Routes())
	serveMux.Handle("GET /api/v1/runs", authenticator.Middleware(auth.IdentityHandler()))
	server := httptest.NewServer(serveMux)
	t.Cleanup(server.Close)
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	client := server.Client()
	client.Jar = jar
	return &browser{server: server, client: client, keys: keys, auth: authenticator}
}

// answer is what a test reads of a response: the body is read and closed already.
type answer struct {
	StatusCode int
	Header     http.Header
}

func (b *browser) do(t *testing.T, method, path, body string, headers map[string]string) answer {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, b.server.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := b.client.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return answer{StatusCode: response.StatusCode, Header: response.Header}
}

func (b *browser) login(t *testing.T, key string) answer {
	t.Helper()
	return b.do(t, http.MethodPost, authentication.LoginPath, `{"key":"`+key+`"}`, map[string]string{"Content-Type": "application/json"})
}

func (b *browser) status(t *testing.T, path string) int {
	t.Helper()
	return b.do(t, http.MethodGet, path, "", nil).StatusCode
}

func TestASignInWithAKeyGivesAnHttpOnlyStrictSession(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	require.Equal(t, http.StatusUnauthorized, browser.status(t, "/api/v1/runs"))
	response := browser.login(t, testapplication.AdminKey)
	require.Equal(t, http.StatusOK, response.StatusCode)
	cookie := response.Header.Get("Set-Cookie")
	require.Contains(t, cookie, "HttpOnly")
	require.Contains(t, cookie, "SameSite=Strict")
	require.NotContains(t, cookie, testapplication.AdminKey)
	require.Equal(t, http.StatusOK, browser.status(t, "/api/v1/runs"))
	require.Equal(t, http.StatusOK, browser.status(t, authentication.IdentityPath))

	// the socket's upgrade carries the cookie, never the key
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/socket", nil)
	for _, stored := range browser.client.Jar.Cookies(request.URL.ResolveReference(mustURL(t, browser.server.URL))) {
		request.AddCookie(stored)
	}
	identity, err := browser.auth.Identify(t.Context(), request)
	require.NoError(t, err)
	require.Contains(t, identity.Roles, string(model.RoleAdmin))

	require.Equal(t, http.StatusNoContent, browser.do(t, http.MethodPost, authentication.LogoutPath, "", nil).StatusCode)
	require.Equal(t, http.StatusUnauthorized, browser.status(t, "/api/v1/runs"))
	_, err = browser.auth.Identify(t.Context(), request)
	require.ErrorIs(t, err, auth.ErrUnauthenticated)
}

func TestASignInIsRefused(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	json := map[string]string{"Content-Type": "application/json"}
	testCases := []struct {
		name    string
		body    string
		headers map[string]string
		want    int
	}{
		{name: "with an unknown key", body: `{"key":"bld_unknown"}`, headers: json, want: http.StatusUnauthorized},
		{name: "without a key", body: `{}`, headers: json, want: http.StatusBadRequest},
		{name: "from a form", body: "key=" + testapplication.AdminKey, headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, want: http.StatusBadRequest},
		{name: "from another site", body: `{"key":"` + testapplication.AdminKey + `"}`, headers: map[string]string{"Content-Type": "application/json", "Sec-Fetch-Site": "cross-site"}, want: http.StatusBadRequest},
		{name: "with content after the value", body: `{"key":"` + testapplication.AdminKey + `"} {"key":"x"}`, headers: json, want: http.StatusBadRequest},
		{name: "past the size limit", body: `{"key":"` + testapplication.AdminKey + `"}` + strings.Repeat(" ", 5000), headers: json, want: http.StatusBadRequest},
		{name: "with an unknown field", body: `{"key":"` + testapplication.AdminKey + `","role":"admin"}`, headers: json, want: http.StatusBadRequest},
		{name: "from another origin", body: `{"key":"` + testapplication.AdminKey + `"}`, headers: map[string]string{"Content-Type": "application/json", "Origin": "https://example.com"}, want: http.StatusBadRequest},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			response := browser.do(t, http.MethodPost, authentication.LoginPath, testCase.body, testCase.headers)
			require.Equal(t, testCase.want, response.StatusCode)
			require.Empty(t, response.Header.Get("Set-Cookie"))
		})
	}
	require.Equal(t, http.StatusUnauthorized, browser.status(t, "/api/v1/runs"))
}

func TestARevokedKeyEndsItsSessionAtTheNextRefresh(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, time.Millisecond)
	issued, err := browser.keys.Create(t.Context(), model.NewAPIKey{Name: "browser", Role: model.RoleMember})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, browser.login(t, issued.Secret).StatusCode)
	require.Equal(t, http.StatusOK, browser.status(t, "/api/v1/runs"))
	admin, err := browser.keys.Authenticate(t.Context(), testapplication.AdminKey)
	require.NoError(t, err)
	_, err = browser.keys.Revoke(auth.WithIdentity(t.Context(), actor.IdentityOf(*admin)), issued.ID)
	require.NoError(t, err)
	time.Sleep(5 * time.Millisecond) // past the refresh interval: a deadline, not a poll
	require.Equal(t, http.StatusUnauthorized, browser.status(t, "/api/v1/runs"))
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(raw)
	require.NoError(t, err)
	return parsed
}

func TestARevocationMarkRetiresAtItsDeadline(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	// The refusal is checked under a mark that outlives the login: a mark of 20 ms retired before
	// a slow login was checked, and the key, still active in the record, signed in.
	marked, err := browser.keys.Create(t.Context(), model.NewAPIKey{Name: "marked", Role: model.RoleMember})
	require.NoError(t, err)
	browser.auth.KeyRevoked(marked.ID)
	require.Equal(t, http.StatusUnauthorized, browser.login(t, marked.Secret).StatusCode, "a session is never issued for a marked key")

	// 250 ms: no read right after the mark can race it, and nothing slow runs in between
	browser.auth.SetMarkLifetime(250 * time.Millisecond)
	short, err := browser.keys.Create(t.Context(), model.NewAPIKey{Name: "short", Role: model.RoleMember})
	require.NoError(t, err)
	browser.auth.KeyRevoked(short.ID)
	require.Equal(t, 2, browser.auth.Marks(), "a second key is marked beside the first")
	require.Eventually(t, func() bool { return browser.auth.Marks() == 1 }, 5*time.Second, 5*time.Millisecond, "the short mark retires, the long one stays")
}

func TestASignInThatRacedTheRevocationEndsTheSessionItIssued(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	issued, err := browser.keys.Create(t.Context(), model.NewAPIKey{Name: "racing", Role: model.RoleMember})
	require.NoError(t, err)
	identity := actor.IdentityOf(issued.APIKey)
	// the key was read as active; its revocation's mark lands before the session is checked
	browser.auth.KeyRevoked(issued.ID)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, authentication.LoginPath, nil)
	require.ErrorIs(t, browser.auth.StartSession(recorder, request, identity), auth.ErrUnauthenticated)
	cookies := recorder.Result().Cookies()
	require.NotEmpty(t, cookies)
	// the issued session is gone from the store, not only refused by the mark
	browser.auth.ForgetMark(issued.ID)
	replay := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/socket", nil)
	replay.AddCookie(cookies[0])
	_, err = browser.auth.Identify(t.Context(), replay)
	require.ErrorIs(t, err, auth.ErrUnauthenticated)
	require.Equal(t, -1, cookies[len(cookies)-1].MaxAge, "the cookie is expired too")
}

func TestARepeatedRevocationKeepsOneMark(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	// 250 ms: the first mark outlives the two calls that follow (30 ms did not under a 40 ms gap);
	// a second timer of an hour would keep the mark past the Eventually
	browser.auth.SetMarkLifetime(250 * time.Millisecond)
	issued, err := browser.keys.Create(t.Context(), model.NewAPIKey{Name: "twice", Role: model.RoleMember})
	require.NoError(t, err)
	browser.auth.KeyRevoked(issued.ID)
	browser.auth.SetMarkLifetime(time.Hour) // a second timer would hold the mark for an hour
	browser.auth.KeyRevoked(issued.ID)
	require.Equal(t, 1, browser.auth.Marks())
	require.Eventually(t, func() bool { return browser.auth.Marks() == 0 }, 5*time.Second, 5*time.Millisecond, "the first timer retires the mark")

	// The other order: a second timer of 50 ms would retire a mark of an hour, which the first
	// order cannot show (the first timer drops the mark either way).
	held, err := browser.keys.Create(t.Context(), model.NewAPIKey{Name: "held", Role: model.RoleMember})
	require.NoError(t, err)
	browser.auth.SetMarkLifetime(time.Hour)
	browser.auth.KeyRevoked(held.ID)
	browser.auth.SetMarkLifetime(50 * time.Millisecond)
	browser.auth.KeyRevoked(held.ID)
	time.Sleep(300 * time.Millisecond) // a wait for what must not happen: the second's lifetime and more
	require.Equal(t, 1, browser.auth.Marks(), "the second revocation set no timer of its own")
}

// heldRequest is a log stream's upgrade request as the API's middleware passes it on: the
// session's identity in its context and the cookies given, in order.
func heldRequest(t *testing.T, browser *browser, cookies ...*http.Cookie) *http.Request {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/runs/x/log", nil)
	for _, cookie := range cookies {
		request.AddCookie(cookie)
	}
	identity, err := browser.auth.Identify(t.Context(), request)
	require.NoError(t, err)
	return request.WithContext(auth.WithIdentity(request.Context(), identity))
}

// sessionOf signs the browser in with the key and answers its cookie.
func sessionOf(t *testing.T, browser *browser, key string) *http.Cookie {
	t.Helper()
	response := browser.login(t, key)
	require.Equal(t, http.StatusOK, response.StatusCode)
	cookies := (&http.Response{Header: response.Header}).Cookies()
	require.NotEmpty(t, cookies)
	return cookies[0]
}

// ended says whether gone is closed.
func ended(gone <-chan struct{}) bool {
	select {
	case <-gone:
		return true
	default:
		return false
	}
}

func TestAStreamWhoseSessionSignedOutBeforeItRegisteredEnds(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	cookie := sessionOf(t, browser, testapplication.AdminKey)
	request := heldRequest(t, browser, cookie)
	// the sign-out completes after the stream authenticated and before it registers
	browser.auth.BeforeHold(func() {
		require.Equal(t, http.StatusNoContent, browser.do(t, http.MethodPost, authentication.LogoutPath, "", map[string]string{"Cookie": cookie.String()}).StatusCode)
	})
	gone, release := browser.auth.Hold(request)
	defer release()
	require.True(t, ended(gone), "a stream of a session that signed out meanwhile ends at once")
}

func TestAStreamIsHeldUnderExactlyTheSessionCookie(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	real := sessionOf(t, browser, testapplication.AdminKey)
	require.Equal(t, browser.auth.CookieName(), real.Name)
	// a sibling site's cookie whose name ends like the session's comes first
	decoy := &http.Cookie{Name: "x_" + real.Name, Value: "decoy", Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode}
	gone, release := browser.auth.Hold(heldRequest(t, browser, decoy, real))
	defer release()
	require.False(t, ended(gone))
	require.Equal(t, http.StatusNoContent, browser.do(t, http.MethodPost, authentication.LogoutPath, "", map[string]string{"Cookie": real.String()}).StatusCode)
	require.True(t, ended(gone), "the sign-out with the real cookie ends the stream")
}
