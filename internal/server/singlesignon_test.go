package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testissuer"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

var (
	alex = testissuer.User{Subject: "alex-id", Username: "alex", Email: "alex@example.com", Roles: []string{"builder-admin"}}
	sam  = testissuer.User{Subject: "sam-id", Username: "sam", Email: "sam@example.com", Roles: []string{"builder-user"}}
)

// singleSignOn is an application whose people sign in at a test issuer.
type singleSignOn struct {
	*testapplication.Application
	issuer    *testissuer.Issuer
	issuerURL string
}

func newSingleSignOn(t *testing.T, user testissuer.User) singleSignOn {
	t.Helper()
	return newRefreshingSingleSignOn(t, user, 0)
}

// newRefreshingSingleSignOn is newSingleSignOn with sessions that re-check their row every
// refresh; the server's own minute when zero.
func newRefreshingSingleSignOn(t *testing.T, user testissuer.User, refresh time.Duration) singleSignOn {
	t.Helper()
	provider := httptest.NewUnstartedServer(nil)
	address := "http://" + provider.Listener.Addr().String()
	issuer, err := testissuer.New(address, user)
	require.NoError(t, err)
	provider.Config.Handler = issuer
	provider.Start()
	t.Cleanup(provider.Close)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{SessionRefresh: refresh, SingleSignOn: &authentication.SingleSignOnOptions{
		Issuer: address, ClientID: testissuer.ClientID, ClientSecret: testissuer.ClientSecret, AdminRole: "builder-admin", MemberRole: "builder-user",
	}})
	return singleSignOn{Application: application, issuer: issuer, issuerURL: address}
}

// personBrowser is a browser that signs in at the provider: a cookie jar, and every address it
// was sent to.
type personBrowser struct {
	application singleSignOn
	client      *http.Client
	visited     []*url.URL
	// stop, when set, keeps the browser from following a redirect to a path it says true of.
	stop func(path string) bool
}

func (s singleSignOn) browser(t *testing.T) *personBrowser {
	t.Helper()
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	browser := &personBrowser{application: s}
	browser.client = &http.Client{Jar: jar, Transport: s.Server.Client().Transport, CheckRedirect: func(request *http.Request, _ []*http.Request) error {
		browser.visited = append(browser.visited, request.URL)
		if browser.stop != nil && browser.stop(request.URL.Path) {
			return http.ErrUseLastResponse
		}
		return nil
	}}
	return browser
}

// get opens address, absolute or a path of the application, and answers where it ended.
func (b *personBrowser) get(t *testing.T, address string) (*url.URL, int, []byte) {
	t.Helper()
	if strings.HasPrefix(address, "/") {
		address = b.application.Server.URL + address
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, address, nil)
	require.NoError(t, err)
	response, err := b.client.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	var body json.RawMessage
	_ = json.NewDecoder(response.Body).Decode(&body) // not every answer is JSON
	if location, err := response.Location(); err == nil {
		return location, response.StatusCode, body
	}
	return response.Request.URL, response.StatusCode, body
}

// signIn runs the flow and answers where the browser ended: the return path, or /login?code=.
func (b *personBrowser) signIn(t *testing.T, returnTo string) string {
	t.Helper()
	ended, status, body := b.get(t, authentication.SingleSignOnPath+"?return_to="+url.QueryEscape(returnTo))
	require.Less(t, status, http.StatusInternalServerError, string(body))
	return ended.RequestURI()
}

type me struct {
	Provider, UserID, Username string
	Roles                      []string
}

// whoAmI is what /auth/me answers the browser, nil for a 401.
func (b *personBrowser) whoAmI(t *testing.T) *me {
	t.Helper()
	_, status, body := b.get(t, authentication.IdentityPath)
	if status == http.StatusUnauthorized {
		return nil
	}
	require.Equal(t, http.StatusOK, status)
	var identity me
	require.NoError(t, json.Unmarshal(body, &identity))
	return &identity
}

func (s singleSignOn) keys(t *testing.T) []api.KeyItem {
	t.Helper()
	keys, err := s.Client(t, testapplication.AdminKey).GetKeys(t.Context())
	require.NoError(t, err)
	return keys.Items
}

// people are the keys that are a person's row.
func (s singleSignOn) people(t *testing.T) []api.KeyItem {
	t.Helper()
	return slices.DeleteFunc(s.keys(t), func(key api.KeyItem) bool { return !key.SingleSignOn })
}

func TestAPersonSignsInWithTheRoleTheProviderGives(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	_, status, body := application.browser(t).get(t, authentication.MethodsPath)
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"singleSignOn":"`+application.Server.URL+`/auth/oidc/login"}`, string(body))

	admin := application.browser(t)
	require.Equal(t, "/runs/x?part=1", admin.signIn(t, "/runs/x?part=1"), "back to the deep link")
	identity := admin.whoAmI(t)
	require.NotNil(t, identity)
	require.Equal(t, "apikey", identity.Provider, "a person acts as its row among the keys")
	require.Equal(t, "alex", identity.Username)
	require.Equal(t, []string{"admin"}, identity.Roles)
	_, status, _ = admin.get(t, "/api/v1/keys")
	require.Equal(t, http.StatusOK, status)

	application.issuer.SetUser(sam)
	member := application.browser(t)
	require.Equal(t, "/", member.signIn(t, "https://other.example.com/"), "another origin is no return path")
	require.Equal(t, []string{"member"}, member.whoAmI(t).Roles)
	_, status, _ = member.get(t, "/api/v1/keys")
	require.Equal(t, http.StatusForbidden, status)
	require.Len(t, application.people(t), 2)

	// the sign-in's events name the outcome and hold no secret of the flow
	events, err := json.Marshal(application.Events.All())
	require.NoError(t, err)
	require.Contains(t, string(events), `"oidc"`)
	require.NotContains(t, string(events), testissuer.ClientSecret)
	for _, address := range append(admin.visited, member.visited...) {
		for _, name := range []string{"code", "state", "nonce", "code_challenge"} {
			if value := address.Query().Get(name); value != "" {
				require.False(t, strings.Contains(string(events), value), "an event holds the flow's %s: %s", name, value)
			}
		}
	}
}

func TestAPersonWithoutARoleIsRefused(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, testissuer.User{Subject: "kim-id", Username: "kim", Roles: []string{"admin", "offline_access"}})
	browser := application.browser(t)
	require.Equal(t, "/login?code=no_role", browser.signIn(t, "/projects"))
	require.Nil(t, browser.whoAmI(t))
	require.Empty(t, application.people(t), "no row for a person without a role")
}

func TestTheRoleAndTheNameFollowTheLatestSignIn(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	browser := application.browser(t)
	browser.signIn(t, "/")
	first := application.people(t)
	require.Len(t, first, 1)

	lowered := alex
	lowered.Username, lowered.Roles = "alexandra", []string{"builder-user"}
	application.issuer.SetUser(lowered)
	require.Equal(t, "/", browser.signIn(t, "/"))
	require.Equal(t, []string{"member"}, browser.whoAmI(t).Roles)
	after := application.people(t)
	require.Len(t, after, 1)
	require.Equal(t, first[0].ID, after[0].ID)
	require.Equal(t, "alexandra", after[0].Name)
	require.Equal(t, api.Role("member"), after[0].Role)
}

func TestARevokedPersonStaysOut(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, sam)
	browser := application.browser(t)
	browser.signIn(t, "/")
	person := application.people(t)[0]
	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: person.ID}, nil)
	require.NoError(t, err)
	require.Nil(t, browser.whoAmI(t), "the session ended with the row")
	require.Equal(t, "/login?code=revoked", browser.signIn(t, "/"))
	require.Nil(t, browser.whoAmI(t))
	require.NotNil(t, application.people(t)[0].RevokedAt)
}

func TestTwoFirstSignInsAtOnceMakeOneRow(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, sam)
	browsers := []*personBrowser{application.browser(t), application.browser(t), application.browser(t), application.browser(t)}
	var signingIn sync.WaitGroup
	ended := make([]string, len(browsers))
	for index, browser := range browsers {
		signingIn.Go(func() {
			response, err := browser.client.Get(application.Server.URL + authentication.SingleSignOnPath + "?return_to=/projects") //nolint:noctx // bounded by the test
			if err == nil {
				ended[index] = response.Request.URL.RequestURI()
				_ = response.Body.Close()
			}
		})
	}
	signingIn.Wait()
	for index := range browsers {
		require.Equal(t, "/projects", ended[index])
	}
	require.Len(t, application.people(t), 1)
}

func TestAProviderThatIsDownStopsNoStartAndIsFoundLater(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	application.issuer.SetDown(true)
	require.Len(t, application.keys(t), 1, "keys work without the provider")
	browser := application.browser(t)
	require.Equal(t, "/login?code=provider_unavailable", browser.signIn(t, "/"))
	ended, _, _ := browser.get(t, authentication.CallbackPath+"?code=x&state=y")
	require.Equal(t, "/login?code=provider_unavailable", ended.RequestURI())

	application.issuer.SetDown(false)
	require.Equal(t, "/", browser.signIn(t, "/"))
	require.Equal(t, "/", browser.signIn(t, "/"))
	require.Equal(t, 1, application.issuer.Discoveries(), "the provider that was found is kept")
}

func TestACallbackThatIsNotThisSignInsIsRefused(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	browser := application.browser(t)
	browser.stop = func(path string) bool { return path == authentication.CallbackPath }
	callback, _, _ := browser.get(t, authentication.SingleSignOnPath)
	require.Equal(t, authentication.CallbackPath, callback.Path)
	browser.stop = nil
	forged := *callback
	query := forged.Query()
	query.Set("state", "another")
	forged.RawQuery = query.Encode()
	ended, _, _ := browser.get(t, forged.String())
	require.Equal(t, "/login?code=state_mismatch", ended.RequestURI())
	require.Nil(t, browser.whoAmI(t))

	application.issuer.SetWrongNonce(true)
	require.Equal(t, "/login?code=login_failed", browser.signIn(t, "/"))
	require.Nil(t, browser.whoAmI(t))
	require.Empty(t, application.people(t))
}

// socketOf opens the live socket with the browser's session.
func (b *personBrowser) socketOf(t *testing.T) *websocket.Conn {
	t.Helper()
	address, err := url.Parse(b.application.Server.URL)
	require.NoError(t, err)
	connection, _ := dial(t, b.application.Application, b.client.Jar.Cookies(address)[0], b.application.Server.URL)
	require.NotNil(t, connection)
	return connection
}

func TestAWithdrawnOrReplacedSessionLosesItsOpenSocket(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	browser := application.browser(t)
	require.Equal(t, "/", browser.signIn(t, "/"))
	open := browser.socketOf(t)
	application.issuer.SetUser(sam)
	require.Equal(t, "/", browser.signIn(t, "/"), "another person in the same browser")
	require.Equal(t, 4401, closeCode(t, open))

	open = browser.socketOf(t)
	without := sam
	without.Roles = nil
	application.issuer.SetUser(without)
	require.Equal(t, "/login?code=no_role", application.browser(t).signIn(t, "/"))
	require.Equal(t, 4401, closeCode(t, open))
	require.Nil(t, browser.whoAmI(t))
	for _, person := range application.people(t) {
		require.Nil(t, person.RevokedAt, "no permanent revocation")
	}
}

// A role the person signs in with counts at once for what an earlier sign-in still holds, as
// does none: a session never gets a former role back.
func TestASessionOfAFormerRoleIsRefusedAtOnce(t *testing.T) {
	t.Parallel()
	lowered := alex
	lowered.Roles = []string{"builder-user"}
	without := alex
	without.Roles = nil
	for name, between := range map[string][]testissuer.User{"lowered": {lowered}, "withdrawn, then lowered": {without, lowered}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := newSingleSignOn(t, alex)
			admin := application.browser(t)
			require.Equal(t, "/", admin.signIn(t, "/"))
			open := admin.socketOf(t)

			for _, user := range between {
				application.issuer.SetUser(user)
				application.browser(t).signIn(t, "/")
			}
			require.Equal(t, 4401, closeCode(t, open))
			_, status, _ := admin.get(t, "/api/v1/keys")
			require.Equal(t, http.StatusUnauthorized, status)
		})
	}
}

// A session re-checks its row: that gives it no other role than the one it signed in with.
func TestARefreshGivesASessionNoOtherRole(t *testing.T) {
	t.Parallel()
	const refresh = 300 * time.Millisecond
	lowered := alex
	lowered.Roles = []string{"builder-user"}
	t.Run("promoted", func(t *testing.T) {
		t.Parallel()
		application := newRefreshingSingleSignOn(t, lowered, refresh)
		member := application.browser(t)
		require.Equal(t, "/", member.signIn(t, "/"))
		application.issuer.SetUser(alex)
		require.Equal(t, "/", application.browser(t).signIn(t, "/"))
		_, status, _ := member.get(t, "/api/v1/keys")
		require.Equal(t, http.StatusUnauthorized, status)
		time.Sleep(2 * refresh) // the refresh is due: a deadline, not a poll
		_, status, _ = member.get(t, "/api/v1/keys")
		require.Equal(t, http.StatusUnauthorized, status)
	})
	t.Run("a socket of a lowered person whose refresh is due", func(t *testing.T) {
		t.Parallel()
		application := newRefreshingSingleSignOn(t, alex, refresh)
		admin := application.browser(t)
		require.Equal(t, "/", admin.signIn(t, "/"))
		open := admin.socketOf(t)
		application.issuer.SetUser(lowered)
		time.Sleep(2 * refresh)
		require.Equal(t, "/", application.browser(t).signIn(t, "/"))
		require.Equal(t, 4401, closeCode(t, open))
	})
}

// A browser without a session that signs in is no refused authentication.
func TestAFirstSignInReportsNothingUnauthenticated(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	require.Equal(t, "/", application.browser(t).signIn(t, "https://other.example.com/"))
	events, err := json.Marshal(application.Events.All())
	require.NoError(t, err)
	require.Contains(t, string(events), authentication.CallbackPath)
	require.NotContains(t, string(events), "unauthenticated")
}

func TestARefusedSignInNamesTheRowAndNothingOfTheProviders(t *testing.T) {
	t.Parallel()
	person := testissuer.User{Subject: "claimed-subject-1", Username: "claimed-name-1", Email: "claimed@example.com"}
	application := newSingleSignOn(t, person)
	require.Equal(t, "/login?code=no_role", application.browser(t).signIn(t, "/"))
	events, err := json.Marshal(application.Events.All())
	require.NoError(t, err)
	for _, claim := range []string{person.Subject, person.Username, person.Email} {
		require.False(t, strings.Contains(string(events), claim), "an event holds %s", claim)
	}
	id := model.Person{Issuer: application.issuerURL, Subject: person.Subject}.ID()
	require.Contains(t, string(events), id.String())
}

// With single sign-on the cookie is Lax, so a sibling subdomain or another port of the site
// sends it: the origin check is what refuses them.
func TestWithALaxCookieNoOtherOriginWritesOrOpensASocket(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	browser := application.browser(t)
	browser.stop = func(path string) bool { return path == "/" }
	callback, _, _ := browser.get(t, authentication.SingleSignOnPath)
	require.Equal(t, "/", callback.Path)
	address, err := url.Parse(application.Server.URL)
	require.NoError(t, err)
	cookies := browser.client.Jar.Cookies(address)
	require.Len(t, cookies, 1)
	cookie := cookies[0]

	// the attribute, as the provider's callback set it
	answered := httptest.NewRecorder()
	keyless := httptest.NewRequestWithContext(t.Context(), http.MethodGet, authentication.SingleSignOnPath, nil)
	application.Handler.ServeHTTP(answered, keyless)
	require.Contains(t, answered.Header().Get("Set-Cookie"), "SameSite=Lax")

	const body = `{"name":"forged","role":"admin"}`
	forged := []map[string]string{
		{"Content-Type": "text/plain", "Sec-Fetch-Site": "cross-site", "Origin": "https://other.example.com"},
		{"Content-Type": "text/plain", "Sec-Fetch-Site": "same-site", "Origin": "http://127.0.0.1:1"},
		{"Content-Type": "application/json", "Origin": "http://127.0.0.1:1"},
	}
	for _, headers := range forged {
		for _, path := range []string{"/api/v1/keys", "/auth/logout"} {
			require.Equal(t, http.StatusForbidden, send(t, application.Application, browserRequest{method: http.MethodPost, path: path, body: body, headers: headers, cookie: cookie}), path)
		}
		connection, status := dial(t, application.Application, cookie, headers["Origin"])
		require.Nil(t, connection)
		require.Equal(t, http.StatusForbidden, status)
	}
	require.Len(t, application.keys(t), 2, "the bootstrap key and the person")
	own := map[string]string{"Content-Type": "application/json", "Origin": application.Server.URL, "Sec-Fetch-Site": "same-origin"}
	require.Equal(t, http.StatusCreated, send(t, application.Application, browserRequest{method: http.MethodPost, path: "/api/v1/keys", body: body, headers: own, cookie: cookie}))
	connection, _ := dial(t, application.Application, cookie, application.Server.URL)
	require.NotNil(t, connection)
}

func TestAPersonsAdminRoleNeverCountsAsAnAdminKey(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	browser := application.browser(t)
	require.Equal(t, "/", browser.signIn(t, "/"))
	var bootstrap, person api.KeyItem
	for _, key := range application.keys(t) {
		if key.SingleSignOn {
			person = key
		} else {
			bootstrap = key
		}
	}
	revoke := func(id string) int {
		address, err := url.Parse(application.Server.URL)
		require.NoError(t, err)
		return send(t, application.Application, browserRequest{method: http.MethodDelete, path: "/api/v1/keys/" + id, cookie: browser.client.Jar.Cookies(address)[0]})
	}
	require.Equal(t, http.StatusConflict, revoke(bootstrap.ID.String()), "the last admin key stays, whoever signed in")
	require.Equal(t, http.StatusOK, revoke(person.ID.String()), "a person may always be revoked")
}

// Under a Lax cookie a GET from another site arrives signed in when the browser navigates to it:
// no GET may change anything. Each route listed here only reads; the two of single sign-on start
// and finish a sign-in, bound to their own session. A new one has to be looked at and added.
func TestNoGetChangesStateButSingleSignOns(t *testing.T) {
	t.Parallel()
	application := newSingleSignOn(t, alex)
	var read []string
	for _, route := range application.Handler.(*gin.Engine).Routes() {
		if route.Method == http.MethodGet {
			read = append(read, route.Path)
		}
	}
	slices.Sort(read)
	require.Equal(t, []string{
		"/api/health", "/api/ready", "/api/v1/agent-runs", "/api/v1/agents", "/api/v1/agents/blobs/:sha256",
		"/api/v1/agents/objects/:project/info/refs", "/api/v1/agents/socket", "/api/v1/filters", "/api/v1/insights", "/api/v1/keys",
		"/api/v1/projects", "/api/v1/projects/:name", "/api/v1/projects/:name/room", "/api/v1/run-figures", "/api/v1/runs", "/api/v1/runs/:id",
		"/api/v1/runs/:id/build-log", "/api/v1/runs/:id/log", "/api/v1/runs/:id/parts", "/api/v1/runs/:id/unit-counts",
		"/api/v1/runs/:id/unit-log", "/api/v1/runs/:id/units", "/api/v1/socket", "/api/v1/version",
		"/auth/me", "/auth/methods", "/auth/oidc/callback", "/auth/oidc/login", "/git/:repository/info/refs",
	}, read)
}

func TestWithoutSingleSignOnNothingOfItExists(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	answered := func(path string) (int, string) {
		recorder := httptest.NewRecorder()
		application.Handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		return recorder.Code, recorder.Body.String()
	}
	status, body := answered(authentication.MethodsPath)
	require.Equal(t, http.StatusOK, status)
	require.JSONEq(t, `{"singleSignOn":null}`, body)
	for _, path := range []string{authentication.SingleSignOnPath, authentication.CallbackPath} {
		status, _ = answered(path)
		require.Equal(t, http.StatusNotFound, status, path)
	}
	require.Equal(t, http.SameSiteStrictMode, signIn(t, application, testapplication.AdminKey).SameSite)
}
