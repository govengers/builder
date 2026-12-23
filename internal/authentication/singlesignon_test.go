package authentication_test

import (
	"context"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testissuer"
)

// personSignIn is a server with the session routes and a route that holds a stream, and a
// browser whose person signs in at a test issuer.
type personSignIn struct {
	server *httptest.Server
	client *http.Client
	auth   *authentication.Authentication
	// held hears once a stream is held; ended once its end was told.
	held, ended chan struct{}
	issuer      *testissuer.Issuer
	sockets     *recordedSockets
}

// recordedSockets keeps the owners whose sockets were told to re-validate.
type recordedSockets struct {
	mutex  sync.Mutex
	owners []string
}

func (r *recordedSockets) RevalidateOwner(owner string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.owners = append(r.owners, owner)
}

// taken answers the owners recorded since the last call.
func (r *recordedSockets) taken() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	owners := r.owners
	r.owners = nil
	return owners
}

func newPersonSignIn(t *testing.T) *personSignIn {
	t.Helper()
	provider := httptest.NewUnstartedServer(nil)
	issuer, err := testissuer.New("http://"+provider.Listener.Addr().String(), testissuer.User{Subject: "alex-id", Username: "alex", Roles: []string{"admins"}})
	require.NoError(t, err)
	provider.Config.Handler = issuer
	provider.Start()
	t.Cleanup(provider.Close)

	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(nil)
	authenticator, err := authentication.New(&authentication.Options{KeyService: keys, InsecureCookie: true, SingleSignOn: &authentication.SingleSignOnOptions{
		Issuer: "http://" + provider.Listener.Addr().String(), ClientID: testissuer.ClientID, ClientSecret: testissuer.ClientSecret,
		ExternalURL: "http://" + server.Listener.Addr().String(), AdminRole: "admins", MemberRole: "users",
	}})
	require.NoError(t, err)
	sockets := &recordedSockets{}
	authenticator.AttachSockets(sockets)
	signIn := &personSignIn{server: server, auth: authenticator, issuer: issuer, sockets: sockets, held: make(chan struct{}, 1), ended: make(chan struct{}, 1)}
	serveMux := http.NewServeMux()
	auth.RegisterRoutes(serveMux, authenticator.Routes())
	serveMux.Handle("GET /api/v1/log", authenticator.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		gone, release := authenticator.Hold(request)
		defer release()
		signIn.held <- struct{}{}
		select {
		case <-gone:
			signIn.ended <- struct{}{}
		case <-request.Context().Done():
		}
	})))
	server.Config.Handler = serveMux
	server.Start()
	t.Cleanup(server.Close)
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	signIn.client = &http.Client{Jar: jar, Transport: server.Client().Transport}
	return signIn
}

// status is what path answers the browser.
func (p *personSignIn) status(t *testing.T, path string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, p.server.URL+path, nil)
	require.NoError(t, err)
	response, err := p.client.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response.StatusCode
}

// elsewhere is another browser at the same server.
func (p *personSignIn) elsewhere(t *testing.T) *personSignIn {
	t.Helper()
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	other := *p
	other.client = &http.Client{Jar: jar, Transport: p.client.Transport}
	return &other
}

// open follows path to its end and answers the address it ended at.
func (p *personSignIn) open(ctx context.Context, path string) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.server.URL+path, nil)
	if err != nil {
		return "", err
	}
	response, err := p.client.Do(request)
	if err != nil {
		return "", err
	}
	return response.Request.URL.RequestURI(), response.Body.Close()
}

func TestASignInAtTheProviderOverASessionEndsItsStreams(t *testing.T) {
	t.Parallel()
	signIn := newPersonSignIn(t)
	ended, err := signIn.open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	require.Equal(t, "/", ended)

	signIn.sockets.taken()
	wait := signIn.hold(t)
	_, err = signIn.open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	wait()
	require.Contains(t, signIn.sockets.taken(), signIn.owner(), "the former session's sockets re-validate")
}

// owner is the sockets' owner of the person.
func (p *personSignIn) owner() string {
	id := model.Person{Issuer: p.auth.Issuer(), Subject: "alex-id"}.ID()
	return livewire.OwnerKey(&auth.Identity{Provider: actor.ProviderAPIKey, Subject: id.String()})
}

// hold holds a log stream of the browser's session, and answers a wait for its end.
func (p *personSignIn) hold(t *testing.T) (wait func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = p.open(ctx, "/api/v1/log") // ends with the stream, or with the test
	}()
	t.Cleanup(func() { cancel(); <-done })
	heard := func(event <-chan struct{}) {
		select {
		case <-event:
		case <-time.After(10 * time.Second):
			t.Fatal("nothing within 10 s")
		}
	}
	heard(p.held)
	return func() { heard(p.ended) }
}

// A person the provider gives no role any more keeps nothing, and is not revoked for it.
func TestAPersonWithoutARoleKeepsNoSessionUntilTheyHaveOneAgain(t *testing.T) {
	t.Parallel()
	signIn := newPersonSignIn(t)
	alex := testissuer.User{Subject: "alex-id", Username: "alex", Roles: []string{"admins"}}
	_, err := signIn.open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	wait := signIn.hold(t)
	signIn.sockets.taken()

	without := alex
	without.Roles = []string{"others"}
	signIn.issuer.SetUser(without)
	ended, err := signIn.elsewhere(t).open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	require.Equal(t, "/login?code=no_role", ended)
	wait()
	require.Contains(t, signIn.sockets.taken(), signIn.owner())
	require.Equal(t, http.StatusUnauthorized, signIn.status(t, authentication.IdentityPath))

	signIn.issuer.SetUser(alex)
	ended, err = signIn.elsewhere(t).open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	require.Equal(t, "/", ended)
	require.Contains(t, signIn.sockets.taken(), signIn.owner(), "a role read anew re-validates the sockets at once")
	require.Equal(t, http.StatusOK, signIn.status(t, authentication.IdentityPath), "the mark is gone")
}

func TestAKeysSignInOverASessionRevalidatesTheFormerSockets(t *testing.T) {
	t.Parallel()
	browser := newBrowser(t, 0)
	sockets := &recordedSockets{}
	browser.auth.AttachSockets(sockets)
	require.Equal(t, http.StatusOK, browser.login(t, testapplication.AdminKey).StatusCode)
	require.Empty(t, sockets.taken(), "nothing was replaced")
	require.Equal(t, http.StatusOK, browser.login(t, testapplication.AdminKey).StatusCode)
	require.Len(t, sockets.taken(), 1)
}

// A revocation that committed between the person's row being read and the session being made has
// marked the key: the sign-in makes no session.
func TestAMarkedPersonGetsNoSession(t *testing.T) {
	t.Parallel()
	signIn := newPersonSignIn(t)
	signIn.auth.KeyRevoked(model.Person{Issuer: signIn.auth.Issuer(), Subject: "alex-id"}.ID())
	ended, err := signIn.open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	require.Equal(t, "/login?code=revoked", ended)
}

func TestSingleSignOnNeedsEveryOption(t *testing.T) {
	t.Parallel()
	_, keys := newAuthentication(t)
	_, err := authentication.New(&authentication.Options{KeyService: keys, SingleSignOn: &authentication.SingleSignOnOptions{Issuer: "https://issuer.example.com"}})
	require.Error(t, err)
}

// The provider's "no role" counts even when the row cannot be looked up: the browser that
// brought it may be gone.
func TestAPersonWithoutARoleIsWithdrawnWhenTheLookupFails(t *testing.T) {
	t.Parallel()
	signIn := newPersonSignIn(t)
	_, err := signIn.open(t.Context(), authentication.SingleSignOnPath)
	require.NoError(t, err)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = signIn.auth.SignInPerson(gone, &auth.Identity{Subject: "alex-id"})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, http.StatusUnauthorized, signIn.status(t, authentication.IdentityPath))
}

// Two sign-ins of one person at once: what is remembered of the role is what the row holds, so
// the later one's session is good and the earlier one's is not.
func TestOfTwoSignInsAtOnceTheLaterRoleStands(t *testing.T) {
	t.Parallel()
	signIn := newPersonSignIn(t)
	paused, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release() // a failure below never leaves the first sign-in waiting
	var first atomic.Bool
	signIn.auth.BeforeNoteSignIn(func() {
		if first.CompareAndSwap(false, true) {
			close(paused)
			<-resume
		}
	})
	later := signIn.elsewhere(t)
	signInAt := func(browser *personSignIn) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := browser.open(t.Context(), authentication.SingleSignOnPath)
			done <- err
		}()
		return done
	}
	ended := func(done <-chan error) {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("the sign-in did not end within 10 s")
		}
	}
	earlierDone := signInAt(signIn)
	select {
	case <-paused:
	case err := <-earlierDone:
		t.Fatalf("the first sign-in ended before it wrote its row: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the first sign-in wrote no row within 10 s")
	}
	signIn.issuer.SetUser(testissuer.User{Subject: "alex-id", Username: "alex", Roles: []string{"users"}})
	laterDone := signInAt(later)
	select { // the later one waits for the earlier; without that it would be through by now
	case err := <-laterDone:
		require.NoError(t, err)
		laterDone = nil
	case <-time.After(time.Second):
	}
	release()
	ended(earlierDone)
	if laterDone != nil {
		ended(laterDone)
	}
	require.Equal(t, http.StatusOK, later.status(t, authentication.IdentityPath))
	require.Equal(t, http.StatusUnauthorized, signIn.status(t, authentication.IdentityPath))
}
