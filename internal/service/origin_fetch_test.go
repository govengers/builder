package service_test

import (
	"context"
	"net/http"
	"net/http/cgi" //nolint:gosec // G504 is about Go before 1.6.3; the tests serve git's http-backend with it
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// codeHost is a working tree served over HTTPS by git's own http-backend.
type codeHost struct {
	t         *testing.T
	directory string
	server    *httptest.Server
}

func newCodeHost(t *testing.T) *codeHost {
	t.Helper()
	return newCodeHostBehind(t, func(backend http.Handler) http.Handler { return backend })
}

// newCodeHostBehind serves the working tree through gate, which may refuse a request.
func newCodeHostBehind(t *testing.T, gate func(backend http.Handler) http.Handler) *codeHost {
	t.Helper()
	host := &codeHost{t: t, directory: t.TempDir()}
	host.git("init", "--quiet", "--initial-branch=main", ".")
	program, err := exec.LookPath("git")
	require.NoError(t, err)
	host.server = httptest.NewTLSServer(gate(&cgi.Handler{Path: program, Args: []string{"http-backend"}, Env: []string{
		"GIT_PROJECT_ROOT=" + host.directory, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "HOME=" + t.TempDir(),
	}}))
	t.Cleanup(host.server.Close)
	return host
}

func (h *codeHost) git(arguments ...string) string {
	h.t.Helper()
	command := exec.CommandContext(h.t.Context(), "git", append([]string{"-C", h.directory}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@example.com", "GIT_COMMITTER_NAME=a", "GIT_COMMITTER_EMAIL=a@example.com")
	output, err := command.CombinedOutput()
	require.NoError(h.t, err, string(output))
	return strings.TrimSpace(string(output))
}

func (h *codeHost) commit(name, content string) string {
	h.t.Helper()
	require.NoError(h.t, os.WriteFile(filepath.Join(h.directory, name), []byte(content), 0o600))
	h.git("add", "-A")
	h.git("commit", "--quiet", "-m", name)
	return h.git("rev-parse", "HEAD")
}

// fixedProjects answer one mirrored project.
type fixedProjects struct {
	project *model.Project
	// listed, when set, closes at the first listing: a leading period asks once it takes requests.
	listed chan struct{}
}

func (p fixedProjects) ByID(context.Context, uuid.UUID) (*model.Project, error) {
	return p.project, nil
}

func (p fixedProjects) MirroredIDsEachPageWithin(context.Context, repository.PageBound) ([]uuid.UUID, error) {
	if p.listed != nil {
		close(p.listed)
	}
	return nil, nil
}

// fetchingOrigins is an origin service that fetches one project from a code host into real
// repositories; fetch requests a fetch and answers its end.
type fetchingOrigins struct {
	repositories *git.Repositories
	origins      *service.OriginService
	ended        chan service.OriginFetch
}

func newFetchingOrigins(t *testing.T, host *codeHost, project *model.Project, secrets *service.OriginSecrets) *fetchingOrigins {
	t.Helper()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	relay, err := origin.NewRelay(&origin.Options{Upstream: host.server.Client()})
	require.NoError(t, err)
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: repositories})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: repositories, Fence: fence{}, Locks: service.NewProjectLocks(), Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	ended := make(chan service.OriginFetch, 4)
	listed := make(chan struct{})
	origins, err := service.NewOriginService(&service.OriginServiceOptions{
		Projects: fixedProjects{project: project, listed: listed}, Repositories: repositories, Fetcher: fetcher, Publisher: publisher,
		Relay: func(ctx context.Context, target origin.Target) (service.RelaySession, error) {
			return relay.Open(ctx, target)
		},
		Leadership: &leadingOnce{}, Limits: model.NewFetchLimits(64), Interval: time.Millisecond, AtOnce: 2,
		Room: service.NewRoomLedgerOf(func() (int64, error) { return 1 << 40, nil }), Emitter: &testapplication.Events{},
		Ended: func(_ uuid.UUID, fetch service.OriginFetch) { ended <- fetch }, Secrets: secrets,
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = origins.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		testapplication.Receive(t, done, testapplication.AwaitDeadline, "the origin service's end")
	})
	testapplication.Receive(t, listed, testapplication.AwaitDeadline, "the period's listing")
	return &fetchingOrigins{repositories: repositories, origins: origins, ended: ended}
}

func (f *fetchingOrigins) fetch(t *testing.T, project uuid.UUID) service.OriginFetch {
	t.Helper()
	f.origins.Request(project)
	return testapplication.Receive(t, f.ended, testapplication.AwaitDeadline, "ended")
}

func TestAFetchMirrorsTheOriginsBranchesStepByStep(t *testing.T) {
	host := newCodeHost(t)
	main := host.commit("README", "first\n")
	host.git("checkout", "--quiet", "-b", "feature")
	feature := host.commit("FEATURE", "feature\n")
	host.git("checkout", "--quiet", "main")
	project := &model.Project{
		ID: uuid.New(), OriginURL: new(host.server.URL + "/.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	}
	fetching := newFetchingOrigins(t, host, project, nil)
	repositories := fetching.repositories
	first := fetching.fetch(t, project.ID)

	require.True(t, first.Succeeded(), "%+v", first)
	require.Equal(t, service.OutcomePublished, first.Steps[service.MirrorStepProtected].Outcome)
	require.Equal(t, service.OutcomePublished, first.Steps[service.MirrorStepOther].Outcome)
	heads, err := repositories.MirrorHeads(t.Context(), project.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": main, "feature": feature}, heads)

	next := host.commit("README", "second\n")
	host.git("branch", "-D", "feature")
	second := fetching.fetch(t, project.ID)

	require.True(t, second.Succeeded(), "%+v", second)
	require.Equal(t, []string{"main"}, second.Steps[service.MirrorStepProtected].Published.Moved)
	heads, err = repositories.MirrorHeads(t.Context(), project.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": next}, heads, "the deleted branch left the mirror")
}

func TestAPrivateOriginIsFetchedWithItsCredential(t *testing.T) {
	var mutex sync.Mutex
	var seen []string
	host := newCodeHostBehind(t, func(backend http.Handler) http.Handler {
		return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			user, token, _ := request.BasicAuth()
			mutex.Lock()
			seen = append(seen, user+":"+token)
			mutex.Unlock()
			if user != "builder" || token != "t0ken" {
				writer.Header().Set("WWW-Authenticate", `Basic realm="origin"`)
				http.Error(writer, "the origin is private", http.StatusUnauthorized)
				return
			}
			backend.ServeHTTP(writer, request)
		})
	})
	main := host.commit("README", "private\n")
	secrets := newSecrets(t)
	project := &model.Project{
		ID: uuid.New(), OriginURL: new(host.server.URL + "/.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	}
	sealed, err := secrets.SealCredential(*project, model.OriginCredential{User: "builder", Token: "t0ken"})
	require.NoError(t, err)
	project.Secrets.Credential = &sealed
	fetching := newFetchingOrigins(t, host, project, secrets)

	fetched := fetching.fetch(t, project.ID)

	require.True(t, fetched.Succeeded(), "%+v", fetched)
	heads, err := fetching.repositories.MirrorHeads(t.Context(), project.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": main}, heads)
	mutex.Lock()
	defer mutex.Unlock()
	require.NotEmpty(t, seen)
	for _, credential := range seen {
		require.Equal(t, "builder:t0ken", credential, "every request of the relay carries the opened credential")
	}
}

// The origin is a new leader's source (B166): it has answered once a fetch of this leading period
// succeeded, asks for none, and has nothing to bring for a project without a mirror.
func TestTheOriginAnswersAsASourceOnceItsFetchSucceeded(t *testing.T) {
	host := newCodeHost(t)
	host.commit("README", "first\n")
	project := &model.Project{
		ID: uuid.New(), OriginURL: new(host.server.URL + "/.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	}
	fetching := newFetchingOrigins(t, host, project, nil)
	soon, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, fetching.origins.Fetched(soon, project.ID), context.DeadlineExceeded)
	require.Empty(t, fetching.ended, "a source asks for no fetch")

	answered := make(chan error, 1)
	go func() { answered <- fetching.origins.Fetched(t.Context(), project.ID) }()
	require.True(t, fetching.fetch(t, project.ID).Succeeded())
	require.NoError(t, testapplication.Receive(t, answered, testapplication.AwaitDeadline, "the source"))

	project.OriginGeneration++
	later, cancelLater := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancelLater()
	require.ErrorIs(t, fetching.origins.Fetched(later, project.ID), context.DeadlineExceeded, "another origin since")

	project.OriginURL = nil
	require.NoError(t, fetching.origins.Fetched(t.Context(), project.ID))
}

// A mirrored project whose mirror is not ready cannot be asked, which is no "nothing there": the
// catch-up answers with that error and its runs stay.
func TestACatchUpFromAnUnreadyMirrorLosesNoRun(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	host := newCodeHost(t)
	commit := host.commit("main.go", "package main")
	project := &model.Project{ID: kept.project, OriginURL: new(host.server.URL + "/.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")}}
	host.git("push", "--quiet", kept.application.Execution.Remote.Path(kept.project), commit+":refs/heads/seed")
	run := takeRef(t, kept.application, commit)
	kept.loseRepository(t)
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	relay, err := origin.NewRelay(&origin.Options{Upstream: host.server.Client()})
	require.NoError(t, err)
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: repositories})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: repositories, Fence: fence{}, Locks: service.NewProjectLocks(), Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	origins, err := service.NewOriginService(&service.OriginServiceOptions{
		Unavailable: model.ErrMirrorUnavailable, Projects: fixedProjects{project: project, listed: make(chan struct{})},
		Repositories: repositories, Fetcher: fetcher, Publisher: publisher,
		Relay: func(ctx context.Context, target origin.Target) (service.RelaySession, error) {
			return relay.Open(ctx, target)
		},
		Leadership: &leadingOnce{}, Limits: model.NewFetchLimits(64), Interval: time.Millisecond, AtOnce: 2,
		Room: service.NewRoomLedgerOf(func() (int64, error) { return 1 << 40, nil }), Emitter: &testapplication.Events{},
		Ended: func(uuid.UUID, service.OriginFetch) {},
	})
	require.NoError(t, err)

	err = kept.catchUpWith(t, kept.record, origins.Fetched).Lead(t.Context())

	require.ErrorIs(t, err, model.ErrMirrorUnavailable)
	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
}
