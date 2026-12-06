package service_test

import (
	"context"
	"net/http/cgi" //nolint:gosec // G504 is about Go before 1.6.3; the tests serve git's http-backend with it
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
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
	host := &codeHost{t: t, directory: t.TempDir()}
	host.git("init", "--quiet", "--initial-branch=main", ".")
	program, err := exec.LookPath("git")
	require.NoError(t, err)
	host.server = httptest.NewTLSServer(&cgi.Handler{Path: program, Args: []string{"http-backend"}, Env: []string{
		"GIT_PROJECT_ROOT=" + host.directory, "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "HOME=" + t.TempDir(),
	}})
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
type fixedProjects struct{ project *model.Project }

func (p fixedProjects) ByID(context.Context, uuid.UUID) (*model.Project, error) {
	return p.project, nil
}
func (p fixedProjects) MirroredIDs(context.Context) ([]uuid.UUID, error) { return nil, nil }

func TestAFetchMirrorsTheOriginsBranchesStepByStep(t *testing.T) {
	host := newCodeHost(t)
	main := host.commit("README", "first\n")
	host.git("checkout", "--quiet", "-b", "feature")
	feature := host.commit("FEATURE", "feature\n")
	host.git("checkout", "--quiet", "main")
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := &model.Project{
		ID: uuid.New(), OriginURL: new(host.server.URL + "/.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	}
	relay, err := origin.NewRelay(&origin.Options{Upstream: host.server.Client()})
	require.NoError(t, err)
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: repositories})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: repositories, Fence: fence{}, Locks: service.NewProjectLocks(), Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	events := &testapplication.Events{}
	ended := make(chan service.OriginFetch, 4)
	leadership := &leadingOnce{leading: make(chan struct{})}
	origins, err := service.NewOriginService(&service.OriginServiceOptions{
		Projects: fixedProjects{project: project}, Repositories: repositories, Fetcher: fetcher, Publisher: publisher,
		Relay: func(ctx context.Context, target origin.Target) (service.RelaySession, error) {
			return relay.Open(ctx, target)
		},
		Leadership: leadership, Limits: model.NewFetchLimits(64), Interval: time.Millisecond, AtOnce: 2,
		Room: service.NewRoomLedgerOf(func() (int64, error) { return 1 << 40, nil }), Emitter: events,
		Ended: func(_ uuid.UUID, fetch service.OriginFetch) { ended <- fetch },
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = origins.Run(ctx) }()
	defer func() { cancel(); <-done }()
	testapplication.Receive(t, leadership.leading, testapplication.AwaitDeadline, "leadership.leading")
	origins.Request(project.ID)
	first := testapplication.Receive(t, ended, testapplication.AwaitDeadline, "ended")

	require.True(t, first.Succeeded(), "%+v", first)
	require.Equal(t, service.OutcomePublished, first.Steps[service.MirrorStepProtected].Outcome)
	require.Equal(t, service.OutcomePublished, first.Steps[service.MirrorStepOther].Outcome)
	heads, err := repositories.MirrorHeads(t.Context(), project.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": main, "feature": feature}, heads)

	next := host.commit("README", "second\n")
	host.git("branch", "-D", "feature")
	origins.Request(project.ID)
	second := testapplication.Receive(t, ended, testapplication.AwaitDeadline, "ended")

	require.True(t, second.Succeeded(), "%+v", second)
	require.Equal(t, []string{"main"}, second.Steps[service.MirrorStepProtected].Published.Moved)
	heads, err = repositories.MirrorHeads(t.Context(), project.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": next}, heads, "the deleted branch left the mirror")
}
