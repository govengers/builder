package push_test

import (
	"net/http"
	"net/http/cgi" //nolint:gosec // G504: the httpoxy issue was fixed in Go 1.6.3; the test serves git's own http-backend
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

const (
	runID     = "0195f2a4-7c1e-7b8a-9d3f-2a1b3c4d5e6f"
	pushToken = "push-token-that-must-not-leak"
)

func TestPushCreatesTheRunRef(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	refsBefore := caller.git("for-each-ref")

	err = newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target())

	require.NoError(t, err)
	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
	require.Equal(t, taken.Tree, remote.git("rev-parse", "refs/runs/"+runID+"^{tree}"))
	require.Equal(t, refsBefore, caller.git("for-each-ref"), "the caller's refs stay as they were")
	require.Equal(t, []string{"GET /git/project.git/info/refs", "POST /git/project.git/git-receive-pack"}, remote.authorizedRoutes())
}

func TestPushWorksFromASubdirectory(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	caller.write("nested/file.txt", "nested\n")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	require.NoError(t, newPusher(t).Push(t.Context(), filepath.Join(caller.root, "nested"), taken.Commit, remote.target()))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushIgnoresTheCallersGitSetup(t *testing.T) {
	remote := newGitRemote(t)
	trap := t.TempDir()
	caughtCredential := filepath.Join(trap, "credential")
	caughtHook := filepath.Join(trap, "hook")
	caughtAskpass := filepath.Join(trap, "askpass")
	hooks := filepath.Join(trap, "hooks")
	writeExecutable(t, filepath.Join(hooks, "pre-push"), "#!/bin/sh\necho hook >> '"+caughtHook+"'\nexit 1\n")
	writeExecutable(t, filepath.Join(trap, "askpass.sh"), "#!/bin/sh\necho \"$@\" >> '"+caughtAskpass+"'\necho wrong\n")
	hostile := strings.Join([]string{
		"[user]", "\tname = Test", "\temail = test@example.com",
		"[credential]", "\thelper = \"!f() { cat >> '" + caughtCredential + "'; }; f\"",
		"[core]", "\thooksPath = " + hooks,
		"[url \"http://127.0.0.1:9/\"]", "\tinsteadOf = " + remote.server.URL + "/",
		"[http]", "\textraHeader = X-Hostile: yes",
		"[push]", "\tgpgSign = true",
	}, "\n") + "\n"
	globalConfiguration := filepath.Join(trap, "gitconfig")
	require.NoError(t, os.WriteFile(globalConfiguration, []byte(hostile), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", globalConfiguration)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	caller := newCallerRepository(t)
	caller.git("config", "--local", "url.http://127.0.0.1:9/.insteadOf", remote.server.URL+"/")
	writeExecutable(t, filepath.Join(caller.root, ".git", "hooks", "pre-push"), "#!/bin/sh\nexit 1\n")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	t.Setenv("GIT_ASKPASS", filepath.Join(trap, "askpass.sh"))
	t.Setenv("GIT_TRACE", filepath.Join(trap, "trace"))
	t.Setenv("GIT_CURL_VERBOSE", "1")

	err = newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target())

	require.NoError(t, err)
	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
	require.NoFileExists(t, caughtCredential, "no credential helper ran")
	require.NoFileExists(t, caughtHook, "no hook ran")
	require.NoFileExists(t, caughtAskpass, "no askpass ran")
	trace, err := os.ReadFile(filepath.Join(trap, "trace")) //nolint:gosec // G304: a file below the test's temporary directory
	require.NoError(t, err, "the caller-side rev-parse still traces")
	require.NotContains(t, string(trace), "push", "the push itself traced nothing")
	require.Empty(t, remote.hostileHeaders(), "the caller's extra headers stayed home")
}

func TestPushKeepsTheTokenOutOfArgumentsAndConfiguration(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	arguments := recordGitArguments(t)

	require.NoError(t, newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target()))

	recorded, err := os.ReadFile(arguments) //nolint:gosec // G304: a file below the test's temporary directory
	require.NoError(t, err)
	require.Contains(t, string(recorded), "push")
	require.NotContains(t, string(recorded), pushToken)
	configuration, err := os.ReadFile(filepath.Join(caller.root, ".git", "config"))
	require.NoError(t, err)
	require.NotContains(t, string(configuration), pushToken)
}

func TestPushFailsOnAWrongTokenWithoutShowingIt(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	target := remote.target()
	target.PushToken = "a-wrong-token-that-must-not-leak"

	err = newPusher(t).Push(t.Context(), caller.root, taken.Commit, target)

	require.Error(t, err)
	require.NotContains(t, err.Error(), target.PushToken)
	require.NotContains(t, err.Error(), "YS13cm9uZy10b2tlbi10aGF0LW11c3Qtbm90LWxlYWs")
	require.Contains(t, err.Error(), runID)
	require.Empty(t, remote.git("for-each-ref"))
}

func TestPushRetriesATransientFailure(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures = 2
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	require.NoError(t, newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target()))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushGivesUpAfterTheMaximumAttempts(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	remote.failures = 100
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	err = newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target())

	require.ErrorContains(t, err, "503")
	require.Equal(t, 3, remote.unavailable)
}

func TestPushDoesNotRetryARefusal(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	target := remote.target()
	target.PushToken = "wrong"

	require.Error(t, newPusher(t).Push(t.Context(), caller.root, taken.Commit, target))
	require.Equal(t, 1, remote.unauthorized)
}

func TestPushWorksWithSHA256(t *testing.T) {
	isolateGit(t)
	remote := newGitRemoteIn(t, "sha256")
	caller := newCallerRepositoryAt(t, t.TempDir(), "sha256")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)
	require.Len(t, taken.Commit, 64)

	require.NoError(t, newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target()))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushWorksFromADirectoryWithALineBreak(t *testing.T) {
	isolateGit(t)
	remote := newGitRemote(t)
	caller := newCallerRepositoryAt(t, filepath.Join(t.TempDir(), "line\nbreak \"quoted\""), "sha1")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	require.NoError(t, newPusher(t).Push(t.Context(), caller.root, taken.Commit, remote.target()))

	require.Equal(t, taken.Commit, remote.git("rev-parse", "refs/runs/"+runID))
}

func TestPushRefusesAnIncompleteTarget(t *testing.T) {
	testCases := []struct {
		name   string
		target push.Target
		want   string
	}{
		{name: "no scheme", target: push.Target{ServerURL: "example.com", Project: "p", RunID: "r", PushToken: "t"}, want: "not http or https"},
		{name: "no token", target: push.Target{ServerURL: "https://example.com", Project: "p", RunID: "r"}, want: "are required"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := newPusher(t).Push(t.Context(), t.TempDir(), "commit", testCase.target)

			require.ErrorContains(t, err, testCase.want)
		})
	}
}

// gitRemote is the server's git remote as B64 describes it: two routes behind basic
// authentication with the run's id and push token, served by git's own http-backend.
type gitRemote struct {
	t       *testing.T
	root    string
	server  *httptest.Server
	mutex   sync.Mutex
	routes  []string
	hostile []string
	// failures is how many authorized requests answer 503 before the remote works.
	failures     int
	unavailable  int
	unauthorized int
}

// count increments counter and answers its new value.
func (r *gitRemote) count(counter *int) int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	*counter++
	return *counter
}

func newGitRemote(t *testing.T) *gitRemote {
	t.Helper()
	return newGitRemoteIn(t, "sha1")
}

func newGitRemoteIn(t *testing.T, objectFormat string) *gitRemote {
	t.Helper()
	root := t.TempDir()
	remote := &gitRemote{t: t, root: root}
	runGit(t, root, "init", "-q", "--bare", "--object-format="+objectFormat, "project.git")
	execPath := strings.TrimSpace(runGit(t, "", "--exec-path"))
	backend := &cgi.Handler{
		Path: filepath.Join(execPath, "git-http-backend"),
		Env: []string{
			"GIT_PROJECT_ROOT=" + root,
			"GIT_HTTP_EXPORT_ALL=1",
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=" + os.DevNull,
			// http-backend serves receive-pack only to an authenticated user.
			"REMOTE_USER=" + runID,
		},
	}
	remote.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		remote.serve(writer, request, backend)
	}))
	t.Cleanup(remote.server.Close)
	return remote
}

func (r *gitRemote) serve(writer http.ResponseWriter, request *http.Request, backend http.Handler) {
	route := request.Method + " " + request.URL.Path
	allowed := (route == "GET /git/project.git/info/refs" && request.URL.Query().Get("service") == "git-receive-pack") ||
		route == "POST /git/project.git/git-receive-pack"
	if !allowed {
		http.NotFound(writer, request)
		return
	}
	user, password, ok := request.BasicAuth()
	if !ok || user != runID || password != pushToken {
		r.count(&r.unauthorized)
		writer.Header().Set("WWW-Authenticate", `Basic realm="builder"`)
		writer.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.count(&r.unavailable) <= r.failures {
		writer.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	r.mutex.Lock()
	r.routes = append(r.routes, route)
	if request.Header.Get("X-Hostile") != "" {
		r.hostile = append(r.hostile, route)
	}
	r.mutex.Unlock()
	request.Header.Del("Authorization")
	request.URL.Path = strings.TrimPrefix(request.URL.Path, "/git")
	backend.ServeHTTP(writer, request)
}

func (r *gitRemote) target() push.Target {
	return push.Target{ServerURL: r.server.URL, Project: "project", RunID: runID, PushToken: pushToken}
}

func (r *gitRemote) authorizedRoutes() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string(nil), r.routes...)
}

func (r *gitRemote) hostileHeaders() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return append([]string(nil), r.hostile...)
}

func (r *gitRemote) git(arguments ...string) string {
	r.t.Helper()
	return strings.TrimSpace(runGit(r.t, filepath.Join(r.root, "project.git"), arguments...))
}

type callerRepository struct {
	t    *testing.T
	root string
}

func newCallerRepository(t *testing.T) callerRepository {
	t.Helper()
	return newCallerRepositoryAt(t, t.TempDir(), "sha1")
}

func newCallerRepositoryAt(t *testing.T, root, objectFormat string) callerRepository {
	t.Helper()
	require.NoError(t, os.MkdirAll(root, 0o750))
	repository := callerRepository{t: t, root: root}
	repository.git("init", "-q", "-b", "main", "--object-format="+objectFormat)
	repository.write("file.txt", "committed\n")
	repository.git("add", "--all")
	repository.git("commit", "-q", "--no-verify", "--no-gpg-sign", "-m", "first")
	repository.write("file.txt", "changed\n")
	return repository
}

func (r callerRepository) git(arguments ...string) string {
	r.t.Helper()
	return strings.TrimSpace(runGit(r.t, r.root, arguments...))
}

func (r callerRepository) write(path, content string) {
	r.t.Helper()
	absolute := filepath.Join(r.root, path)
	require.NoError(r.t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(r.t, os.WriteFile(absolute, []byte(content), 0o600))
}

func runGit(t *testing.T, directory string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", arguments...)
	command.Dir = directory
	output, err := command.CombinedOutput()
	require.NoError(t, err, "git %v: %s", arguments, output)
	return string(output)
}

// isolateGit keeps the developer's git configuration out of the test (TST-013).
func isolateGit(t *testing.T) {
	t.Helper()
	configuration := filepath.Join(t.TempDir(), "gitconfig")
	require.NoError(t, os.WriteFile(configuration, []byte("[user]\n\tname = Test\n\temail = test@example.com\n"), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", configuration)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
}

// recordGitArguments puts a git first on PATH that records its arguments and runs the real
// one; it answers the file the arguments go to.
func recordGitArguments(t *testing.T) string {
	t.Helper()
	real, err := exec.LookPath("git")
	require.NoError(t, err)
	shims := t.TempDir()
	recorded := filepath.Join(shims, "arguments")
	writeExecutable(t, filepath.Join(shims, "git"), "#!/bin/sh\necho \"$@\" >> '"+recorded+"'\nexec '"+real+"' \"$@\"\n")
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	return recorded
}

func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o700)) //nolint:gosec // G306: a test script must be executable
}

func newPusher(t *testing.T) *push.Pusher {
	t.Helper()
	pusher, err := push.New(&push.Options{InitialBackoff: time.Millisecond})
	require.NoError(t, err)
	return pusher
}
