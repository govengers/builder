package git_test

import (
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// remote is a project's repository served over smart HTTP by a bare test handler: the client's
// protocol, without the server's authentication (the controller's tests cover that).
type remote struct {
	repositories *git.Repositories
	project      uuid.UUID
	server       *httptest.Server
	run          uuid.UUID // the run the next push is for
	received     atomic.Int64
}

func newRepositories(t *testing.T) *git.Repositories {
	t.Helper()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	return repositories
}

func newRemote(t *testing.T) *remote {
	t.Helper()
	served := &remote{repositories: newRepositories(t), project: uuid.Must(uuid.NewV7())}
	served.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && strings.HasSuffix(request.URL.Path, "/info/refs"):
			writer.Header().Set("Content-Type", "application/x-git-receive-pack-advertisement")
			if err := served.repositories.Advertise(request.Context(), served.project, writer); err != nil {
				t.Errorf("advertise: %v", err)
			}
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/git-receive-pack"):
			counted := &countingReader{reader: request.Body}
			writer.Header().Set("Content-Type", "application/x-git-receive-pack-result")
			if err := served.repositories.Receive(request.Context(), served.project, served.run, counted, writer); err != nil {
				t.Errorf("receive: %v", err)
			}
			served.received.Store(counted.count)
		default:
			http.NotFound(writer, request)
		}
	}))
	t.Cleanup(served.server.Close)
	return served
}

// advertisement is what a push sees: the refs receive-pack advertises.
func (r *remote) advertisement(t *testing.T) string {
	t.Helper()
	var output strings.Builder
	require.NoError(t, r.repositories.Advertise(t.Context(), r.project, &output))
	return output.String()
}

func (r *remote) url() string { return r.server.URL + "/git/project.git" }

type countingReader struct {
	reader io.Reader
	count  int64
}

func (c *countingReader) Read(data []byte) (int, error) {
	read, err := c.reader.Read(data)
	c.count += int64(read)
	return read, err
}

// checkout is a caller's working tree.
type checkout struct {
	t         *testing.T
	directory string
}

func newCheckout(t *testing.T) *checkout {
	t.Helper()
	created := &checkout{t: t, directory: t.TempDir()}
	created.git("init", "--quiet")
	return created
}

func (c *checkout) git(arguments ...string) string {
	c.t.Helper()
	output, err := c.run(arguments...)
	require.NoError(c.t, err, output)
	return strings.TrimSpace(output)
}

func (c *checkout) run(arguments ...string) (string, error) {
	command := exec.CommandContext(c.t.Context(), "git", append([]string{"-C", c.directory}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=builder", "GIT_AUTHOR_EMAIL=builder@example.com", "GIT_COMMITTER_NAME=builder", "GIT_COMMITTER_EMAIL=builder@example.com")
	output, err := command.CombinedOutput()
	return string(output), err
}

func (c *checkout) write(name, content string) {
	c.t.Helper()
	path := filepath.Join(c.directory, name)
	require.NoError(c.t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(c.t, os.WriteFile(path, []byte(content), 0o600))
}

// snapshot commits the working tree as a parentless commit, as the CLI does (B67).
func (c *checkout) snapshot() string {
	c.t.Helper()
	c.git("add", "-A")
	return c.git("commit-tree", "-m", "snapshot", c.git("write-tree"))
}

func (c *checkout) push(url, refspec string) (string, error) {
	return c.run("push", "--porcelain", url, refspec)
}

func TestAPushOfARunIsTakenReadAndAccepted(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	served.run = uuid.Must(uuid.NewV7())
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	commit := caller.snapshot()

	output, err := caller.push(served.url(), commit+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	snapshot, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.NoError(t, err)
	require.Equal(t, commit, snapshot.Commit)
	require.Equal(t, caller.git("rev-parse", commit+"^{tree}"), snapshot.Tree)

	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, commit))
	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, commit), "accepting twice is harmless")
	again, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.NoError(t, err)
	require.Equal(t, snapshot, again, "the accepted ref still names the snapshot")

	advertised := served.advertisement(t)
	require.Contains(t, advertised, "refs/bases/"+served.run.String())
	require.NotContains(t, advertised, "refs/runs/")
	require.NotContains(t, advertised, "refs/accepted/")
}

func TestTheHookRefusesEveryPushButTheCreationOfTheRunsRef(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	served.run = uuid.Must(uuid.NewV7())
	caller := newCheckout(t)
	caller.write("a.txt", "a")
	commit := caller.snapshot()
	runRef := "refs/runs/" + served.run.String()

	refused := map[string]string{
		"another ref":       commit + ":refs/heads/main",
		"another run's ref": commit + ":refs/runs/" + uuid.NewString(),
		"two refs at once":  commit + ":" + runRef,
	}
	for name, refspec := range refused {
		arguments := []string{refspec}
		if name == "two refs at once" {
			arguments = append(arguments, commit+":refs/heads/other")
		}
		output, err := caller.run(append([]string{"push", "--porcelain", served.url()}, arguments...)...)
		require.Error(t, err, name)
		require.Contains(t, output, "pre-receive hook declined", name)
	}
	_, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.ErrorIs(t, err, model.ErrNotFound, "nothing of a refused push landed")

	output, err := caller.push(served.url(), commit+":"+runRef)
	require.NoError(t, err, output)
	caller.write("a.txt", "b")
	second := caller.snapshot()
	output, err = caller.push(served.url(), "+"+second+":"+runRef)
	require.Error(t, err, "a second push to the run's ref is refused")
	require.Contains(t, output, runRef)
	output, err = caller.push(served.url(), ":"+runRef)
	require.Error(t, err, "a delete is refused: %s", output)

	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, commit))
	output, err = caller.push(served.url(), second+":"+runRef)
	require.Error(t, err, "an accepted run takes no second push")
	require.Contains(t, output, "pushed already")
	snapshot, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.NoError(t, err)
	require.Equal(t, commit, snapshot.Commit)
}

func TestTheHookDecidesOnTheCommandsAlone(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	hook := filepath.Join(filepath.Dir(filepath.Dir(repositories.Path(project))), "hooks", "pre-receive")
	zero, commit := strings.Repeat("0", 40), strings.Repeat("a", 40)
	run := "refs/runs/" + uuid.NewString()
	cases := []struct {
		name     string
		expected string
		input    string
		accepted bool
	}{
		{name: "the creation of the run's ref", expected: run, input: zero + " " + commit + " " + run + "\n", accepted: true},
		{name: "no ref named by the server", expected: "", input: zero + " " + commit + " " + run + "\n"},
		{name: "an update", expected: run, input: commit + " " + commit + " " + run + "\n"},
		{name: "a delete", expected: run, input: commit + " " + zero + " " + run + "\n"},
		{name: "another ref", expected: run, input: zero + " " + commit + " refs/heads/main\n"},
		{name: "no command", expected: run, input: ""},
		{name: "two commands", expected: run, input: zero + " " + commit + " " + run + "\n" + zero + " " + commit + " " + run + "\n"},
	}
	for _, testCase := range cases {
		command := exec.CommandContext(t.Context(), hook)
		command.Dir = repositories.Path(project)
		command.Env = append(os.Environ(), "BUILDER_PUSH_REF="+testCase.expected, "GIT_DIR="+repositories.Path(project))
		command.Stdin = strings.NewReader(testCase.input)
		output, err := command.CombinedOutput()
		if testCase.accepted {
			require.NoError(t, err, "%s: %s", testCase.name, output)
		} else {
			require.Error(t, err, testCase.name)
			require.Contains(t, string(output), "builder:", testCase.name)
		}
	}
}

func TestBaseRefsKeepTheNewestFiftySnapshots(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	caller := newCheckout(t)
	caller.write("file", "content")
	commit := caller.snapshot()
	var runs []uuid.UUID
	for range 52 {
		served.run = uuid.Must(uuid.NewV7())
		runs = append(runs, served.run)
		output, err := caller.push(served.url(), commit+":refs/runs/"+served.run.String())
		require.NoError(t, err, output)
		require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, commit))
	}
	advertised := served.advertisement(t)
	require.Equal(t, 50, strings.Count(advertised, "refs/bases/"))
	require.NotContains(t, advertised, runs[0].String())
	require.NotContains(t, advertised, runs[1].String())
	require.Contains(t, advertised, runs[51].String())
}

// A snapshot whose parent is an advertised base ref and that differs from it in one file sends
// a pack in proportion to the change (B68). git excludes objects along commit ancestry only: a
// parentless snapshot sends its whole tree whatever the server advertises.
func TestAOneFileChangeOnABaseSendsASmallPack(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	caller := newCheckout(t)
	for index := range 40 {
		caller.write(fmt.Sprintf("package%d/file.bin", index), randomText(t, 16<<10))
	}
	first := caller.snapshot()
	served.run = uuid.Must(uuid.NewV7())
	output, err := caller.push(served.url(), first+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, first))
	full := served.received.Load()
	require.Greater(t, full, int64(300<<10), "the first push sends the whole tree")

	caller.write("package7/file.bin", randomText(t, 16<<10))
	caller.git("add", "-A")
	tree := caller.git("write-tree")
	onBase := caller.git("commit-tree", "-p", first, "-m", "snapshot", tree)
	served.run = uuid.Must(uuid.NewV7())
	output, err = caller.push(served.url(), onBase+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	require.Less(t, served.received.Load(), int64(40<<10), "the push sends the changed file and its trees, not the tree")

	parentless := caller.git("commit-tree", "-m", "another snapshot", tree)
	served.run = uuid.Must(uuid.NewV7())
	output, err = caller.push(served.url(), parentless+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	require.Greater(t, served.received.Load(), full/2, "a parentless snapshot shares no ancestry with a base")
}

func TestCheckoutIsAStandaloneShallowRepository(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	served.run = uuid.Must(uuid.NewV7())
	caller := newCheckout(t)
	caller.write("cmd/main.go", "package main\n")
	caller.write(".gitmodules", "[submodule \"x\"]\n\tpath = x\n\turl = https://example.com/x.git\n")
	commit := caller.snapshot()
	output, err := caller.push(served.url(), commit+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)

	workspace := filepath.Join(t.TempDir(), "workspace")
	tree, err := served.repositories.Checkout(t.Context(), served.project, commit, workspace)
	require.NoError(t, err)
	require.Equal(t, caller.git("rev-parse", commit+"^{tree}"), tree)
	content, err := os.ReadFile(filepath.Join(workspace, "cmd", "main.go")) //nolint:gosec // G304: the test's own workspace
	require.NoError(t, err)
	require.Equal(t, "package main\n", string(content))
	checkedOut := &checkout{t: t, directory: workspace}
	require.Empty(t, checkedOut.git("remote"), "no link to the bare repository")
	require.NoFileExists(t, filepath.Join(workspace, ".git", "FETCH_HEAD"))
	require.Equal(t, "true", checkedOut.git("rev-parse", "--is-shallow-repository"))
	require.NoDirExists(t, filepath.Join(workspace, "x"), "no submodule")

	_, err = served.repositories.Checkout(t.Context(), served.project, strings.Repeat("b", 40), filepath.Join(t.TempDir(), "other"))
	require.ErrorIs(t, err, model.ErrCommitNotFound)
}

func TestNewNeedsItsOptions(t *testing.T) {
	t.Parallel()
	_, err := git.New(nil)
	require.Error(t, err)
	_, err = git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: "relative", MaximumPackBytes: 1})
	require.Error(t, err)
}

func randomText(t *testing.T, size int) string {
	t.Helper()
	random := make([]byte, size/2)
	_, err := rand.Read(random)
	require.NoError(t, err)
	return fmt.Sprintf("%x", random)
}
