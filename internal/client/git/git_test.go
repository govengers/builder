package git_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/testprocess"
)

func TestMain(m *testing.M) {
	// The test binary stands in for `server limit-exec` when a test's Repositories run it so.
	if status, handled := process.LimitExecMain(os.Args, os.Stderr); handled {
		os.Exit(status)
	}
	if os.Getenv(ensureData) != "" {
		os.Exit(ensureAsAProcess())
	}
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
	return serveRemote(t, newRepositories(t), uuid.Must(uuid.NewV7()))
}

// serveRemote serves a project's repository once more: a second remote takes a push for another
// run while the first one's push is under way.
func serveRemote(t *testing.T, repositories *git.Repositories, project uuid.UUID) *remote {
	t.Helper()
	served := &remote{repositories: repositories, project: project}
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
	return c.runInput("", arguments...)
}

func (c *checkout) runInput(input string, arguments ...string) (string, error) {
	if len(arguments) > 0 && arguments[0] == "push" {
		// as testapplication's checkout does (localReceivePack): a local receive-pack takes neither
		// -c nor GIT_CONFIG_*, and git's default receive.autogc detaches a maintenance into the
		// repository under test, holding objects/maintenance.lock past the push
		arguments = append([]string{"push", "--receive-pack=git -c receive.autogc=false receive-pack"}, arguments[1:]...)
	}
	command := exec.CommandContext(c.t.Context(), "git", append([]string{"-C", c.directory}, arguments...)...)
	command.Stdin = strings.NewReader(input)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=builder", "GIT_AUTHOR_EMAIL=builder@example.com", "GIT_COMMITTER_NAME=builder", "GIT_COMMITTER_EMAIL=builder@example.com")
	output, err := command.CombinedOutput()
	return string(output), err
}

// A test's local push runs receive-pack with receive.autogc=false, as the server's does: a hook of
// the receiving repository reads the configuration receive-pack runs with.
func TestAFixturePushRunsReceivePackWithoutAutoMaintenance(t *testing.T) {
	t.Parallel()
	requireReceivePackWithoutAutoGC(t, func(remote string) {
		caller := newCheckout(t)
		caller.write("main.go", "package main\n")
		caller.git("push", "--quiet", remote, caller.snapshot()+":refs/heads/main")
	})
}

// requireReceivePackWithoutAutoGC has push push into a bare repository whose post-receive hook
// records receive.autogc as receive-pack sees it, and requires false.
func requireReceivePackWithoutAutoGC(t *testing.T, push func(remote string)) {
	t.Helper()
	remote, seen := filepath.Join(t.TempDir(), "remote.git"), filepath.Join(t.TempDir(), "seen")
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", "--bare", remote).CombinedOutput()
	require.NoError(t, err, string(output))
	testprocess.WriteExecutable(t, filepath.Join(remote, "hooks", "post-receive"), "#!/bin/sh\ngit config --get receive.autogc > "+seen+"\n")
	push(remote)
	recorded, err := os.ReadFile(seen) //nolint:gosec // G304: the test's own temporary file
	require.NoError(t, err)
	require.Equal(t, "false", strings.TrimSpace(string(recorded)), "receive-pack runs with receive.autogc=false")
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

// tree stages the working tree and answers its tree.
func (c *checkout) tree() string {
	c.t.Helper()
	c.git("add", "-A")
	return c.git("write-tree")
}

// commit writes a snapshot commit as the CLI does (B67): the fixed identity, time and message,
// with the parents given; without parents it is P(T), the base of the tree.
func (c *checkout) commit(tree string, parents ...string) string {
	c.t.Helper()
	content := string(git.BaseCommit(tree))
	for _, parent := range parents {
		content = strings.Replace(content, "\nauthor ", "\nparent "+parent+"\nauthor ", 1)
	}
	output, err := c.runInput(content, "hash-object", "-w", "-t", "commit", "--stdin")
	require.NoError(c.t, err, output)
	return strings.TrimSpace(output)
}

func (c *checkout) push(url, refspec string) (string, error) {
	return c.run("push", "--porcelain", url, refspec)
}

// Agents of one project start at the same moment, from the same tree: each push brings the same
// new objects, and one comes while the other's pack and its .keep stand in the repository.
func TestAPushOfTheSameObjectsAsOneUnderWayIsTaken(t *testing.T) {
	t.Parallel()
	first := newRemote(t)
	second := serveRemote(t, first.repositories, first.project)
	first.run, second.run = uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	commit := caller.snapshot()
	// The first push to update a ref waits there, its pack moved in and its .keep not yet removed.
	signals := t.TempDir()
	held, release := filepath.Join(signals, "held"), filepath.Join(signals, "release")
	testprocess.WriteExecutable(t, filepath.Join(first.repositories.Hooks(), "reference-transaction"),
		"#!/bin/sh\nif [ \"$1\" = prepared ] && mkdir '"+held+"' 2>/dev/null; then\n    while [ ! -e '"+release+"' ]; do sleep 0.05; done\nfi\nexit 0\n")
	open := sync.OnceFunc(func() { assert.NoError(t, os.WriteFile(release, nil, 0o600)) })
	t.Cleanup(open) // before the servers' close, which waits for the held push
	pushed := make(chan error, 1)
	go func() {
		output, err := caller.push(first.url(), commit+":refs/runs/"+first.run.String())
		if err != nil {
			err = fmt.Errorf("%w: %s", err, output)
		}
		pushed <- err
	}()
	require.Eventually(t, func() bool { _, err := os.Stat(held); return err == nil }, 30*time.Second, 10*time.Millisecond, "the first push is held")
	keeps, err := filepath.Glob(filepath.Join(first.repositories.Path(first.project), "objects", "pack", "*.keep"))
	require.NoError(t, err)
	require.Len(t, keeps, 1, "the first push's pack is kept while its ref is not written")
	content, err := os.ReadFile(keeps[0])
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(string(content), "receive-pack "), "a collection still knows it as receive-pack's: %q", content)

	output, err := caller.push(second.url(), commit+":refs/runs/"+second.run.String())

	require.NoError(t, err, output)
	open()
	require.NoError(t, <-pushed)
	keeps, err = filepath.Glob(filepath.Join(first.repositories.Path(first.project), "objects", "pack", "*.keep"))
	require.NoError(t, err)
	require.Empty(t, keeps, "a .keep left over would keep its pack for good")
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

	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, snapshot, true))
	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, snapshot, true), "accepting twice is harmless")
	again, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.NoError(t, err)
	require.Equal(t, snapshot, again, "the accepted ref still names the pushed commit")

	// P(T) as the CLI writes it with git commit-tree and the fixed identity: the same bytes, the
	// same id, so the base the server advertises is the one the caller holds.
	fixed := []string{
		"GIT_AUTHOR_NAME=builder", "GIT_AUTHOR_EMAIL=snapshot@builder.invalid", "GIT_AUTHOR_DATE=946684800 +0000",
		"GIT_COMMITTER_NAME=builder", "GIT_COMMITTER_EMAIL=snapshot@builder.invalid", "GIT_COMMITTER_DATE=946684800 +0000",
	}
	command := exec.CommandContext(t.Context(), "git", "-C", caller.directory, "commit-tree", "-m", "builder snapshot", snapshot.Tree)
	command.Env = append(os.Environ(), append(fixed, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)...)
	base, err := command.Output()
	require.NoError(t, err)
	advertised := served.advertisement(t)
	require.Contains(t, advertised, strings.TrimSpace(string(base))+" refs/bases/"+served.run.String(), "the base is P(T), never the pushed commit")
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

	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, model.Snapshot{Commit: commit, Tree: caller.git("rev-parse", commit+"^{tree}")}, true))
	output, err = caller.push(served.url(), second+":"+runRef)
	require.Error(t, err, "an accepted run takes no second push")
	require.Contains(t, output, "pushed already")
	require.Contains(t, output, "the commit "+commit+" is the one that runs"+model.PushAgain)
	snapshot, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.NoError(t, err)
	require.Equal(t, commit, snapshot.Commit)

	served.run = uuid.Must(uuid.NewV7())
	tree := caller.tree()
	for name, pushed := range map[string]string{
		"a parent that is no base": caller.commit(tree, commit),
		"two parents":              caller.commit(tree, caller.commit(tree), caller.commit(caller.git("rev-parse", commit+"^{tree}"))),
	} {
		output, err := caller.push(served.url(), pushed+":refs/runs/"+served.run.String())
		require.Error(t, err, name)
		require.Contains(t, output, "pre-receive hook declined", name)
	}
	output, err = caller.push(served.url(), caller.commit(tree, caller.commit(caller.git("rev-parse", commit+"^{tree}")))+":refs/runs/"+served.run.String())
	require.NoError(t, err, "a snapshot on an advertised base is taken: %s", output)

	// A gitlink deep in the tree passes the hook: the intake refuses it with the run errored (B92).
	served.run = uuid.Must(uuid.NewV7())
	caller.git("update-index", "--add", "--cacheinfo", "160000,"+commit+",vendor/module/sub")
	withGitlink := caller.commit(caller.git("write-tree"))
	caller.git("update-index", "--force-remove", "vendor/module/sub")
	output, err = caller.push(served.url(), withGitlink+":refs/runs/"+served.run.String())
	require.NoError(t, err, "the hook reads no tree: %s", output)
}

// The hook reads the pushed commit and the base refs, never a tree (B92): a one-file change on a
// base of many files costs it the same few git commands as on an empty one: which commands, not
// how long, so a few hundred files show it.
func TestTheHookReadsNoTree(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	served.run = uuid.Must(uuid.NewV7())
	caller := newCheckout(t)
	for index := range 300 {
		caller.write(fmt.Sprintf("directory/%d/file.txt", index), strconv.Itoa(index))
	}
	base := caller.snapshot()
	output, err := caller.push(served.url(), base+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, model.Snapshot{Commit: base, Tree: caller.git("rev-parse", base+"^{tree}")}, true))
	baseRef := "refs/bases/" + served.run.String()
	advertised := served.advertisement(t)
	position := strings.Index(advertised, " "+baseRef)
	require.GreaterOrEqual(t, position, 40)
	parent := advertised[position-40 : position] // the object id before the ref's name
	caller.git("fetch", "--quiet", served.repositories.Path(served.project), baseRef)
	caller.write("directory/0/file.txt", "changed")
	pushed := caller.commit(caller.tree(), parent)
	caller.git("push", "--quiet", served.repositories.Path(served.project), pushed+":refs/incoming/probe") // the objects, as receive-pack holds them

	trace := filepath.Join(t.TempDir(), "trace")
	run := "refs/runs/" + uuid.NewString()
	command := exec.CommandContext(t.Context(), filepath.Join(filepath.Dir(filepath.Dir(served.repositories.Path(served.project))), "hooks", "pre-receive"))
	command.Dir = served.repositories.Path(served.project)
	command.Env = append(os.Environ(), "BUILDER_PUSH_REF="+run, "GIT_DIR="+served.repositories.Path(served.project), "GIT_TRACE="+trace)
	command.Stdin = strings.NewReader(strings.Repeat("0", 40) + " " + pushed + " " + run + "\n")
	hookOutput, err := command.CombinedOutput()
	require.NoError(t, err, string(hookOutput))

	traced, err := os.ReadFile(trace) //nolint:gosec // G304: the test's own temporary file
	require.NoError(t, err)
	var commands []string
	for line := range strings.Lines(string(traced)) {
		if _, call, found := strings.Cut(line, "trace: built-in: git "); found {
			commands = append(commands, strings.Fields(call)[0])
		}
	}
	require.Equal(t, []string{"rev-parse", "rev-parse", "cat-file", "rev-list", "for-each-ref"}, commands, "no command of the hook reads a tree")
}

func TestTheHookDecidesOnTheCommandsAlone(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	hook := filepath.Join(filepath.Dir(filepath.Dir(repositories.Path(project))), "hooks", "pre-receive")
	zero := strings.Repeat("0", 40)
	empty, err := exec.CommandContext(t.Context(), "git", "-C", repositories.Path(project), "hash-object", "-w", "-t", "tree", os.DevNull).Output()
	require.NoError(t, err)
	writer := exec.CommandContext(t.Context(), "git", "-C", repositories.Path(project), "hash-object", "-w", "-t", "commit", "--stdin")
	writer.Stdin = bytes.NewReader(git.BaseCommit(strings.TrimSpace(string(empty))))
	written, err := writer.Output()
	require.NoError(t, err)
	commit := strings.TrimSpace(string(written))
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

	// The .keep of an accepted push is made the same for every push. One that cannot be written
	// stays whole, refuses nothing and says nothing, which would name the quarantine to the client.
	taken := func(prepare func(pack, keep string)) (pack, content string) {
		quarantine := t.TempDir()
		pack = filepath.Join(quarantine, "pack")
		keep := filepath.Join(pack, "pack-a.keep")
		require.NoError(t, os.Mkdir(pack, 0o750))
		require.NoError(t, os.WriteFile(keep, []byte("receive-pack 1 on a\n"), 0o600))
		prepare(pack, keep)
		command := exec.CommandContext(t.Context(), hook)
		command.Dir = repositories.Path(project)
		command.Env = append(os.Environ(), "BUILDER_PUSH_REF="+run, "GIT_DIR="+repositories.Path(project), "GIT_QUARANTINE_PATH="+quarantine)
		command.Stdin = strings.NewReader(zero + " " + commit + " " + run + "\n")
		output, err := command.CombinedOutput()
		require.NoError(t, err, string(output))
		require.Empty(t, string(output))
		written, err := os.ReadFile(keep) //nolint:gosec // G304: the test's own temporary file
		require.NoError(t, err)
		require.NoFileExists(t, keep+".new")
		return pack, string(written)
	}
	_, content := taken(func(string, string) {})
	require.Equal(t, "receive-pack of builder\n", content)

	if os.Geteuid() != 0 { // root writes into any directory
		sealed, content := taken(func(pack, _ string) {
			require.NoError(t, os.Chmod(pack, 0o500)) //nolint:gosec // G302: a directory that takes no new file
		})
		require.NoError(t, os.Chmod(sealed, 0o750)) //nolint:gosec // G302: for the temporary directory's removal
		require.Equal(t, "receive-pack 1 on a\n", content)
	}
	if _, err := os.Stat("/dev/full"); err == nil { // a write that fails only once the file is open
		_, content := taken(func(_, keep string) { require.NoError(t, os.Symlink("/dev/full", keep+".new")) })
		require.Equal(t, "receive-pack 1 on a\n", content)
	}
}

// noOpenRuns is RetireBases's answer of a project without open runs.
func noOpenRuns(context.Context, []uuid.UUID) (map[uuid.UUID]bool, error) { return nil, nil }

// Bases are P(T) of the newest 50 accepted trees and never chain: after 60 runs whose snapshots
// each sit on the newest base, the base refs reach at most 50 commits in all (B68), and the base
// of a run still open stays besides, its P(T) (B117).
func TestBaseRefsKeepTheNewestFiftyTreesWithoutChains(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	caller := newCheckout(t)
	var runs []uuid.UUID
	parent := ""
	for index := range 60 {
		caller.write("file", fmt.Sprintf("content %d", index))
		tree := caller.tree()
		var pushed string
		if parent == "" {
			pushed = caller.commit(tree)
		} else {
			pushed = caller.commit(tree, parent)
		}
		served.run = uuid.Must(uuid.NewV7())
		runs = append(runs, served.run)
		output, err := caller.push(served.url(), pushed+":refs/runs/"+served.run.String())
		require.NoError(t, err, output)
		require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, model.Snapshot{Commit: pushed, Tree: tree}, true))
		require.NoError(t, served.repositories.RetireBases(t.Context(), served.project, func(_ context.Context, asked []uuid.UUID) (map[uuid.UUID]bool, error) {
			require.LessOrEqual(t, len(asked), 2, "asked only about the bases beyond the newest")
			return map[uuid.UUID]bool{runs[0]: true}, nil // still queued
		}))
		parent = caller.commit(tree) // P(T), the base the server now advertises
	}
	advertised := served.advertisement(t)
	require.Equal(t, 51, strings.Count(advertised, "refs/bases/"), "the newest 50 and the open run's")
	require.Contains(t, advertised, runs[0].String(), "an open run's P(T) is kept, however many accepts follow")
	require.NotContains(t, advertised, runs[9].String())
	require.Contains(t, advertised, runs[10].String())
	require.Contains(t, advertised, runs[59].String())
	listed, err := exec.CommandContext(t.Context(), "git", "-C", served.repositories.Path(served.project), "rev-list", "--count", "--glob=refs/bases/*").Output()
	require.NoError(t, err)
	require.Equal(t, "51", strings.TrimSpace(string(listed)), "the bases reach their own commits, no chain behind them")
	require.NoError(t, served.repositories.RetireBases(t.Context(), served.project, noOpenRuns))
	require.NotContains(t, served.advertisement(t), runs[0].String(), "retired once its run ended")
}

// A snapshot whose parent is an advertised base, P(T) of an accepted tree, and that differs
// from it in one file sends a pack in proportion to the change (B68). git excludes objects along commit ancestry only: a
// parentless snapshot sends its whole tree whatever the server advertises.
func TestAOneFileChangeOnABaseSendsASmallPack(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	caller := newCheckout(t)
	for index := range 40 {
		caller.write(fmt.Sprintf("package%d/file.bin", index), randomText(t, 16<<10))
	}
	firstTree := caller.tree()
	first := caller.commit(firstTree)
	served.run = uuid.Must(uuid.NewV7())
	output, err := caller.push(served.url(), first+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, model.Snapshot{Commit: first, Tree: firstTree}, true))
	full := served.received.Load()
	require.Greater(t, full, int64(300<<10), "the first push sends the whole tree")

	caller.write("package7/file.bin", randomText(t, 16<<10))
	tree := caller.tree()
	onBase := caller.commit(tree, first)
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

func TestWalkCountsEveryEntryOfATree(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("small.txt", strings.Repeat("s", 600))
	caller.write("a/1", "1")
	require.NoError(t, os.Symlink("small.txt", filepath.Join(caller.directory, "link")))
	plain := caller.commit(caller.tree())
	caller.git("update-index", "--add", "--cacheinfo", "160000,"+plain+",vendor/sub")
	withSubmodule := caller.commit(caller.git("write-tree"))
	caller.git("push", "--quiet", repositories.Path(project), plain+":refs/bases/plain", withSubmodule+":refs/bases/submodule")

	wide := model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20}
	totals, err := repositories.Walk(t.Context(), project, plain, wide)
	require.NoError(t, err)
	require.Equal(t, model.TreeTotals{Files: 3, Bytes: 600 + 1 + int64(len("small.txt"))}, totals, "a symlink is a file of its target's name")
	totals, err = repositories.WalkUncut(t.Context(), project, withSubmodule)
	require.NoError(t, err)
	require.Equal(t, model.TreeTotals{Files: 4, Bytes: 600 + 1 + int64(len("small.txt")), Submodules: 1}, totals, "a submodule entry is a file without bytes")
	_, err = repositories.Walk(t.Context(), project, withSubmodule, wide)
	require.ErrorIs(t, err, model.ErrSubmodules, "the walk stops at the submodule entry")
	_, err = repositories.Walk(t.Context(), project, plain, model.TreeBounds{MaximumFiles: 2, MaximumBytes: 1 << 20})
	require.EqualError(t, err, model.ErrWorkspaceTooLarge.Error()+": more than 2 files, at most 2 files of 1048576 bytes")
	_, err = repositories.Walk(t.Context(), project, plain, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 600})
	require.ErrorIs(t, err, model.ErrWorkspaceTooLarge)

	_, err = repositories.Walk(t.Context(), project, strings.Repeat("b", 40), wide)
	require.ErrorIs(t, err, model.ErrCommitNotFound)
}

func TestAcceptWithoutABaseWritesNone(t *testing.T) {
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

	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, snapshot, false))

	again, err := served.repositories.Snapshot(t.Context(), served.project, served.run)
	require.NoError(t, err)
	require.Equal(t, snapshot, again, "accepted: the snapshot stays readable")
	advertised := served.advertisement(t)
	require.NotContains(t, advertised, "refs/bases/", "a tree over the bounds never becomes a base (B92)")
	require.NotContains(t, advertised, "refs/runs/")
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

// A checkout holds exactly the blobs: no attribute of the tree or of any configuration
// transforms them (B69), and a tree with a submodule shows in its totals (B67, B92).
func TestACheckoutHoldsTheBlobsAsTheyAreAndNoSubmodule(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write(".gitattributes", "*.txt ident text eol=crlf filter=evil\n")
	caller.write("a.txt", "$Id$\nline\n")
	plain := caller.commit(caller.tree())
	caller.git("update-index", "--add", "--cacheinfo", "160000,"+plain+",vendor/sub")
	withSubmodule := caller.commit(caller.git("write-tree"))
	caller.git("push", "--quiet", repositories.Path(project), plain+":refs/bases/plain", withSubmodule+":refs/bases/submodule")

	workspace := filepath.Join(t.TempDir(), "workspace")
	_, err := repositories.Checkout(t.Context(), project, plain, workspace)
	require.NoError(t, err)
	content, err := os.ReadFile(filepath.Join(workspace, "a.txt")) //nolint:gosec // G304: the test's own workspace
	require.NoError(t, err)
	require.Equal(t, "$Id$\nline\n", string(content), "no ident, no filter, no end-of-line conversion")

	_, err = repositories.Walk(t.Context(), project, withSubmodule, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20})
	require.ErrorIs(t, err, model.ErrSubmodules, "counted at intake, refused before any checkout (B92)")
}

// recordingRunner runs git and keeps the environment of every call.
type recordingRunner struct {
	mutex        sync.Mutex
	environments [][]string
}

func (r *recordingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	r.mutex.Lock()
	r.environments = append(r.environments, invocation.Environment)
	r.mutex.Unlock()
	return process.Exec{}.Run(ctx, invocation)
}

// Every git process ignores the system's attributes as it ignores the system's configuration
// (B69): a system gitattributes cannot transform a checkout.
func TestEveryGitProcessIgnoresTheSystemsAttributes(t *testing.T) {
	t.Parallel()
	runner := &recordingRunner{}
	repositories, err := git.New(&git.Options{Runner: runner, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("a.txt", "a")
	commit := caller.commit(caller.tree())
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/bases/a")
	_, err = repositories.Checkout(t.Context(), project, commit, filepath.Join(t.TempDir(), "workspace"))
	require.NoError(t, err)
	runner.mutex.Lock()
	defer runner.mutex.Unlock()
	require.NotEmpty(t, runner.environments)
	for _, environment := range runner.environments {
		require.Contains(t, environment, "GIT_ATTR_NOSYSTEM=1")
		require.Contains(t, environment, "GIT_CONFIG_NOSYSTEM=1")
	}
}

func TestAcceptStopsWaitingForTheProjectWithItsContext(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	served.run = uuid.Must(uuid.NewV7())
	caller := newCheckout(t)
	caller.write("a.txt", "a")
	tree := caller.tree()
	commit := caller.commit(tree)
	output, err := caller.push(served.url(), commit+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	release := served.repositories.HoldProject(served.project)
	waiting, cancel := context.WithCancel(t.Context())
	accepted := make(chan error, 1)
	go func() {
		accepted <- served.repositories.Accept(waiting, served.project, served.run, model.Snapshot{Commit: commit, Tree: tree}, true)
	}()
	cancel()
	require.ErrorIs(t, <-accepted, context.Canceled, "an Accept waiting for the held project gives up with its context")
	release()
	require.NoError(t, served.repositories.Accept(t.Context(), served.project, served.run, model.Snapshot{Commit: commit, Tree: tree}, true), "the released lock is taken")
}

// The id of P(T) computed without git is the id git gives the commit it writes, in either object
// format a repository can have (B67, B99).
func TestTheSnapshotCommitsIDIsTheOneGitWrites(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	caller.git("add", "-A")
	tree := caller.git("write-tree")
	written, err := served.repositories.SnapshotCommit(t.Context(), served.project, tree)
	require.NoError(t, err)
	computed, err := served.repositories.SnapshotCommitID(tree)
	require.NoError(t, err)
	require.Equal(t, written, computed, "SHA-1")

	repository := t.TempDir()
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", "--bare", "--object-format=sha256", repository).CombinedOutput()
	require.NoError(t, err, string(output))
	hashTree := exec.CommandContext(t.Context(), "git", "-C", repository, "mktree")
	hashTree.Stdin = strings.NewReader("")
	emptyTree, err := hashTree.Output()
	require.NoError(t, err)
	tree256 := strings.TrimSpace(string(emptyTree))
	hashCommit := exec.CommandContext(t.Context(), "git", "-C", repository, "hash-object", "-t", "commit", "--stdin")
	hashCommit.Stdin = bytes.NewReader(git.BaseCommit(tree256))
	expected, err := hashCommit.Output()
	require.NoError(t, err)
	computed, err = served.repositories.SnapshotCommitID(tree256)
	require.NoError(t, err)
	require.Equal(t, strings.TrimSpace(string(expected)), computed, "SHA-256")

	_, err = served.repositories.SnapshotCommitID("not an id")
	require.Error(t, err)
}
