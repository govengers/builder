package git_test

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// runsServer serves the project's repository over smart HTTP, the run of a push named by its
// URL, /git/<run id>.git, so pushes of several runs can be in flight at once.
func runsServer(t *testing.T, repositories *git.Repositories, project uuid.UUID) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		name, _, _ := strings.Cut(strings.TrimPrefix(request.URL.Path, "/git/"), ".git/")
		run, err := uuid.Parse(name)
		if err != nil {
			http.NotFound(writer, request)
			return
		}
		switch {
		case request.Method == http.MethodGet && strings.HasSuffix(request.URL.Path, "/info/refs"):
			writer.Header().Set("Content-Type", "application/x-git-receive-pack-advertisement")
			if err := repositories.Advertise(request.Context(), project, writer); err != nil {
				t.Errorf("advertise: %v", err)
			}
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/git-receive-pack"):
			writer.Header().Set("Content-Type", "application/x-git-receive-pack-result")
			if err := repositories.Receive(request.Context(), project, run, request.Body, writer); err != nil {
				t.Errorf("receive: %v", err)
			}
		default:
			http.NotFound(writer, request)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// fifo makes a named pipe: opening it blocks until the other side opens it, an event, not a poll.
func fifo(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	return path
}

// readFIFO waits until the other side wrote to the pipe and closed it.
func readFIFO(t *testing.T, path string) {
	t.Helper()
	pipe, err := os.Open(path) //nolint:gosec // G304: the test's own pipe
	require.NoError(t, err)
	_, err = io.ReadAll(pipe)
	require.NoError(t, err)
	require.NoError(t, pipe.Close())
}

func writeFIFO(t *testing.T, path string) {
	t.Helper()
	pipe, err := os.OpenFile(path, os.O_WRONLY, 0) //nolint:gosec // G304: the test's own pipe
	require.NoError(t, err)
	_, err = io.WriteString(pipe, "go\n")
	require.NoError(t, errors.Join(err, pipe.Close()))
}

func TestAPushThatLeansOnABaseRetiredAndConsolidatedMeanwhileLandsWhole(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 64 << 20, MaximumBaseRefs: 1,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	server := runsServer(t, repositories, project)
	urlOf := func(run uuid.UUID) string { return server.URL + "/git/" + run.String() + ".git" }

	caller := newCheckout(t)
	for _, name := range []string{"a.go", "b.go", "c.go"} {
		caller.write(name, "package "+strings.TrimSuffix(name, ".go")+"\n// "+randomText(t, 4<<10)+"\n")
	}
	firstTree := caller.tree()
	first, leaning := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	output, err := caller.push(urlOf(first), caller.commit(firstTree)+":refs/runs/"+first.String())
	require.NoError(t, err, output)
	require.NoError(t, repositories.Accept(t.Context(), project, first, model.Snapshot{Commit: caller.commit(firstTree), Tree: firstTree}, true))
	// The first run's files went with its retention: its base alone reaches its tree.
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{first}))

	// The push of leaning passes the server's hook, then waits there: past its connectivity
	// check, before its objects move out of the quarantine.
	held, release := fifo(t, "held"), fifo(t, "release")
	hook := filepath.Join(data, "hooks", "pre-receive")
	require.NoError(t, os.Rename(hook, hook+".real"))
	wrapper := "#!/bin/sh\n\"$0.real\" || exit $?\nif [ \"$BUILDER_PUSH_REF\" = refs/runs/" + leaning.String() + " ]; then\n" +
		"    echo held > " + held + "\n    read -r _ < " + release + "\nfi\n"
	writeExecutable(t, hook, wrapper)
	caller.write("a.go", "package a\n// changed\n")
	leaningTree := caller.tree()
	leaningCommit := caller.commit(leaningTree, caller.commit(firstTree))
	pushed := make(chan error, 1)
	go func() {
		output, err := caller.push(urlOf(leaning), leaningCommit+":refs/runs/"+leaning.String())
		pushed <- errors.Join(err, errors.New(output))
	}()
	readFIFO(t, held)

	// Another run's accept retires the base the push leans on, and the repository's packs are
	// consolidated meanwhile.
	evicting := uuid.Must(uuid.NewV7())
	other := newCheckout(t)
	other.write("z.go", "package z\n")
	otherTree := other.tree()
	output, err = other.push(urlOf(evicting), other.commit(otherTree)+":refs/runs/"+evicting.String())
	require.NoError(t, err, output)
	require.NoError(t, repositories.Accept(t.Context(), project, evicting, model.Snapshot{Commit: other.commit(otherTree), Tree: otherTree}, true))
	require.NoError(t, repositories.RetireBases(t.Context(), project, noOpenRuns))
	require.NotContains(t, advertised(t, repositories, project), "refs/bases/"+first.String(), "the base left the advertisement")
	require.NoError(t, repositories.Consolidate(t.Context(), project))

	writeFIFO(t, release)
	err = <-pushed
	require.NotContains(t, err.Error(), "exit status", "the push lands")
	require.NoError(t, repositories.Accept(t.Context(), project, leaning, model.Snapshot{Commit: leaningCommit, Tree: leaningTree}, true))
	fsck := exec.CommandContext(t.Context(), "git", "-C", repositories.Path(project), "fsck", "--connectivity-only", "--no-dangling")
	fsck.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	report, err := fsck.CombinedOutput()
	require.NoError(t, err, "every object the pushed commit reaches is there: %s", report)
}

func advertised(t *testing.T, repositories *git.Repositories, project uuid.UUID) string {
	t.Helper()
	var output strings.Builder
	require.NoError(t, repositories.Advertise(t.Context(), project, &output))
	return output.String()
}

func TestARetiredBaseIsKeptUntilItExpires(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 64 << 20, MaximumBaseRefs: 1,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	server := runsServer(t, repositories, project)
	caller := newCheckout(t)
	var runs []uuid.UUID
	for index := range 2 {
		caller.write("file", strings.Repeat("x", index+1))
		tree := caller.tree()
		run := uuid.Must(uuid.NewV7())
		runs = append(runs, run)
		output, err := caller.push(server.URL+"/git/"+run.String()+".git", caller.commit(tree)+":refs/runs/"+run.String())
		require.NoError(t, err, output)
		require.NoError(t, repositories.Accept(t.Context(), project, run, model.Snapshot{Commit: caller.commit(tree), Tree: tree}, true))
		require.NoError(t, repositories.RetireBases(t.Context(), project, noOpenRuns))
	}
	refs := gitOutput(t, repositories.Path(project), "for-each-ref", "--format=%(refname)", "refs/retired/")
	require.Contains(t, refs, "/"+runs[0].String(), "the evicted base is retired, not deleted")
	require.NotContains(t, advertised(t, repositories, project), "refs/retired/", "a retired base is hidden")

	expired, err := repositories.ExpireRetired(t.Context(), project, time.Now().Add(-time.Hour))
	require.NoError(t, err)
	require.Zero(t, expired, "a base retired a moment ago stays")
	expired, err = repositories.ExpireRetired(t.Context(), project, time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, 1, expired)
	require.Empty(t, gitOutput(t, repositories.Path(project), "for-each-ref", "refs/retired/"))
}

func gitOutput(t *testing.T, repository string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", repository}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	output, err := command.Output()
	require.NoError(t, err)
	return strings.TrimSpace(string(output))
}

// hangingGit is git, except that repack starts a child that holds repack's output open and never
// ends, as a pack-objects that hangs would, and says so through started.
func hangingGit(t *testing.T, started string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\nfor argument; do\n    if [ \"$argument\" = repack ]; then\n        sleep 600 &\n        echo started > " + started + "\n        wait\n        exit 1\n    fi\ndone\nexec git \"$@\"\n"
	writeExecutable(t, program, script)
	return program
}

func TestAConsolidationThatHangsIsKilledWithItsChildren(t *testing.T) {
	t.Parallel()
	started := fifo(t, "started")
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: hangingGit(t, started), DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	ctx, cancel := context.WithCancel(t.Context())
	collected := make(chan error, 1)
	go func() {
		collected <- repositories.Consolidate(ctx, project)
	}()
	readFIFO(t, started)
	stopped := time.Now()
	cancel()
	require.ErrorIs(t, <-collected, context.Canceled)
	// Consolidate returns only after repack was reaped and every process holding its output had
	// gone, and releases its lock after that: the child is dead before another one can start.
	require.Less(t, time.Since(stopped), 3*time.Second, "repack's child died with its group: nothing held its output open for the 5 s wait")
}

func TestAPinHoldsACommitHiddenAndTellsAMissingCommitFromAFailure(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	commit := caller.snapshot()
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/other/loose")

	run := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Pin(t.Context(), project, run, commit))
	require.Equal(t, commit, gitOutput(t, repositories.Path(project), "rev-parse", "refs/pins/"+run.String()))
	require.NotContains(t, advertised(t, repositories, project), "refs/pins/", "a pin is hidden")
	require.ErrorIs(t, repositories.Pin(t.Context(), project, uuid.Must(uuid.NewV7()), strings.Repeat("e", 40)), model.ErrCommitNotFound,
		"git confirms the commit is not there")
	tree := gitOutput(t, repositories.Path(project), "rev-parse", commit+"^{tree}")
	treePin := uuid.Must(uuid.NewV7())
	require.ErrorIs(t, repositories.Pin(t.Context(), project, treePin, tree), model.ErrCommitNotFound, "a tree is no commit")
	require.Empty(t, gitOutput(t, repositories.Path(project), "for-each-ref", "refs/pins/"+treePin.String()))

	objects := filepath.Join(repositories.Path(project), "objects")
	require.NoError(t, os.Chmod(objects, 0o000))
	err := repositories.Pin(t.Context(), project, uuid.Must(uuid.NewV7()), commit)
	require.NoError(t, os.Chmod(objects, 0o750)) //nolint:gosec // G302: the repository's own directory
	require.Error(t, err)
	require.NotErrorIs(t, err, model.ErrCommitNotFound, "a repository git cannot read is the infrastructure's failure, not a missing commit")

	// The loose commit's prefix directory cannot be searched: git says "not there", the object
	// store says otherwise.
	loose := uuid.Must(uuid.NewV7())
	caller.write("main.go", "package main // loose\n")
	looseCommit := caller.snapshot()
	caller.git("push", "--quiet", repositories.Path(project), looseCommit+":refs/other/second")
	prefix := filepath.Join(objects, looseCommit[:2])
	require.FileExists(t, filepath.Join(prefix, looseCommit[2:]), "a small push to a path lands loose")
	require.NoError(t, os.Chmod(prefix, 0o600))
	err = repositories.Pin(t.Context(), project, loose, looseCommit)
	require.NoError(t, os.Chmod(prefix, 0o750)) //nolint:gosec // G302: the repository's own directory
	require.Error(t, err)
	require.NotErrorIs(t, err, model.ErrCommitNotFound, "an unsearchable object directory is no proof of absence")

	// The commit is packed, and its pack's index cannot be read.
	packed := uuid.Must(uuid.NewV7())
	gitOutput(t, repositories.Path(project), "repack", "-a", "-d", "-q")
	require.NoFileExists(t, filepath.Join(prefix, looseCommit[2:]), "the commit is packed now")
	indexes, err := filepath.Glob(filepath.Join(objects, "pack", "*.idx"))
	require.NoError(t, err)
	require.NotEmpty(t, indexes)
	for _, index := range indexes {
		require.NoError(t, os.Chmod(index, 0o000))
	}
	err = repositories.Pin(t.Context(), project, packed, looseCommit)
	for _, index := range indexes {
		require.NoError(t, os.Chmod(index, 0o400))
	}
	require.Error(t, err)
	require.NotErrorIs(t, err, model.ErrCommitNotFound, "an unreadable pack index is no proof of absence")

	runs, err := repositories.RunRefs(t.Context(), project)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{run}, runs)
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, runs))
	require.Empty(t, gitOutput(t, repositories.Path(project), "for-each-ref", "refs/pins/"))
}

func TestAConsolidationMergesThePacksAndPrunesNothing(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	var unreferenced string
	for index := range 40 {
		object := gitInput(t, path, "blob "+strings.Repeat("x", index+1), "hash-object", "-w", "--stdin")
		gitInput(t, path, object+"\n", "pack-objects", "-q", filepath.Join(path, "objects", "pack", "pack"))
		unreferenced = object
	}
	packs, err := repositories.PackCount(project)
	require.NoError(t, err)
	require.GreaterOrEqual(t, packs, 40)

	require.NoError(t, repositories.Consolidate(t.Context(), project))

	packs, err = repositories.PackCount(project)
	require.NoError(t, err)
	require.Less(t, packs, 10, "a geometric progression of packs is left")
	gitOutput(t, path, "cat-file", "-e", unreferenced) // nothing is pruned, not even what no ref reaches
}

func gitInput(t *testing.T, repository, input string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", repository}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	command.Stdin = strings.NewReader(input)
	output, err := command.Output()
	require.NoError(t, err)
	return strings.TrimSpace(string(output))
}

// pidGit is git, except that repack starts a child that holds every descriptor repack got and
// never ends, and writes repack's process id, the id of its group, to started.
func pidGit(t *testing.T, started string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\nfor argument; do\n    if [ \"$argument\" = repack ]; then\n        sleep 600 &\n        echo $$ > " + started + "\n        wait\n        exit 1\n    fi\ndone\nexec git \"$@\"\n"
	writeExecutable(t, program, script)
	return program
}

// TestHelperServerThatConsolidates is the server of TestAConsolidationOutlivingItsServerKeepsTheLock,
// in a process of its own that the test kills: it consolidates with pidGit until it dies.
func TestHelperServerThatConsolidates(t *testing.T) {
	data, program, project := os.Getenv("HELPER_DATA"), os.Getenv("HELPER_GIT"), os.Getenv("HELPER_PROJECT")
	if data == "" {
		t.Skip("the helper of TestAConsolidationOutlivingItsServerKeepsTheLock")
	}
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: data, MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	_ = repositories.Consolidate(t.Context(), uuid.MustParse(project)) // it never returns: the test kills this process
}

func TestAConsolidationOutlivingItsServerKeepsTheLock(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	started := fifo(t, "started")
	server := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHelperServerThatConsolidates$") //nolint:gosec // G204: this test binary
	server.Env = append(os.Environ(), "HELPER_DATA="+data, "HELPER_GIT="+pidGit(t, started), "HELPER_PROJECT="+project.String())
	require.NoError(t, server.Start())
	pipe, err := os.Open(started) //nolint:gosec // G304: the test's own pipe
	require.NoError(t, err)
	written, err := io.ReadAll(pipe)
	require.NoError(t, errors.Join(err, pipe.Close()))
	group, err := strconv.Atoi(strings.TrimSpace(string(written)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Kill(-group, syscall.SIGKILL) })

	// The server dies; its repack and the child of that repack live on.
	require.NoError(t, server.Process.Kill())
	_ = server.Wait() // killed: its exit is the test's doing
	require.ErrorIs(t, repositories.Consolidate(t.Context(), project), model.ErrConflict, "the surviving group holds the lock")

	require.NoError(t, syscall.Kill(-group, syscall.SIGKILL))
	lock, err := os.OpenFile(filepath.Join(repositories.Path(project), "builder-consolidation.lock"), os.O_RDWR, 0)
	require.NoError(t, err)
	// A blocking lock waits for the group's last process to end, an event, not a poll.
	require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_EX))
	require.NoError(t, errors.Join(syscall.Flock(int(lock.Fd()), syscall.LOCK_UN), lock.Close()))
	require.NoError(t, repositories.Consolidate(t.Context(), project), "free once the group has ended")
}

// A packed-refs.lock that a killed git left fails every deletion of a ref in its repository,
// though nothing writes packed-refs; once it is removed, deletions pass again (B75).
func TestAStalePackedRefsLockFailsEveryDeletionUntilItIsRemoved(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	commit := caller.snapshot()
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/other/loose")
	run := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Pin(t.Context(), project, run, commit))
	lock := filepath.Join(repositories.Path(project), "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))
	stale := time.Now().Add(-2 * time.Hour)
	require.NoError(t, os.Chtimes(lock, stale, stale))

	require.Error(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{run}), "git waits for the lock and fails")
	require.Equal(t, commit, gitOutput(t, repositories.Path(project), "rev-parse", "refs/pins/"+run.String()))

	age, removed, err := repositories.RemoveStalePackedRefsLock(project, time.Hour, time.Now())
	require.NoError(t, err)
	require.True(t, removed)
	require.InDelta(t, (2 * time.Hour).Seconds(), age.Seconds(), 60)
	require.NoFileExists(t, lock)
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{run}))
	require.Empty(t, gitOutput(t, repositories.Path(project), "for-each-ref", "refs/pins/"))
}

// A packed-refs.lock younger than the bound may be a live transaction's and stays; no lock is no
// error; a link of that name goes itself, its target stays; no other lock is touched.
func TestOnlyAStalePackedRefsLockAtTheRootGoes(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)

	_, removed, err := repositories.RemoveStalePackedRefsLock(project, time.Hour, time.Now())
	require.NoError(t, err)
	require.False(t, removed, "no lock")

	lock := filepath.Join(path, "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))
	age, removed, err := repositories.RemoveStalePackedRefsLock(project, time.Hour, time.Now())
	require.NoError(t, err)
	require.False(t, removed, "a fresh lock stays")
	require.Less(t, age, time.Hour)
	require.FileExists(t, lock)
	require.NoError(t, os.Remove(lock))

	other := filepath.Join(path, "HEAD.lock")
	nested := filepath.Join(path, "refs", "packed-refs.lock")
	target := filepath.Join(t.TempDir(), "target")
	for _, file := range []string{other, nested, target} {
		require.NoError(t, os.WriteFile(file, nil, 0o600))
		require.NoError(t, os.Chtimes(file, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour)))
	}
	require.NoError(t, os.Symlink(target, lock))
	_, removed, err = repositories.RemoveStalePackedRefsLock(project, 0, time.Now())
	require.NoError(t, err)
	require.True(t, removed)
	_, err = os.Lstat(lock)
	require.ErrorIs(t, err, fs.ErrNotExist, "the link went")
	require.FileExists(t, target, "its target stays")
	require.FileExists(t, other, "another lock stays")
	require.FileExists(t, nested, "a lock of that name below the root stays")
}
