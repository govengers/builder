package git_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/testprocess"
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
	testprocess.WriteExecutable(t, hook, wrapper)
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
	testprocess.WriteExecutable(t, program, script)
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
	testprocess.WriteExecutable(t, program, script)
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

// killedTransaction starts git update-ref --stdin on the repository with commands, waits until
// git prepared the transaction (it holds its locks then), and kills it with SIGKILL, as the end of
// a call's context or of its server does: its locks stay behind.
func killedTransaction(t *testing.T, repository, commands string) {
	t.Helper()
	endedTransaction(t, repository, commands, syscall.SIGKILL)
}

// endedTransaction starts git update-ref --stdin on the repository with commands, waits until git
// prepared the transaction (it holds its locks then), and ends it with signal.
func endedTransaction(t *testing.T, repository, commands string, signal syscall.Signal) {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", "-C", repository, "update-ref", "--stdin")
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "LANG=C")
	input, err := command.StdinPipe()
	require.NoError(t, err)
	output, err := command.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	_, err = io.WriteString(input, "start\n"+commands+"prepare\n")
	require.NoError(t, err)
	lines := bufio.NewScanner(output)
	for lines.Scan() && lines.Text() != "prepare: ok" {
	}
	require.Equal(t, "prepare: ok", lines.Text(), "git prepared the transaction")
	require.NoError(t, command.Process.Signal(signal))
	_ = command.Wait() // ended: the test's doing
}

// lockFiles answers the lock files below the repository's refs/ and its packed-refs.lock.
func lockFiles(t *testing.T, repository string) []string {
	t.Helper()
	var locks []string
	require.NoError(t, filepath.WalkDir(repository, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasSuffix(path, ".lock") && !strings.HasPrefix(entry.Name(), "builder-") {
			relative, _ := filepath.Rel(repository, path)
			locks = append(locks, relative)
		}
		return err
	}))
	return locks
}

// pinnedRepository is a repository with the commit pinned for each run.
func pinnedRepository(t *testing.T, runs ...uuid.UUID) (*git.Repositories, uuid.UUID, string) {
	t.Helper()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	commit := caller.snapshot()
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/other/loose")
	for _, run := range runs {
		require.NoError(t, repositories.Pin(t.Context(), project, run, commit))
	}
	return repositories, project, commit
}

// A deletion killed after its prepare leaves packed-refs.lock and the lock of every ref it named,
// which fail every later deletion of those refs. A ref write of the server that fails on them
// removes every stale ref lock under the repository's refs lock and tries once more, and passes
// (B75).
func TestADeletionAfterAKilledOneRemovesItsLocksAndTriesOnceMore(t *testing.T) {
	t.Parallel()
	runs := []uuid.UUID{uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())}
	repositories, project, _ := pinnedRepository(t, runs...)
	path := repositories.Path(project)
	killedTransaction(t, path, "delete refs/pins/"+runs[0].String()+"\ndelete refs/pins/"+runs[1].String()+"\n")
	require.ElementsMatch(t, []string{"packed-refs.lock", "refs/pins/" + runs[0].String() + ".lock", "refs/pins/" + runs[1].String() + ".lock"}, lockFiles(t, path),
		"what a killed deletion leaves")

	plain := exec.CommandContext(t.Context(), "git", "-C", path, "update-ref", "-d", "refs/pins/"+runs[1].String())
	plain.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "LANG=C")
	output, err := plain.CombinedOutput()
	require.Error(t, err, "git fails on the locks: %s", output)

	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, runs), "the write removed the stale locks and tried once more")
	require.Empty(t, lockFiles(t, path))
	require.Empty(t, gitOutput(t, path, "for-each-ref", "refs/pins/"))
}

// A creation killed after its prepare leaves the lock of its ref alone, no packed-refs.lock; the
// next write of that ref fails with git's "File exists", which recovers it as well (B75).
func TestAWriteOfARefAKilledTransactionLockedRecovers(t *testing.T) {
	t.Parallel()
	repositories, project, commit := pinnedRepository(t)
	path := repositories.Path(project)
	run := uuid.Must(uuid.NewV7())
	killedTransaction(t, path, "create refs/pins/"+run.String()+" "+commit+"\n")
	require.Equal(t, []string{"refs/pins/" + run.String() + ".lock"}, lockFiles(t, path), "what a killed creation leaves")

	require.NoError(t, repositories.Pin(t.Context(), project, run, commit))
	require.Empty(t, lockFiles(t, path))
	require.Equal(t, commit, gitOutput(t, path, "rev-parse", "refs/pins/"+run.String()))
}

// Only the stale ref locks go: packed-refs.lock at the root and every *.lock below refs/, each a
// link itself (a dangling one too), never its target, never through a linked directory; no lock
// is no error; no other lock is touched.
func TestOnlyTheRefLocksGo(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)

	removed, err := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	require.NoError(t, err)
	require.Zero(t, removed.Files, "no lock")

	outside := t.TempDir()
	target, linkedLock := filepath.Join(outside, "target"), filepath.Join(outside, "a.lock")
	other := filepath.Join(path, "HEAD.lock")
	for _, file := range []string{target, linkedLock, other} {
		require.NoError(t, os.WriteFile(file, nil, 0o600))
	}
	require.NoError(t, os.Symlink(filepath.Join(outside, "gone"), filepath.Join(path, "packed-refs.lock")))
	require.NoError(t, os.MkdirAll(filepath.Join(path, "refs", "pins"), 0o750))
	require.NoError(t, os.Symlink(target, filepath.Join(path, "refs", "pins", "linked.lock")))
	require.NoError(t, os.WriteFile(filepath.Join(path, "refs", "pins", "plain.lock"), nil, 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(path, "refs", "elsewhere")))

	removed, err = repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	require.NoError(t, err)
	require.Equal(t, 3, removed.Files, "the dangling link at the root, the link and the file below refs/")
	require.Empty(t, lockFiles(t, filepath.Join(path, "refs")))
	_, err = os.Lstat(filepath.Join(path, "packed-refs.lock"))
	require.ErrorIs(t, err, fs.ErrNotExist, "a dangling link of that name goes")
	require.FileExists(t, target, "a link's target stays")
	require.FileExists(t, linkedLock, "a linked directory is not entered")
	require.FileExists(t, other, "another lock stays")
}

// A link in place of refs/ is refused: nothing it points at is touched, and it is reported.
func TestALinkInPlaceOfRefsIsNeverWalked(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	elsewhere := filepath.Join(path, "not-refs")
	require.NoError(t, os.MkdirAll(elsewhere, 0o750))
	unrelated := filepath.Join(elsewhere, "unrelated.lock")
	require.NoError(t, os.WriteFile(unrelated, nil, 0o600))
	require.NoError(t, os.RemoveAll(filepath.Join(path, "refs")))
	require.NoError(t, os.Symlink("not-refs", filepath.Join(path, "refs")))
	require.NoError(t, os.WriteFile(filepath.Join(path, "packed-refs.lock"), nil, 0o600))

	removed, err := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "refs is no directory")
	require.FileExists(t, unrelated, "the link's target is never walked")
	require.Equal(t, 1, removed.Files, "packed-refs.lock went all the same")
}

// A lock that cannot be removed is an error; the others go all the same.
func TestARefLockThatCannotBeRemovedIsAnError(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	stuck := filepath.Join(path, "refs", "stuck")
	require.NoError(t, os.MkdirAll(stuck, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(stuck, "a.lock"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(path, "packed-refs.lock"), nil, 0o600))
	require.NoError(t, os.Chmod(stuck, 0o500))       //nolint:gosec // G302: a directory the test locks down
	t.Cleanup(func() { _ = os.Chmod(stuck, 0o750) }) //nolint:gosec // G302: given back for the cleanup

	removed, err := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	require.Error(t, err)
	require.Contains(t, err.Error(), "a.lock")
	require.Equal(t, 1, removed.Files, "packed-refs.lock went all the same")
	require.NoFileExists(t, filepath.Join(path, "packed-refs.lock"))
}

// orphanGit is git, except that update-ref and receive-pack leave a child behind that holds every
// descriptor they got and outlives them, as a git that outlived its server would; its id goes to
// pids, and the test kills it.
func orphanGit(t *testing.T) (string, string) {
	t.Helper()
	directory := t.TempDir()
	program, pids := filepath.Join(directory, "git"), filepath.Join(directory, "pids")
	script := "#!/bin/sh\nfor argument; do\n    case \"$argument\" in\n    update-ref|receive-pack|--add)\n        sleep 600 </dev/null >/dev/null 2>&1 &\n        echo \"$! $*\" >> " + pids + "\n        break\n        ;;\n    esac\ndone\nexec git \"$@\"\n"
	testprocess.WriteExecutable(t, program, script)
	t.Cleanup(func() { killOrphans(pids) })
	return program, pids
}

// killOrphans kills every child orphanGit left whose git's arguments do not contain keep (none
// when keep is empty), and waits until each is gone or a zombie.
func killOrphans(pids string, keep ...string) {
	written, _ := os.ReadFile(pids) //nolint:gosec // G304: the test's own file
	for line := range strings.Lines(string(written)) {
		pid, arguments, _ := strings.Cut(strings.TrimSpace(line), " ")
		if len(keep) > 0 && strings.Contains(arguments, keep[0]) {
			continue
		}
		if number, err := strconv.Atoi(pid); err == nil {
			_ = syscall.Kill(number, syscall.SIGKILL)
			// The kill is delivered on its own time: wait until the process is gone or a zombie,
			// so its descriptors are closed.
			for deadline := time.Now().Add(5 * time.Second); !testprocess.Gone(number) && time.Now().Before(deadline); {
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
}

// A git of the server that writes refs holds the repository's refs lock shared, inherited, so a
// child that outlives the call (or its server) still holds it: the removal at the start skips the
// repository, a pass's bounded wait ends without a removal, and the lock goes once the child ended
// (B75).
func TestAGitThatOutlivesItsCallKeepsThePackedRefsLockFromItsRemoval(t *testing.T) {
	t.Parallel()
	program, pids := orphanGit(t)
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{uuid.Must(uuid.NewV7())}), "the call returned; its child lives on")
	lock := filepath.Join(repositories.Path(project), "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))

	removed, err := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	require.ErrorIs(t, err, git.ErrRefsBusy, "the start skips the repository")
	require.Zero(t, removed.Files)
	began := time.Now()
	_, err = repositories.RemoveStaleRefLocks(t.Context(), project, 300*time.Millisecond)
	require.ErrorIs(t, err, git.ErrRefsBusy, "a pass's bounded wait ends without a removal")
	require.Less(t, time.Since(began), 5*time.Second, "at its bound")
	require.FileExists(t, lock)

	killOrphans(pids)
	removed, err = repositories.RemoveStaleRefLocks(t.Context(), project, 10*time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, removed.Files, "once the child ended")
	require.NoFileExists(t, lock)
}

// Every entry point of the server that writes a repository's refs runs its git under the refs
// lock and hands it on: a child of that git that outlives the call keeps the removal of stale ref
// locks out, until it ended (B75). receive-pack is reached by a push over HTTP.
func TestEveryRefWriterHandsTheRefsLockToItsGit(t *testing.T) {
	t.Parallel()
	program, pids := orphanGit(t)
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20, MaximumBaseRefs: 1,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	server := runsServer(t, repositories, project)
	caller := newCheckout(t)
	snapshots := map[uuid.UUID]model.Snapshot{}

	// inherits runs the entry point (its own error does not matter: its git ran) and requires
	// that its git's child holds the refs lock, then ends that child.
	// keep names the one git of the call that is checked: the children of its other gits end first.
	inherits := func(name string, call func() error, keep ...string) {
		t.Helper()
		before := orphans(pids)
		_ = call()
		require.Greater(t, orphans(pids), before, "%s ran a ref-writing git", name)
		if len(keep) > 0 {
			killOrphans(pids, keep...)
		}
		_, err := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
		require.ErrorIs(t, err, git.ErrRefsBusy, "%s handed the refs lock to its git", name)
		killOrphans(pids)
		_, err = repositories.RemoveStaleRefLocks(t.Context(), project, 10*time.Second)
		require.NoError(t, err, "free again once %s's child ended", name)
	}
	push := func(content string) uuid.UUID {
		caller.write("file", content)
		tree := caller.tree()
		run := uuid.Must(uuid.NewV7())
		snapshots[run] = model.Snapshot{Commit: caller.commit(tree), Tree: tree}
		inherits("Receive", func() error {
			output, err := caller.push(server.URL+"/git/"+run.String()+".git", snapshots[run].Commit+":refs/runs/"+run.String())
			require.NoError(t, err, output)
			return nil
		})
		return run
	}
	first := push("one")
	inherits("Accept", func() error { return repositories.Accept(t.Context(), project, first, snapshots[first], true) })
	second := push("two")
	inherits("Accept", func() error { return repositories.Accept(t.Context(), project, second, snapshots[second], true) })
	inherits("RetireBases", func() error { return repositories.RetireBases(t.Context(), project, noOpenRuns) })
	inherits("ExpireRetired", func() error {
		_, err := repositories.ExpireRetired(t.Context(), project, time.Now().Add(time.Minute))
		return err
	})
	pinned := uuid.Must(uuid.NewV7())
	inherits("Pin", func() error { return repositories.Pin(t.Context(), project, pinned, snapshots[first].Commit) })
	inherits("Unpin", func() error { return repositories.Unpin(t.Context(), project, pinned) })
	inherits("Pin of a tree, its deletion", func() error {
		return repositories.Pin(t.Context(), project, uuid.Must(uuid.NewV7()), snapshots[first].Tree)
	}, "update-ref -d")
	inherits("Discard", func() error { return repositories.Discard(t.Context(), project, second) })
	inherits("DeleteRunRefs", func() error { return repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{first}) })
	inherits("MarkMirror, its configuration", func() error {
		_, err := repositories.MarkMirror(t.Context(), project, 1)
		return err
	}, "config --add")
	inherits("ResetMirror", func() error { return repositories.ResetMirror(t.Context(), project, 1) })
	inherits("PublishMirror", func() error {
		return repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "main", New: snapshots[first].Commit}})
	})
}

// A git killed while it wrote the repository's configuration leaves config.lock: the mirror's
// marking removes it and writes (B75).
func TestAMirrorIsMarkedPastTheConfigLockOfAKilledGit(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	lock := filepath.Join(repositories.Path(project), "config.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))

	_, err := repositories.MarkMirror(t.Context(), project, 1)

	require.NoError(t, err)
	require.NoFileExists(t, lock)
	require.Equal(t, "refs/origin/", gitOutput(t, repositories.Path(project), "config", "--get-all", "transfer.hideRefs"))
}

// orphans counts the children orphanGit left so far.
func orphans(pids string) int {
	written, _ := os.ReadFile(pids) //nolint:gosec // G304: the test's own file
	return strings.Count(string(written), "\n")
}

// A git that would write a project repository's refs without its refs lock is refused, never
// run, whatever its spelling (every known ref writer, -C and --git-dir in its arguments, a path
// through a link), and so is one with limits beside it (limit-exec would drop the lock's
// descriptor); a reader, receive-pack's advertisement, a git outside the project repositories and
// a writer under its lock run (B75).
func TestARefWriterWithoutItsRefsLockIsRefused(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	commit := caller.snapshot()
	caller.git("push", "--quiet", path, commit+":refs/seed/main")
	linked := filepath.Join(t.TempDir(), "linked.git")
	require.NoError(t, os.Symlink(path, linked))
	other := t.TempDir()
	gitOutput(t, other, "init", "--quiet", "--bare")

	for name, call := range map[string]struct {
		call      git.TestCall
		arguments []string
		refusal   error
	}{
		"update-ref":                 {git.TestCall{Directory: path}, []string{"update-ref", "refs/other/a", commit}, git.ErrUnfencedRefWriter},
		"receive-pack":               {git.TestCall{Stdin: strings.NewReader("")}, []string{"receive-pack", "--stateless-rpc", path}, git.ErrUnfencedRefWriter},
		"fetch":                      {git.TestCall{Directory: path}, []string{"fetch", other, "+refs/heads/*:refs/fetched/*"}, git.ErrUnfencedRefWriter},
		"branch":                     {git.TestCall{Directory: path}, []string{"branch", "made", commit}, git.ErrUnfencedRefWriter},
		"tag":                        {git.TestCall{Directory: path}, []string{"tag", "made", commit}, git.ErrUnfencedRefWriter},
		"symbolic-ref":               {git.TestCall{Directory: path}, []string{"symbolic-ref", "refs/other/link", "refs/other/a"}, git.ErrUnfencedRefWriter},
		"pack-refs":                  {git.TestCall{Directory: path}, []string{"pack-refs", "--all"}, git.ErrUnfencedRefWriter},
		"gc":                         {git.TestCall{Directory: path}, []string{"gc"}, git.ErrUnfencedRefWriter},
		"reflog":                     {git.TestCall{Directory: path}, []string{"reflog", "expire", "--all"}, git.ErrUnfencedRefWriter},
		"maintenance":                {git.TestCall{Directory: path}, []string{"maintenance", "run"}, git.ErrUnfencedRefWriter},
		"notes":                      {git.TestCall{Directory: path}, []string{"notes", "add", "-m", "x", commit}, git.ErrUnfencedRefWriter},
		"replace":                    {git.TestCall{Directory: path}, []string{"replace", commit, commit}, git.ErrUnfencedRefWriter},
		"push into a project":        {git.TestCall{Directory: other}, []string{"push", "--quiet", path, "refs/heads/x:refs/pushed/x"}, git.ErrUnfencedRefWriter},
		"through a link":             {git.TestCall{Directory: linked}, []string{"update-ref", "refs/other/a", commit}, git.ErrUnfencedRefWriter},
		"under its lock with limits": {git.TestCall{Directory: path, Refs: path, Limited: true}, []string{"update-ref", "refs/other/a", commit}, git.ErrUnfencedRefWriter},
		"under its lock in a group":  {git.TestCall{Directory: path, Refs: path, OwnGroup: true}, []string{"update-ref", "refs/other/a", commit}, git.ErrUnfencedRefWriter},
		"--git-dir= first":           {git.TestCall{}, []string{"--git-dir=" + path, "update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
		"--git-dir first":            {git.TestCall{}, []string{"--git-dir", path, "branch", "made", commit}, git.ErrHiddenTarget},
		"-C first":                   {git.TestCall{}, []string{"-C", path, "tag", "made", commit}, git.ErrHiddenTarget},
		"-c first":                   {git.TestCall{Directory: path}, []string{"-c", "core.logAllRefUpdates=false", "update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
		"--namespace first":          {git.TestCall{Directory: path}, []string{"--namespace", "n", "update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
		"--work-tree first":          {git.TestCall{Directory: path}, []string{"--work-tree", ".", "update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
		"--exec-path first":          {git.TestCall{Directory: path}, []string{"--exec-path", "update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
		"--config-env first":         {git.TestCall{Directory: path}, []string{"--config-env", "core.x=HOME", "update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
		"an alias":                   {git.TestCall{Directory: path, Configuration: []string{"alias.look=update-ref"}}, []string{"look", "refs/other/a", commit}, git.ErrHiddenTarget},
		"GIT_DIR":                    {git.TestCall{Directory: other, Environment: []string{"GIT_DIR=" + path}}, []string{"update-ref", "refs/other/a", commit}, git.ErrHiddenTarget},
	} {
		_, err := repositories.GitCall(t.Context(), call.call, call.arguments...)
		require.ErrorIs(t, err, call.refusal, name)
		if errors.Is(call.refusal, git.ErrUnfencedRefWriter) {
			subcommand := call.arguments[0]
			require.Contains(t, err.Error(), ": "+subcommand+" ", "%s: the refusal names the subcommand", name)
		}
	}
	require.Equal(t, "refs/seed/main", gitOutput(t, path, "for-each-ref", "--format=%(refname)"), "nothing ran")
	require.NoFileExists(t, filepath.Join(path, "packed-refs"))

	_, err := repositories.GitCall(t.Context(), git.TestCall{Directory: path}, "for-each-ref")
	require.NoError(t, err, "a reader")
	_, err = repositories.GitCall(t.Context(), git.TestCall{}, "receive-pack", "--stateless-rpc", "--advertise-refs", path)
	require.NoError(t, err, "the advertisement")
	_, err = repositories.GitCall(t.Context(), git.TestCall{Directory: other}, "update-ref", "refs/heads/x", commit)
	require.Error(t, err, "git's own failure (the object is not there), not a refusal")
	require.NotErrorIs(t, err, git.ErrUnfencedRefWriter, "a repository outside the project repositories")
	_, err = repositories.GitCall(t.Context(), git.TestCall{Directory: path, Refs: path}, "update-ref", "refs/other/a", commit)
	require.NoError(t, err, "under its lock")
}

// A ref write whose input cannot be read again is not run again: the stale locks it failed on
// stay for a write that can, or for the pass (B75).
func TestAWriteWhoseInputCannotBeReadAgainIsNotRunAgain(t *testing.T) {
	t.Parallel()
	run := uuid.Must(uuid.NewV7())
	repositories, project, _ := pinnedRepository(t, run)
	path := repositories.Path(project)
	killedTransaction(t, path, "delete refs/pins/"+run.String()+"\n")
	once := io.MultiReader(strings.NewReader("delete refs/pins/" + run.String() + "\n"))
	_, err := repositories.GitCall(t.Context(), git.TestCall{Directory: path, Refs: path, Stdin: once}, "update-ref", "--stdin")
	require.Error(t, err)
	require.NotEmpty(t, lockFiles(t, path), "nothing removed: the write was not run again")
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{run}), "a write that can recovers")
}

// A write that fails for a reason of its own beside another writer's live packed-refs.lock is no
// lock failure: it answers at once, without waiting for the refs lock (B75).
func TestAFailureOfItsOwnBesideALivePackedRefsLockAnswersAtOnce(t *testing.T) {
	t.Parallel()
	program, _ := orphanGit(t)
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{uuid.Must(uuid.NewV7())}), "a live writer holds the refs lock")
	require.NoError(t, os.WriteFile(filepath.Join(repositories.Path(project), "packed-refs.lock"), nil, 0o600))

	began := time.Now()
	require.ErrorIs(t, repositories.Pin(t.Context(), project, uuid.Must(uuid.NewV7()), strings.Repeat("e", 40)), model.ErrCommitNotFound)
	require.Less(t, time.Since(began), 5*time.Second, "no wait for the refs lock")
}

// A push recovers only a run's ref that a stale lock keeps out: the ref missing and its lock there
// recovers, before receive-pack for a lock a dead server left (the push passes) and after it for one
// left meanwhile (the client's next push passes); the ref there beside its lock, or the ref missing
// without its lock (a refusal of the hook), removes nothing, though another stale lock is there
// (B75).
func TestAPushRecoversOnlyARefAStaleLockKeptOut(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	caller := newCheckout(t)
	// push pushes a commit of content to ref (forced with a leading +) as the run's push, and
	// answers once the server's side of it ended: a server of its own per push, closed after it,
	// waits for its handler.
	push := func(run uuid.UUID, ref, content string) error {
		server := runsServer(t, repositories, project)
		caller.write("main.go", content)
		destination, forced := strings.CutPrefix(ref, "+")
		refspec := caller.snapshot() + ":" + destination
		if forced {
			refspec = "+" + refspec
		}
		_, err := caller.push(server.URL+"/git/"+run.String()+".git", refspec)
		server.Close()
		return err
	}
	runs := filepath.Join(path, "refs", "runs")
	require.NoError(t, os.MkdirAll(runs, 0o750))

	kept := uuid.Must(uuid.NewV7())
	keptLock := filepath.Join(runs, kept.String()+".lock")
	require.NoError(t, os.WriteFile(keptLock, nil, 0o600))
	require.NoError(t, push(kept, "refs/runs/"+kept.String(), "package one\n"), "the stale lock goes before the push")
	require.NoFileExists(t, keptLock, "recovered")

	other := filepath.Join(path, "refs", "pins", "other.lock")
	require.NoError(t, os.MkdirAll(filepath.Dir(other), 0o750))
	require.NoError(t, os.WriteFile(other, nil, 0o600))
	require.NoError(t, os.WriteFile(keptLock, nil, 0o600))
	require.Error(t, push(kept, "+refs/runs/"+kept.String(), "package two\n"), "the ref is there already: the hook refuses a forced push")
	require.FileExists(t, keptLock, "the ref is there: nothing recovered")
	require.FileExists(t, other)
	require.NoError(t, os.Remove(keptLock))

	refused := uuid.Must(uuid.NewV7())
	require.Error(t, push(refused, "refs/runs/"+uuid.NewString(), "package three\n"), "the hook refuses another run's ref")
	require.FileExists(t, other, "the run's ref missing without its lock: nothing recovered")

	// The client goes once the answer starts: the request's context ends, the recovery runs on.
	gone := uuid.Must(uuid.NewV7())
	goneLock := filepath.Join(runs, gone.String()+".lock")
	server := hangingUpServer(t, repositories, project, gone, goneLock)
	caller.write("main.go", "package four\n")
	_, _ = caller.push(server.URL+"/git/"+gone.String()+".git", caller.snapshot()+":refs/runs/"+gone.String())
	server.Close()
	require.NoFileExists(t, goneLock, "recovered after the request's context ended")
	require.NoError(t, push(gone, "refs/runs/"+gone.String(), "package four\n"), "the next push passes")
}

// hangingUpServer serves pushes of run like runsServer, but leaves lock behind once the push's
// body is read, past the recovery before receive-pack, and ends the push's request context as soon
// as receive-pack wrote its answer, as a client that hangs up after the report does.
func hangingUpServer(t *testing.T, repositories *git.Repositories, project, run uuid.UUID, lock string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && strings.HasSuffix(request.URL.Path, "/info/refs"):
			writer.Header().Set("Content-Type", "application/x-git-receive-pack-advertisement")
			_ = repositories.Advertise(request.Context(), project, writer)
		case request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/git-receive-pack"):
			writer.Header().Set("Content-Type", "application/x-git-receive-pack-result")
			ctx, hangUp := context.WithCancel(request.Context())
			defer hangUp()
			body := &locking{reader: request.Body, lock: lock}
			_ = repositories.Receive(ctx, project, run, body, hangingUp{writer: writer, hangUp: hangUp})
			assert.NoError(t, body.err)
		default:
			http.NotFound(writer, request)
		}
	}))
}

// locking creates lock before the first byte it hands on: a lock that appears while a push runs.
type locking struct {
	reader io.Reader
	lock   string
	once   sync.Once
	err    error
}

func (l *locking) Read(data []byte) (int, error) {
	l.once.Do(func() { l.err = os.WriteFile(l.lock, nil, 0o600) })
	return l.reader.Read(data)
}

// hangingUp writes the answer and ends the request's context once the answer's last pkt-line,
// the flush "0000", went out: the client has its whole answer and goes.
type hangingUp struct {
	writer io.Writer
	hangUp context.CancelFunc
}

func (h hangingUp) Write(data []byte) (int, error) {
	written, err := h.writer.Write(data)
	if bytes.HasSuffix(data, []byte("0000")) {
		h.hangUp()
	}
	return written, err
}

// preparedTransaction starts git update-ref --stdin on the repository with commands, holding the
// repository's refs lock shared and handing it on as the server does, and waits until git
// prepared the transaction: a live writer that holds its ref locks. commit lets it commit and
// answers how it ended.
func preparedTransaction(t *testing.T, repository, commands string) (commit func() error) {
	t.Helper()
	shared, err := os.OpenFile(filepath.Join(repository, "builder-refs.lock"), os.O_RDWR|os.O_CREATE, 0o644) //nolint:gosec // G302, G304: the test's repository
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(shared.Fd()), syscall.LOCK_SH))
	command := exec.CommandContext(t.Context(), "git", "-C", repository, "update-ref", "--stdin")
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull, "LANG=C")
	command.ExtraFiles = []*os.File{shared}
	input, err := command.StdinPipe()
	require.NoError(t, err)
	output, err := command.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	require.NoError(t, shared.Close()) // git holds it now
	_, err = io.WriteString(input, "start\n"+commands+"prepare\n")
	require.NoError(t, err)
	lines := bufio.NewScanner(output)
	for lines.Scan() && lines.Text() != "prepare: ok" {
	}
	require.Equal(t, "prepare: ok", lines.Text(), "git prepared the transaction")
	return func() error {
		if _, err := io.WriteString(input, "commit\n"); err != nil {
			return err
		}
		_ = input.Close()
		for lines.Scan() {
		}
		return command.Wait()
	}
}

// Two recoveries in one unit of work add up on its wide event: attempts and files summed, the
// oldest lock's age the larger (B75).
func TestTheRecoveriesOfOneUnitOfWorkAddUpOnItsEvent(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	we := wideevent.Begin(wideevent.EmitterFunc(func(*wideevent.Event) {}), "test.recovery")
	ctx := wideevent.NewContext(t.Context(), we)
	plant := func(names ...string) {
		for _, name := range names {
			file := filepath.Join(path, filepath.FromSlash(name))
			require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
			require.NoError(t, os.WriteFile(file, nil, 0o600))
		}
	}

	plant("packed-refs.lock", "refs/pins/a.lock")
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(filepath.Join(path, "packed-refs.lock"), old, old))
	require.NoError(t, repositories.RecoverRefLocks(ctx, path))
	plant("refs/runs/b.lock")
	require.NoError(t, repositories.RecoverRefLocks(ctx, path))

	other := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), other))
	require.NoError(t, os.WriteFile(filepath.Join(repositories.Path(other), "packed-refs.lock"), nil, 0o600))
	require.NoError(t, repositories.RecoverRefLocks(ctx, repositories.Path(other)))

	fields := map[string]any{}
	for _, field := range we.Fields() {
		fields[field.Key] = field.Value
	}
	recoveries, _ := fields["git.ref_lock_recovery"].([]map[string]any)
	require.Len(t, recoveries, 2, "one entry a repository")
	require.Equal(t, filepath.Base(path), recoveries[0]["repository"])
	require.Equal(t, 2, recoveries[0]["attempts"])
	require.Equal(t, 3, recoveries[0]["files"])
	require.GreaterOrEqual(t, recoveries[0]["oldest_seconds"], 3599, "the older of the two recoveries' oldest")
	require.Equal(t, map[string]any{"repository": filepath.Base(repositories.Path(other)), "attempts": 1, "files": 1, "oldest_seconds": 0}, recoveries[1])
}

// Recoveries of two repositories that run beside each other on one unit of work, while its event
// is read as at its writing, lose nothing and share nothing that changes.
func TestRecoveriesBesideEachOtherAreCountedOnOneEvent(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	we := wideevent.Begin(wideevent.EmitterFunc(func(*wideevent.Event) {}), "test.work")
	ctx := wideevent.NewContext(t.Context(), we)
	const recoveries = 20
	var both sync.WaitGroup
	for range 2 {
		project := uuid.Must(uuid.NewV7())
		require.NoError(t, repositories.Ensure(t.Context(), project))
		both.Go(func() {
			for range recoveries {
				assert.NoError(t, repositories.RecoverRefLocks(ctx, repositories.Path(project)))
				_, err := json.Marshal(we.FieldsMap())
				assert.NoError(t, err)
			}
		})
	}
	both.Wait()

	for _, field := range we.Fields() {
		if field.Key == "git.ref_lock_recovery" {
			entries, _ := field.Value.([]map[string]any)
			require.Len(t, entries, 2)
			for _, entry := range entries {
				require.Equal(t, recoveries, entry["attempts"])
			}
			return
		}
	}
	require.Fail(t, "no recovery on the event")
}

// git ended with SIGTERM in the middle of a ref transaction removes its own lock files, where a
// kill leaves them (B75): the reason every ref writer of the server is interrupted, never killed.
func TestAnInterruptedTransactionRemovesItsOwnLocks(t *testing.T) {
	t.Parallel()
	runs := []uuid.UUID{uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())}
	repositories, project, _ := pinnedRepository(t, runs...)
	path := repositories.Path(project)
	endedTransaction(t, path, "delete refs/pins/"+runs[0].String()+"\ndelete refs/pins/"+runs[1].String()+"\n", syscall.SIGTERM)
	require.Empty(t, lockFiles(t, path), "interrupted: no lock left")
	require.Len(t, strings.Fields(gitOutput(t, path, "for-each-ref", "refs/pins/")), 6, "nothing committed")
}

// stallingGit is git, except that update-ref and receive-pack hold packed-refs.lock in the
// repository they write, as a transaction does, until they are asked to end: SIGTERM removes the
// lock, a kill leaves it.
func stallingGit(t *testing.T) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "git")
	testprocess.WriteExecutable(t, program, `#!/bin/sh
directory=""; previous=""; writer=""; last=""
for argument in "$@"; do
	[ "$previous" = "-C" ] && directory="$argument"
	case "$argument" in update-ref) writer=1 ;; receive-pack) writer=1; receiving=1 ;; esac
	previous="$argument"; last="$argument"
done
[ -n "$receiving" ] && directory="$last"
if [ -n "$writer" ]; then
	trap 'rm -f "$directory/packed-refs.lock"; exit 143' TERM
	touch "$directory/packed-refs.lock"
	while :; do sleep 0.05; done
fi
exec git "$@"
`)
	return program
}

// Every ref writer of the server is interrupted when its context ends, never killed: its git
// removes its own lock files (B75).
func TestEveryRefWriterIsInterruptedNotKilled(t *testing.T) {
	t.Parallel()
	run := uuid.Must(uuid.NewV7())
	repositories, project, commit := pinnedRepository(t, run)
	path := repositories.Path(project)
	gitOutput(t, path, "update-ref", "refs/runs/"+run.String(), commit)
	stalling, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: stallingGit(t), DataDirectory: filepath.Dir(filepath.Dir(path)), MaximumPackBytes: 64 << 20, MaximumBaseRefs: 1,
	})
	require.NoError(t, err)
	// Two bases against a maximum of one, and a base retired long ago: a retirement and an expiry
	// each have a ref to write.
	for range 2 {
		gitOutput(t, path, "update-ref", "refs/bases/"+uuid.Must(uuid.NewV7()).String(), commit)
	}
	gitOutput(t, path, "update-ref", "refs/retired/1000000000/"+uuid.Must(uuid.NewV7()).String(), commit)
	for name, call := range map[string]func(ctx context.Context) error{
		"RetireBases": func(ctx context.Context) error { return stalling.RetireBases(ctx, project, noOpenRuns) },
		"ExpireRetired": func(ctx context.Context) error {
			_, err := stalling.ExpireRetired(ctx, project, time.Now())
			return err
		},
		"Receive": func(ctx context.Context) error {
			return stalling.Receive(ctx, project, run, strings.NewReader(""), io.Discard)
		},
		"Accept": func(ctx context.Context) error {
			return stalling.Accept(ctx, project, run, model.Snapshot{Commit: commit}, false)
		},
		"Pin":           func(ctx context.Context) error { return stalling.Pin(ctx, project, uuid.Must(uuid.NewV7()), commit) },
		"Unpin":         func(ctx context.Context) error { return stalling.Unpin(ctx, project, run) },
		"Discard":       func(ctx context.Context) error { return stalling.Discard(ctx, project, run) },
		"DeleteRunRefs": func(ctx context.Context) error { return stalling.DeleteRunRefs(ctx, project, []uuid.UUID{run}) },
		"ResetMirror":   func(ctx context.Context) error { return stalling.ResetMirror(ctx, project, 2) },
		"PublishMirror": func(ctx context.Context) error {
			return stalling.PublishMirror(ctx, project, 1, []git.MirrorRefUpdate{{Branch: "main", New: commit}})
		},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		require.Error(t, call(ctx), name)
		cancel()
		require.NoFileExists(t, filepath.Join(path, "packed-refs.lock"), "%s: interrupted, never killed mid-transaction", name)
	}
}

// stubbornGit is git, except that update-ref ignores SIGTERM and holds packed-refs.lock until it
// is killed; once it does both, it writes its process id to pid.
func stubbornGit(t *testing.T, pid string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "git")
	testprocess.WriteExecutable(t, program, `#!/bin/sh
directory=""; previous=""; writer=""
for argument in "$@"; do
	[ "$previous" = "-C" ] && directory="$argument"
	[ "$argument" = "update-ref" ] && writer=1
	previous="$argument"
done
if [ -n "$writer" ]; then
	trap '' TERM
	touch "$directory/packed-refs.lock"
	echo $$ > `+pid+`.new && mv `+pid+`.new `+pid+`
	while :; do sleep 0.05; done
fi
exec git "$@"
`)
	return program
}

// A ref writer that does not end on SIGTERM is killed once the wait for it ran out (os/exec's
// WaitDelay, 5 s): the call returns, the git is gone, and its lock stays for the recovery (B75).
func TestARefWriterThatIgnoresTheInterruptIsKilledAfterItsWait(t *testing.T) {
	t.Parallel()
	run := uuid.Must(uuid.NewV7())
	repositories, project, _ := pinnedRepository(t, run)
	path := repositories.Path(project)
	pidFile := filepath.Join(t.TempDir(), "pid")
	stubborn, err := git.New(&git.Options{Runner: process.Exec{}, Program: stubbornGit(t, pidFile), DataDirectory: filepath.Dir(filepath.Dir(path)), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	t.Cleanup(func() { // a git that was never killed goes with the test
		if written, err := os.ReadFile(pidFile); err == nil { //nolint:gosec // G304: the test's own file
			if pid, err := strconv.Atoi(strings.TrimSpace(string(written))); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	ended := make(chan error, 1)
	go func() { ended <- stubborn.DeleteRunRefs(ctx, project, []uuid.UUID{run}) }()
	// The context ends once git ignores SIGTERM: an interrupt before its trap would end it at once.
	require.Eventually(t, func() bool {
		_, err := os.Stat(pidFile)
		return err == nil
	}, 30*time.Second, 10*time.Millisecond, "the git started and ignores SIGTERM")
	began := time.Now()
	cancel()
	select {
	case err := <-ended:
		require.Error(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("the git that ignored the interrupt was never killed")
	}
	took := time.Since(began)

	require.GreaterOrEqual(t, took, 4*time.Second, "interrupted first, and given its wait")
	written, err := os.ReadFile(pidFile) //nolint:gosec // G304: the test's own file
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(written)))
	require.NoError(t, err)
	require.ErrorIs(t, syscall.Kill(pid, 0), syscall.ESRCH, "the git is gone")
	require.FileExists(t, filepath.Join(path, "packed-refs.lock"), "a killed git leaves its lock, for the recovery")
}
