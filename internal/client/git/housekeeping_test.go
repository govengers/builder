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

func TestAPushThatLeansOnABaseRetiredAndCollectedMeanwhileLandsWhole(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 64 << 20, MaximumWorkspaceBytes: 64 << 20,
		MaximumWorkspaceFiles: 10000, MaximumBaseRefs: 1,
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
	require.NoError(t, repositories.Accept(t.Context(), project, first, model.Snapshot{Commit: caller.commit(firstTree), Tree: firstTree}))
	// The first run's files went with its retention: its base alone reaches its tree.
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, []uuid.UUID{first}))

	// The push of leaning passes the server's hook, then waits there: past its connectivity
	// check, before its objects move out of the quarantine.
	held, release := fifo(t, "held"), fifo(t, "release")
	hook := filepath.Join(data, "hooks", "pre-receive")
	require.NoError(t, os.Rename(hook, hook+".real"))
	wrapper := "#!/bin/sh\n\"$0.real\" || exit $?\nif [ \"$BUILDER_PUSH_REF\" = refs/runs/" + leaning.String() + " ]; then\n" +
		"    echo held > " + held + "\n    read -r _ < " + release + "\nfi\n"
	require.NoError(t, os.WriteFile(hook, []byte(wrapper), 0o700)) //nolint:gosec // G306: git executes the hook
	caller.write("a.go", "package a\n// changed\n")
	leaningTree := caller.tree()
	leaningCommit := caller.commit(leaningTree, caller.commit(firstTree))
	pushed := make(chan error, 1)
	go func() {
		output, err := caller.push(urlOf(leaning), leaningCommit+":refs/runs/"+leaning.String())
		pushed <- errors.Join(err, errors.New(output))
	}()
	readFIFO(t, held)

	// Another run's accept retires the base the push leans on; the base's objects are older than
	// the grace, the push's quarantine is not (a push lives at most 30 minutes, the grace at least
	// an hour), and git collects.
	evicting := uuid.Must(uuid.NewV7())
	other := newCheckout(t)
	other.write("z.go", "package z\n")
	otherTree := other.tree()
	output, err = other.push(urlOf(evicting), other.commit(otherTree)+":refs/runs/"+evicting.String())
	require.NoError(t, err, output)
	require.NoError(t, repositories.Accept(t.Context(), project, evicting, model.Snapshot{Commit: other.commit(otherTree), Tree: otherTree}))
	require.NotContains(t, advertised(t, repositories, project), "refs/bases/"+first.String(), "the base left the advertisement")
	ageObjects(t, repositories.Path(project), 48*time.Hour)
	_, err = repositories.Collect(t.Context(), project, time.Now().Add(-24*time.Hour))
	require.NoError(t, err)

	writeFIFO(t, release)
	err = <-pushed
	require.NotContains(t, err.Error(), "exit status", "the push lands")
	require.NoError(t, repositories.Accept(t.Context(), project, leaning, model.Snapshot{Commit: leaningCommit, Tree: leaningTree}))
	fsck := exec.CommandContext(t.Context(), "git", "-C", repositories.Path(project), "fsck", "--connectivity-only", "--no-dangling")
	fsck.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	report, err := fsck.CombinedOutput()
	require.NoError(t, err, "every object the pushed commit reaches is there: %s", report)
}

// ageObjects makes every object file of the repository older by age, the quarantine of a push
// in flight excepted.
func ageObjects(t *testing.T, repository string, age time.Duration) {
	t.Helper()
	old := time.Now().Add(-age)
	objects, err := os.OpenRoot(filepath.Join(repository, "objects"))
	require.NoError(t, err)
	defer func() { _ = objects.Close() }()
	require.NoError(t, fs.WalkDir(objects.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "tmp_objdir-incoming") {
			return filepath.SkipDir
		}
		if entry.Type().IsRegular() {
			return objects.Chtimes(path, old, old)
		}
		return nil
	}))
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
		Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 64 << 20, MaximumWorkspaceBytes: 64 << 20,
		MaximumWorkspaceFiles: 10000, MaximumBaseRefs: 1,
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
		require.NoError(t, repositories.Accept(t.Context(), project, run, model.Snapshot{Commit: caller.commit(tree), Tree: tree}))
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

// hangingGit is git, except that gc starts a child that holds gc's output open and never ends,
// as a repack that hangs would, and says so through started.
func hangingGit(t *testing.T, started string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\nfor argument; do\n    if [ \"$argument\" = gc ]; then\n        sleep 600 &\n        echo started > " + started + "\n        wait\n        exit 1\n    fi\ndone\nexec git \"$@\"\n"
	require.NoError(t, os.WriteFile(program, []byte(script), 0o700)) //nolint:gosec // G306: the test executes it
	return program
}

func TestACollectionThatHangsIsKilledWithItsChildren(t *testing.T) {
	t.Parallel()
	started := fifo(t, "started")
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: hangingGit(t, started), DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20, MaximumWorkspaceBytes: 1 << 20, MaximumWorkspaceFiles: 10,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	ctx, cancel := context.WithCancel(t.Context())
	collected := make(chan error, 1)
	go func() {
		_, err := repositories.Collect(ctx, project, time.Now())
		collected <- err
	}()
	readFIFO(t, started)
	stopped := time.Now()
	cancel()
	require.ErrorIs(t, <-collected, context.Canceled)
	// Collect returns only after gc was reaped and every process holding its output had gone, and
	// releases its lock after that: the child is dead before another collection can start.
	require.Less(t, time.Since(stopped), 3*time.Second, "gc's child died with its group: nothing held its output open for the 5 s wait")
}

func TestAPinStopsACollectionOnlyForACommitNoKeptRefNames(t *testing.T) {
	t.Parallel()
	started := fifo(t, "started")
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: hangingGit(t, started), DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20, MaximumWorkspaceBytes: 1 << 20, MaximumWorkspaceFiles: 10,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	based := caller.snapshot()
	caller.write("main.go", "package main // loose\n")
	loose := caller.snapshot()
	caller.git("push", "--quiet", repositories.Path(project), based+":refs/bases/seed", loose+":refs/other/loose")

	// A base names the commit: the collection runs on, the pin is held off nothing.
	ctx, cancel := context.WithCancel(t.Context())
	collected := make(chan error, 1)
	go func() {
		_, err := repositories.Collect(ctx, project, time.Now())
		collected <- err
	}()
	readFIFO(t, started)
	basedRun := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Pin(t.Context(), project, basedRun, based))
	cancel()
	err = <-collected
	require.ErrorIs(t, err, context.Canceled, "the collection ran on until its own end")
	require.NotErrorIs(t, err, model.ErrInterrupted)

	// No kept ref names the commit: the pin stops the collection first.
	go func() {
		_, err := repositories.Collect(t.Context(), project, time.Now())
		collected <- err
	}()
	readFIFO(t, started)
	run := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Pin(t.Context(), project, run, loose))
	err = <-collected
	require.ErrorIs(t, err, model.ErrInterrupted, "the pin stopped the collection")
	require.ErrorIs(t, err, model.ErrConflict)
	require.Equal(t, loose, gitOutput(t, repositories.Path(project), "rev-parse", "refs/pins/"+run.String()))
	require.NotContains(t, advertised(t, repositories, project), "refs/pins/", "a pin is hidden")
	require.ErrorIs(t, repositories.Pin(t.Context(), project, uuid.Must(uuid.NewV7()), strings.Repeat("e", 40)), model.ErrCommitNotFound)
	runs, err := repositories.RunRefs(t.Context(), project)
	require.NoError(t, err)
	require.ElementsMatch(t, []uuid.UUID{basedRun, run}, runs)
	require.NoError(t, repositories.DeleteRunRefs(t.Context(), project, runs))
	require.Empty(t, gitOutput(t, repositories.Path(project), "for-each-ref", "refs/pins/"))
}

func TestAStalePackedRefsLockGoesOnlyWhenNoRefWriterRuns(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	stale := filepath.Join(repositories.Path(project), "packed-refs.lock")
	require.NoError(t, os.WriteFile(stale, nil, 0o600))
	_, err := repositories.Collect(t.Context(), project, time.Now().Add(-24*time.Hour))
	require.NoError(t, err)
	require.FileExists(t, stale, "a young lock may be held by a git process this server does not know")
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(stale, old, old))

	release := repositories.HoldRefWriter(project)
	_, err = repositories.Collect(t.Context(), project, time.Now().Add(-24*time.Hour))
	require.NoError(t, err)
	require.FileExists(t, stale, "a push in flight may hold the lock: it stays")
	release()

	_, err = repositories.Collect(t.Context(), project, time.Now().Add(-24*time.Hour))
	require.NoError(t, err)
	require.NoFileExists(t, stale, "with no ref writer running, the lock a killed process left goes")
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
