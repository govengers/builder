package git_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/process"
)

// requireWhole asserts a repository git takes for one, with the files of its collection and
// nothing left of its making.
func requireWhole(t *testing.T, path string) {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "git", "--git-dir="+path, "rev-parse", "--is-bare-repository").CombinedOutput()
	require.NoError(t, err, string(output))
	require.Equal(t, "true\n", string(output))
	require.FileExists(t, filepath.Join(path, "builder-collection.lock"))
	require.NoFileExists(t, filepath.Join(path, "HEAD.lock"))
	require.NoFileExists(t, filepath.Join(path, "config.lock"))
	require.DirExists(t, filepath.Join(path, "objects", "pack"))
	// Nothing is left of its building, and others than the server read it as before (B117).
	require.NoDirExists(t, path+".new")
	plain := filepath.Join(t.TempDir(), "plain")
	require.NoError(t, os.Mkdir(plain, 0o777)) //nolint:gosec // G301: the umask's mode is what is compared
	expected, err := os.Stat(plain)
	require.NoError(t, err)
	information, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, expected.Mode(), information.Mode())
}

func plant(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o777)) //nolint:gosec // G301: as git init makes it, by the umask
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func TestARepositoryAKilledInitLeftHalfMadeIsCompleted(t *testing.T) {
	const partial = "[core]\n\trepositoryformatversion = 0\n"
	for name, left := range map[string]map[string]string{
		"its HEAD lock":               {"HEAD.lock": "", "config": partial},
		"its config lock":             {"config.lock": ""},
		"a HEAD and part of the rest": {"HEAD": "ref: refs/heads/main\n", "config": partial, "config.lock": ""},
		"a HEAD without objects, taken for whole by an earlier server": {
			"HEAD": "ref: refs/heads/main\n", "config": partial, "builder-collection.gate": "", "builder-collection.lock": "",
		},
	} {
		t.Run(name, func(t *testing.T) {
			repositories := newRepositories(t)
			project := uuid.Must(uuid.NewV7())
			for file, content := range left {
				plant(t, filepath.Join(repositories.Path(project), file), content)
			}
			require.NoError(t, repositories.Ensure(t.Context(), project))
			requireWhole(t, repositories.Path(project))
		})
	}
}

// fakeInit is a git of the test's own: script runs for an init, with the repository's directory
// in $last, and then, as for everything else, the real git.
func fakeInit(t *testing.T, script string) string {
	t.Helper()
	program := filepath.Join(t.TempDir(), "git")
	//nolint:gosec // G306: the test's own script, which has to run
	require.NoError(t, os.WriteFile(program, []byte("#!/bin/sh\nfor argument; do last=$argument; done\ncase \" $* \" in *\" init \"*)\n"+script+"\n;; esac\nexec git \"$@\"\n"), 0o700))
	return program
}

// pausedInit is an init that holds its config.lock until the test creates gate/go, and fails when
// the lock is gone then.
func pausedInit(gate string) string {
	return `mkdir -p "$last" && : >"$last/config.lock" && : >"` + gate + `/held"
until [ -e "` + gate + `/go" ] || [ ! -d "` + gate + `" ]; do sleep 0.01; done
[ -e "$last/config.lock" ] || exit 128
rm "$last/config.lock"`
}

func awaitFile(t *testing.T, path string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	}, 30*time.Second, 5*time.Millisecond)
}

// openWith opens the repositories of data with a git of the test's own: script runs for an init,
// with the repository's directory in $last, and the real git for everything else.
func openWith(t *testing.T, data, script string) *git.Repositories {
	t.Helper()
	program := "git"
	if script != "" {
		program = fakeInit(t, script)
	}
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: data, MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	return repositories
}

func TestAnInitKilledMidwayLeavesNothingAtTheRepositorysPath(t *testing.T) {
	data := t.TempDir()
	// An init that leaves its HEAD.lock and fails, as one killed while it writes HEAD does.
	killed := openWith(t, data, `mkdir -p "$last" && : >"$last/HEAD.lock"; exit 1`)
	project := uuid.Must(uuid.NewV7())

	require.Error(t, killed.Ensure(t.Context(), project))
	require.NoDirExists(t, killed.Path(project))
	projects, err := killed.Projects()
	require.NoError(t, err)
	require.Empty(t, projects, "what is being built is no project's repository")

	repositories := openWith(t, data, "")
	require.NoError(t, repositories.Ensure(t.Context(), project))
	requireWhole(t, repositories.Path(project))
}

func TestTheRemovalOfStaleLocksMeetsNoLiveLockOfAnInit(t *testing.T) {
	gate := t.TempDir()
	repositories := openWith(t, t.TempDir(), pausedInit(gate))
	project := uuid.Must(uuid.NewV7())
	made := make(chan error, 1)
	go func() { made <- repositories.Ensure(t.Context(), project) }()
	awaitFile(t, filepath.Join(gate, "held"))

	// There is nothing at the repository's path to clean, so the removal answers an error.
	_, removal := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	_, atPath := os.Stat(repositories.Path(project))
	require.NoError(t, os.WriteFile(filepath.Join(gate, "go"), nil, 0o600))

	require.NoError(t, <-made)
	require.ErrorIs(t, atPath, os.ErrNotExist, "git init ran at the repository's path")
	require.ErrorIs(t, removal, os.ErrNotExist)
	requireWhole(t, repositories.Path(project))
}

func TestInitsCutOffByTheirDeadlineLeaveNoRepositoryThatNeverHeals(t *testing.T) {
	repositories := newRepositories(t)
	var projects []uuid.UUID
	for attempt := range 150 { // deadlines from before the init to past it
		project := uuid.Must(uuid.NewV7())
		projects = append(projects, project)
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(2+attempt%31)*time.Millisecond)
		_ = repositories.Ensure(ctx, project)
		cancel()
	}
	for _, project := range projects {
		require.NoError(t, repositories.Ensure(t.Context(), project))
		requireWhole(t, repositories.Path(project))
	}
}

// The environment that makes the test binary a server of its own, which makes one repository.
const (
	ensureData    = "BUILDER_TEST_ENSURE_DATA"
	ensureProject = "BUILDER_TEST_ENSURE_PROJECT"
	ensureGit     = "BUILDER_TEST_ENSURE_GIT"
)

// ensureAsAProcess is that server, run by TestMain.
func ensureAsAProcess() int {
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: os.Getenv(ensureGit), DataDirectory: os.Getenv(ensureData), MaximumPackBytes: 64 << 20})
	if err == nil {
		err = repositories.Ensure(context.Background(), uuid.MustParse(os.Getenv(ensureProject)))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func TestTwoProcessesAtOnceMakeARepositoryOnce(t *testing.T) {
	data, inits := t.TempDir(), filepath.Join(t.TempDir(), "inits")
	// An init that takes long enough for the other process to arrive while it runs.
	program := fakeInit(t, `echo init >>"`+inits+`"; sleep 1`)
	project := uuid.Must(uuid.NewV7())
	repositories := openWith(t, data, "")
	var processes []*exec.Cmd
	var outputs [2]bytes.Buffer
	for process := range len(outputs) {
		command := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // G702: the test binary itself
		command.Env = append(os.Environ(), ensureData+"="+data, ensureProject+"="+project.String(), ensureGit+"="+program)
		command.Stdout, command.Stderr = &outputs[process], &outputs[process]
		require.NoError(t, command.Start())
		processes = append(processes, command)
	}
	for process, command := range processes {
		require.NoError(t, command.Wait(), outputs[process].String())
	}
	ran, err := os.ReadFile(inits) //nolint:gosec // G304: the test's own file
	require.NoError(t, err)
	require.Equal(t, "init\n", string(ran))
	requireWhole(t, repositories.Path(project))
}

func TestTheRemovalOfStaleLocksSparesTheLockOfAHealingInit(t *testing.T) {
	gate := t.TempDir()
	repositories := openWith(t, t.TempDir(), pausedInit(gate))
	project := uuid.Must(uuid.NewV7())
	path := repositories.Path(project)
	plant(t, filepath.Join(path, "HEAD.lock"), "") // half made by an earlier server
	made := make(chan error, 1)
	go func() { made <- repositories.Ensure(t.Context(), project) }()
	awaitFile(t, filepath.Join(gate, "held"))

	_, removal := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	_, kept := os.Stat(filepath.Join(path, "config.lock"))
	require.NoError(t, os.WriteFile(filepath.Join(gate, "go"), nil, 0o600))

	require.NoError(t, <-made)
	require.NoError(t, kept, "the lock of the init that heals was removed")
	require.ErrorIs(t, removal, git.ErrRefsBusy)
	requireWhole(t, path)
}

func TestARepositoryMadeByManyAtOnceIsOneWholeOne(t *testing.T) {
	data := t.TempDir()
	project := uuid.Must(uuid.NewV7())
	var makers []*git.Repositories
	for range 4 { // each with its own file of the lock, as processes of their own have
		repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: 64 << 20})
		require.NoError(t, err)
		require.NoError(t, repositories.Prepare())
		makers = append(makers, repositories)
	}
	failures := make([]error, len(makers))
	var made sync.WaitGroup
	for i, repositories := range makers {
		made.Go(func() { failures[i] = repositories.Ensure(t.Context(), project) })
	}
	made.Wait()
	for _, err := range failures {
		require.NoError(t, err)
	}
	requireWhole(t, makers[0].Path(project))
}

func TestCompletingARepositoryKeepsWhatItHolds(t *testing.T) {
	// A repository from before the files of the collection: it has refs and configuration.
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	path := repositories.Path(project)
	run := func(arguments ...string) string {
		output, err := exec.CommandContext(t.Context(), "git", append([]string{"--git-dir=" + path}, arguments...)...).CombinedOutput()
		require.NoError(t, err, string(output))
		return string(output)
	}
	require.NoError(t, repositories.Ensure(t.Context(), project))
	blob := run("hash-object", "-w", filepath.Join(path, "config"))
	run("update-ref", "refs/runs/kept", blob[:len(blob)-1])
	run("config", "--add", "transfer.hideRefs", "refs/kept")
	require.NoError(t, os.Remove(filepath.Join(path, "builder-collection.lock")))

	require.NoError(t, repositories.Ensure(t.Context(), project))

	requireWhole(t, path)
	require.Contains(t, run("for-each-ref"), "refs/runs/kept")
	require.Equal(t, "refs/kept\n", run("config", "--get-all", "transfer.hideRefs"))
}

// A project nothing uses any more may be left with a killed init's lock alone: the pass that
// lists its refs heals it, and counts what it removed on its event (B75).
func TestListingTheRefsOfAHalfMadeRepositoryHealsItAndCountsItsLocks(t *testing.T) {
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	path := repositories.Path(project)
	for _, name := range []string{"HEAD.lock", "config.lock"} {
		plant(t, filepath.Join(path, name), "")
	}
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(filepath.Join(path, "HEAD.lock"), old, old))
	we := wideevent.Begin(wideevent.EmitterFunc(func(*wideevent.Event) {}), "test.pass")

	runs, err := repositories.RunRefs(wideevent.NewContext(t.Context(), we), project)

	require.NoError(t, err)
	require.Empty(t, runs)
	requireWhole(t, path)
	fields := map[string]any{}
	for _, field := range we.Fields() {
		fields[field.Key] = field.Value
	}
	recoveries, _ := fields["git.ref_lock_recovery"].([]map[string]any)
	require.Len(t, recoveries, 1)
	require.Equal(t, 2, recoveries[0]["files"])
	require.GreaterOrEqual(t, recoveries[0]["oldest_seconds"], 3599)
}

// halfMade is a project's repository an earlier server left with a killed init's HEAD.lock.
func halfMade(t *testing.T, repositories *git.Repositories) uuid.UUID {
	t.Helper()
	project := uuid.Must(uuid.NewV7())
	plant(t, filepath.Join(repositories.Path(project), "HEAD.lock"), "")
	return project
}

func TestAnInitThatOutlivesItsKilledServerKeepsItsLocks(t *testing.T) {
	gate, data := t.TempDir(), t.TempDir()
	repositories := openWith(t, data, "")
	project := halfMade(t, repositories)
	server := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // G702: the test binary itself
	server.Env = append(os.Environ(), ensureData+"="+data, ensureProject+"="+project.String(), ensureGit+"="+fakeInit(t, pausedInit(gate)))
	require.NoError(t, server.Start())
	awaitFile(t, filepath.Join(gate, "held"))

	require.NoError(t, server.Process.Kill())
	_ = server.Wait() // killed

	waiting, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, repositories.Ensure(waiting, project), context.DeadlineExceeded, "the orphaned init holds the lock of the making")
	_, removal := repositories.RemoveStaleRefLocks(t.Context(), project, 0)
	require.ErrorIs(t, removal, git.ErrRefsBusy, "and the refs lock")
	require.FileExists(t, filepath.Join(repositories.Path(project), "config.lock"))

	require.NoError(t, os.WriteFile(filepath.Join(gate, "go"), nil, 0o600))
	require.NoError(t, repositories.Ensure(t.Context(), project))
	requireWhole(t, repositories.Path(project))
}

func TestARepositoryIsNotHealedWhileAGitHoldsItsRefsLock(t *testing.T) {
	repositories := newRepositories(t)
	repositories.ShortenRecoveryWait(100 * time.Millisecond)
	project := halfMade(t, repositories)
	writer, err := os.OpenFile(filepath.Join(repositories.Path(project), "builder-refs.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	require.NoError(t, err)
	defer func() { _ = writer.Close() }()
	require.NoError(t, syscall.Flock(int(writer.Fd()), syscall.LOCK_SH))

	require.ErrorIs(t, repositories.Ensure(t.Context(), project), git.ErrRefsBusy)

	require.FileExists(t, filepath.Join(repositories.Path(project), "HEAD.lock"), "nothing is removed beside a writer")
}

// An init cut off by its caller's end is asked to stop, never killed: it removes its own locks.
func TestAnInitCutOffIsAskedToStop(t *testing.T) {
	gate := t.TempDir()
	repositories := openWith(t, t.TempDir(), `trap ': >"`+gate+`/asked"; exit 1' TERM
mkdir -p "$last" && : >"`+gate+`/held"
while [ -d "`+gate+`" ]; do sleep 0.01; done`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	made := make(chan error, 1)
	go func() { made <- repositories.Ensure(ctx, uuid.Must(uuid.NewV7())) }()
	awaitFile(t, filepath.Join(gate, "held"))

	cancel()

	require.Error(t, <-made)
	require.FileExists(t, filepath.Join(gate, "asked"))
}
