package git_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/process"
)

// countingRunner counts the checks git runs.
type countingRunner struct {
	checks atomic.Int32
	broken atomic.Bool // git does not run
	killed atomic.Bool // git is killed: it has no exit status
}

func (c *countingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	for _, argument := range invocation.Arguments {
		if argument == "fsck" {
			c.checks.Add(1)
			if c.broken.Load() {
				return process.Result{}, errors.New("cannot start")
			}
			if c.killed.Load() {
				return process.Result{}, &process.ExitError{Program: invocation.Program, Argument: "fsck", Code: -1}
			}
		}
	}
	return process.Exec{}.Run(ctx, invocation)
}

// pinned writes a run's pinned commit of one file into the project's repository, loose, and
// answers the run and the file's blob.
func pinned(t *testing.T, repositories *git.Repositories, project uuid.UUID, content string) (uuid.UUID, string) {
	t.Helper()
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	object := func(input string, arguments ...string) string {
		output, err := caller.runInput(input, append([]string{"-C", repositories.Path(project)}, arguments...)...)
		require.NoError(t, err, output)
		return strings.TrimSpace(output)
	}
	blob := object(content, "hash-object", "-w", "--stdin")
	tree := object("100644 blob "+blob+"\tfile\n", "mktree")
	run := uuid.Must(uuid.NewV7())
	object("", "update-ref", "refs/pins/"+run.String(), object("", "commit-tree", "-m", content, tree))
	return run, blob
}

// tear cuts the file of a loose object short: there by its name, unreadable.
func tear(t *testing.T, repository, object string) {
	t.Helper()
	path := filepath.Join(repository, "objects", object[:2], object[2:])
	require.NoError(t, os.Chmod(path, 0o600))
	require.NoError(t, os.Truncate(path, 5))
}

// Whoever makes a repository another one than was checked, a healed one and one a swap's recovery
// puts back, leaves it unchecked: nothing is fetched into it or reported from it before it passed
// again (B166).
func TestAChangedRepositoryIsCheckedAgain(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	changes := map[string]func(t *testing.T, standby *git.Repositories, path, former string){
		"healed": func(t *testing.T, _ *git.Repositories, path, _ string) {
			require.NoError(t, os.Remove(filepath.Join(path, "builder-collection.lock")))
		},
		"put back": func(t *testing.T, standby *git.Repositories, path, former string) {
			require.NoError(t, os.MkdirAll(filepath.Dir(former), 0o750))
			require.NoError(t, os.Rename(path, former))
			require.NoError(t, standby.RecoverCopies())
		},
	}
	for name, change := range changes {
		standby := newRepositories(t)
		run, blob := pinned(t, standby, source.project, name)
		held, err := standby.HeldRuns(t.Context(), source.project)
		require.NoError(t, err)
		require.Equal(t, []uuid.UUID{run}, held, name)
		path := standby.Path(source.project)
		tear(t, path, blob)

		change(t, standby, path, filepath.Join(filepath.Dir(filepath.Dir(path)), "origin-staging", "former-"+source.project.String()))

		held, err = standby.HeldRuns(t.Context(), source.project)
		require.Error(t, err, name)
		require.Empty(t, held, name)
		require.Error(t, standby.Mirror(t.Context(), source.project, url, nil), name)
		require.NotContains(t, runGit(t, path, "for-each-ref", "--format=%(objectname)"), source.commit, name)
		// A fresh copy is another repository, fetched whole.
		require.NoError(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }), name)
		_, err = standby.HeldRuns(t.Context(), source.project)
		require.NoError(t, err, name)
		require.NoError(t, standby.Mirror(t.Context(), source.project, url, nil), name)
	}
}

// A repository that failed its check is not read again until it is another.
func TestAFailedCheckIsRemembered(t *testing.T) {
	t.Parallel()
	counting := &countingRunner{}
	repositories, err := git.New(&git.Options{Runner: counting, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	_, blob := pinned(t, repositories, project, "torn")
	tear(t, repositories.Path(project), blob)
	// A check that did not run, or was killed, is no answer about the repository.
	counting.killed.Store(true)
	require.Error(t, repositories.Connected(t.Context(), project))
	counting.killed.Store(false)
	counting.broken.Store(true)
	require.Error(t, repositories.Connected(t.Context(), project))
	counting.broken.Store(false)
	counting.checks.Store(0)

	for range 3 {
		require.Error(t, repositories.Connected(t.Context(), project))
		require.Error(t, repositories.Mirror(t.Context(), project, "http://127.0.0.1:1/none.git", nil))
	}

	require.Equal(t, int32(1), counting.checks.Load())
}

// A staging directory that is a link is refused: nothing behind it is listed, removed or taken.
func TestALinkedStagingDirectoryIsLeftAlone(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	staging := filepath.Join(filepath.Dir(filepath.Dir(repositories.Path(uuid.Nil))), "origin-staging")
	elsewhere := t.TempDir()
	kept := filepath.Join(elsewhere, "copy-"+uuid.NewString())
	project := uuid.Must(uuid.NewV7())
	former := filepath.Join(elsewhere, "former-"+project.String())
	for _, directory := range []string{kept, former} {
		require.NoError(t, os.MkdirAll(directory, 0o750))
	}
	require.NoError(t, os.RemoveAll(staging))
	require.NoError(t, os.Symlink(elsewhere, staging))

	require.Error(t, repositories.RecoverCopies())
	require.Error(t, repositories.Prepare())
	require.Error(t, repositories.Remove(project))

	require.DirExists(t, kept)
	require.DirExists(t, former)
}

// A removal whose sync of the staging directory fails is no removal at the next try either: what
// a swap kept may still be there after a power cut.
func TestARemovalWaitsForTheStagingDirectorysSync(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	former := filepath.Join(filepath.Dir(filepath.Dir(repositories.Path(project))), "origin-staging", "former-"+project.String())
	require.NoError(t, os.MkdirAll(former, 0o750))
	refused := errors.New("no sync")
	repositories.FailSync(refused)

	require.ErrorIs(t, repositories.Remove(project), refused)
	require.ErrorIs(t, repositories.Remove(project), refused)

	require.DirExists(t, repositories.Path(project))
}

// What a swap kept is put back only when it is a directory: a link would bring a repository from
// outside the data directory into the project's place.
func TestAFormerRepositoryThatIsALinkIsNotPutBack(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	data := filepath.Dir(filepath.Dir(repositories.Path(project)))
	require.NoError(t, os.MkdirAll(filepath.Join(data, "origin-staging"), 0o750))
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(data, "origin-staging", "former-"+project.String())))

	require.Error(t, repositories.RecoverCopies())
	require.Error(t, repositories.Ensure(t.Context(), project))

	_, err := os.Lstat(repositories.Path(project))
	require.ErrorIs(t, err, fs.ErrNotExist)
}

// A half-made repository may hold runs: it is healed before it answers.
func TestAHalfMadeRepositoryIsHealedBeforeItsRunsAreTold(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	run, _ := pinned(t, repositories, project, "content")
	for _, name := range []string{"HEAD", "builder-collection.lock"} {
		require.NoError(t, os.Remove(filepath.Join(repositories.Path(project), name)))
	}

	held, err := repositories.HeldRuns(t.Context(), project)

	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{run}, held)
}

// A swap that failed before it moved anything leaves the repository what it was: it is not read
// whole again.
func TestAFailedSwapOfNothingKeepsTheCheck(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	counting := &countingRunner{}
	repositories, err := git.New(&git.Options{Runner: counting, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	_, blob := pinned(t, repositories, source.project, "torn")
	tear(t, repositories.Path(source.project), blob)
	require.Error(t, repositories.Connected(t.Context(), source.project))
	// What a swap would remove first cannot be: the swap fails before it moves anything.
	former := filepath.Join(filepath.Dir(filepath.Dir(repositories.Path(source.project))), "origin-staging", "former-"+source.project.String())
	require.NoError(t, os.MkdirAll(filepath.Join(former, "kept"), 0o750))
	require.NoError(t, os.Chmod(former, 0o500))       //nolint:gosec // G302: a directory nothing is removed from
	t.Cleanup(func() { _ = os.Chmod(former, 0o750) }) //nolint:gosec // G302: a directory

	require.Error(t, repositories.Renew(t.Context(), source.project, url, func() error { return nil }))
	require.Error(t, repositories.Connected(t.Context(), source.project))

	require.Equal(t, int32(1), counting.checks.Load())
}

// A swap that stopped after the fresh copy was in place leaves another repository: what was known
// of the former one does not hold for it.
func TestASwapThatReplacedTheRepositoryUnchecksIt(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	repositories := newRepositories(t)
	_, blob := pinned(t, repositories, source.project, "torn")
	tear(t, repositories.Path(source.project), blob)
	require.Error(t, repositories.Connected(t.Context(), source.project))
	repositories.StopSwapsAfter(3) // renamed into place, not synced

	require.Error(t, repositories.Renew(t.Context(), source.project, url, func() error { return nil }))

	require.NoError(t, repositories.Connected(t.Context(), source.project))
}
