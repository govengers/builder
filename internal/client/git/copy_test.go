package git_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
)

// copySource serves a repository to a copy's fetch.
func copySource(t *testing.T, source *git.Repositories, project uuid.UUID) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var err error
		if strings.HasSuffix(request.URL.Path, "/info/refs") {
			writer.Header().Set("Content-Type", "application/x-git-upload-pack-advertisement")
			err = source.AdvertiseCopy(request.Context(), project, writer)
		} else {
			writer.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			err = source.UploadCopy(request.Context(), project, request.Body, writer)
		}
		if err != nil {
			t.Log(err)
		}
	}))
	t.Cleanup(server.Close)
	return server.URL + "/" + project.String() + ".git"
}

// A stop at any step of a copy's swap, and another at any step of the next one, leave a whole
// repository of the project at every moment and after the next start, the former one until a new
// one took its place, and nothing left over (B166).
func TestStopsInASwapLoseNoRepository(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	wanted := func() error { return nil }
	for first := 1; first <= git.SwapSteps; first++ {
		for second := 1; second <= git.SwapSteps; second++ {
			standby := newRepositories(t)
			require.NoError(t, standby.Ensure(t.Context(), source.project))
			path := standby.Path(source.project)
			runGit(t, path, "fetch", "--quiet", source.path, "+refs/*:refs/*")
			former := filepath.Join(filepath.Dir(filepath.Dir(path)), "origin-staging", "former-"+source.project.String())
			for _, step := range []int{first, second} {
				standby.StopSwapsAfter(step)
				// The stop ends it; a swap that never comes to the step ends well.
				_ = standby.Renew(t.Context(), source.project, url, wanted)
				whole := path
				if _, err := os.Stat(whole); err != nil {
					whole = former
				}
				require.Contains(t, runGit(t, whole, "for-each-ref", "--format=%(objectname)"), source.commit, "stops %d and %d", first, second)
				fsck(t, whole)
			}

			require.NoError(t, standby.Prepare())
			require.NoError(t, standby.CleanStaging())

			require.Contains(t, runGit(t, path, "for-each-ref", "--format=%(objectname)"), source.commit, "stops %d and %d", first, second)
			fsck(t, path)
			require.NoDirExists(t, former)
		}
	}
}

// A repository whose swap did not finish is put back before anything makes an empty one in its
// place.
func TestNoEmptyRepositoryTakesTheFormerOnesPlace(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	standby := newRepositories(t)
	require.NoError(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }))
	standby.StopSwapsAfter(1)
	require.Error(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }))

	require.NoError(t, standby.Ensure(t.Context(), source.project))

	require.Contains(t, runGit(t, standby.Path(source.project), "for-each-ref", "--format=%(objectname)"), source.commit)
}

// A project removed after a swap that was stopped stays removed: what the swap kept of the former
// repository goes first.
func TestARemovedRepositoryDoesNotComeBack(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	standby := newRepositories(t)
	require.NoError(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }))
	standby.StopSwapsAfter(3) // the new one is in place, the former one still kept
	require.Error(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }))
	require.NoError(t, standby.Prepare())

	require.NoError(t, standby.Remove(source.project))
	require.NoError(t, standby.Prepare())
	require.NoError(t, standby.CleanStaging())

	require.NoDirExists(t, standby.Path(source.project))
}

// A start removes the fresh copy a stop left, and nothing else of the staging directory.
func TestAStartRemovesAStoppedFreshCopy(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	staging := filepath.Join(filepath.Dir(filepath.Dir(repositories.Path(uuid.Nil))), "origin-staging")
	left, other := filepath.Join(staging, "copy-"+uuid.NewString()), filepath.Join(staging, "copy-mine")
	for _, directory := range []string{left, other} {
		require.NoError(t, os.MkdirAll(filepath.Join(directory, "objects"), 0o750))
	}

	require.NoError(t, repositories.Prepare())

	require.NoDirExists(t, left)
	require.DirExists(t, other)
}

// A former repository that was half made, moved back by a start that stopped before anything
// healed it, is whole after the next Ensure, its refs kept (B166).
func TestAHalfMadeRepositoryPutBackIsHealed(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	path := source.repositories.Path(source.project)
	former := filepath.Join(filepath.Dir(filepath.Dir(path)), "origin-staging", "former-"+source.project.String())
	require.NoError(t, os.Remove(filepath.Join(path, "builder-collection.lock")))
	require.NoError(t, os.WriteFile(filepath.Join(path, "HEAD.lock"), nil, 0o600))
	require.NoError(t, os.MkdirAll(filepath.Dir(former), 0o750))
	require.NoError(t, os.Rename(path, former))
	require.NoError(t, source.repositories.RecoverCopies())
	require.NoFileExists(t, filepath.Join(path, "builder-collection.lock"), "the stop: moved back, not healed")

	require.NoError(t, source.repositories.Ensure(t.Context(), source.project))

	require.FileExists(t, filepath.Join(path, "builder-collection.lock"))
	require.NoFileExists(t, filepath.Join(path, "HEAD.lock"))
	require.Contains(t, runGit(t, path, "for-each-ref", "--format=%(objectname)"), source.commit)
	fsck(t, path)
}

// No ref of the origin arrives in a repository that cannot be told to hide it (B111).
func TestNothingIsFetchedIntoARepositoryThatCannotHideTheOrigin(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	_, err := source.repositories.MarkMirror(t.Context(), source.project, 3)
	require.NoError(t, err)
	url := copySource(t, source.repositories, source.project)
	standby := newRepositories(t)
	require.NoError(t, standby.Ensure(t.Context(), source.project))
	path := standby.Path(source.project)
	// A directory in the lock's place: the recovery of a stale lock does not remove it.
	require.NoError(t, os.MkdirAll(filepath.Join(path, "config.lock", "held"), 0o750))

	require.Error(t, standby.Mirror(t.Context(), source.project, url, func() error { return nil }))

	require.Empty(t, runGit(t, path, "for-each-ref"))
}

// A listing of refs longer than what is captured of an output is read whole: every held run is
// named, and a ref the source lacks is pruned.
func TestAListingOfRefsPastTheCapturedBoundIsReadWhole(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	standby := newRepositories(t)
	require.NoError(t, standby.Ensure(t.Context(), source.project))
	path := standby.Path(source.project)
	runGit(t, path, "fetch", "--quiet", source.path, "+refs/*:refs/*")
	const held = 90_000
	var packed strings.Builder
	for range held {
		fmt.Fprintf(&packed, "%s refs/accepted/%s\n", source.commit, uuid.Must(uuid.NewV7()))
	}
	for _, repository := range []string{source.path, path} {
		require.NoError(t, os.WriteFile(filepath.Join(repository, "packed-refs"), []byte("# pack-refs with: peeled fully-peeled sorted \n"+packed.String()), 0o600))
	}
	obsolete := "refs/pins/" + uuid.Must(uuid.NewV7()).String()
	runGit(t, path, "update-ref", obsolete, source.commit)
	runs, err := standby.HeldRuns(t.Context(), source.project)
	require.NoError(t, err)
	require.Len(t, runs, held+1)

	require.NoError(t, standby.Mirror(t.Context(), source.project, copySource(t, source.repositories, source.project), func() error { return nil }))

	require.Empty(t, runGit(t, path, "for-each-ref", obsolete))
}

// A mirrored repository hides refs/origin/ from its users and not from a copy: the copy takes it,
// the generation's marker included, and hides it in turn (B111, B166).
func TestACopyOfAMirroredRepositoryHasTheOriginsRefs(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	_, err := source.repositories.MarkMirror(t.Context(), source.project, 3)
	require.NoError(t, err)
	runGit(t, source.path, "update-ref", "refs/origin/heads/main", source.commit)
	require.Equal(t, "refs/origin/", runGit(t, source.path, "config", "--get-all", "transfer.hideRefs"))
	url := copySource(t, source.repositories, source.project)
	refs := []string{"for-each-ref", "--format=%(objectname) %(refname)"}
	for name, copied := range map[string]func(*git.Repositories) error{
		"by a fetch": func(standby *git.Repositories) error {
			return standby.Mirror(t.Context(), source.project, url, func() error { return nil })
		},
		"by a fresh copy": func(standby *git.Repositories) error {
			return standby.Renew(t.Context(), source.project, url, func() error { return nil })
		},
	} {
		standby := newRepositories(t)
		require.NoError(t, copied(standby), name)

		require.Equal(t, runGit(t, source.path, refs...), runGit(t, standby.Path(source.project), refs...), name)
		require.Equal(t, "refs/origin/", runGit(t, standby.Path(source.project), "config", "--get-all", "transfer.hideRefs"), name)
	}
}

// Every file of a new copy is synced before the former one is removed, HEAD and the configuration
// too, which git does not.
func TestEveryFileOfANewCopyIsSynced(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	standby := newRepositories(t)
	synced := map[string]bool{}
	standby.OnSync(func(path string) { synced[filepath.Base(path)] = true })

	require.NoError(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }))

	for _, name := range []string{"HEAD", "config", "objects", "pack"} {
		require.True(t, synced[name], name)
	}
	var packs int
	for name := range synced {
		if strings.HasSuffix(name, ".pack") {
			packs++
		}
	}
	require.Positive(t, packs, "the pack's own file")
}

// A directory of a swap that cannot be synced is told: the renames may not last (B166).
func TestASwapWhoseDirectoryIsNotSyncedIsTold(t *testing.T) {
	t.Parallel()
	source := newCollection(t)
	url := copySource(t, source.repositories, source.project)
	standby := newRepositories(t)
	require.NoError(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }))
	directory := filepath.Dir(standby.Path(source.project))
	var told []string
	standby.OnSyncFailure(func(path string, _ error) { told = append(told, path) })
	refused := errors.New("no sync")
	standby.FailSyncsOf(directory, refused)

	require.ErrorIs(t, standby.Renew(t.Context(), source.project, url, func() error { return nil }), refused)

	require.Equal(t, []string{directory}, told)
}
