package execute_test

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
)

// removeAll removes everything listed, the longest unused first, and answers how many went.
func removeAll(t *testing.T, unused execute.Unused, err error) int {
	t.Helper()
	require.NoError(t, err)
	require.Empty(t, unused.Unreadable)
	slices.SortFunc(unused.Removables, func(left, right execute.Removable) int { return left.Used().Compare(right.Used()) })
	went := 0
	for _, removable := range unused.Removables {
		removed, err := removable.Remove(t.Context())
		require.NoError(t, err)
		if removed {
			went++
		}
	}
	return went
}

// project is a project whose directory of caches the test fills itself.
type project struct {
	id        uuid.UUID
	directory string
}

// own is the agent's own project.
func (a cachedAgent) own() project {
	return project{id: a.project, directory: filepath.Join(a.data, "cache", a.project.String())}
}

func (a cachedAgent) other(t *testing.T) project {
	t.Helper()
	id := uuid.New()
	return project{id: id, directory: filepath.Join(a.data, "cache", id.String())}
}

// download writes a file of a cache of downloads last used at used and answers the cache's directory.
func (p project) download(t *testing.T, name string, used time.Time) string {
	t.Helper()
	directory := filepath.Join(p.directory, name)
	require.NoError(t, os.MkdirAll(filepath.Join(directory, "example.com"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "example.com", "module.go"), []byte("x"), 0o600))
	require.NoError(t, os.Chtimes(directory, used, used))
	return directory
}

// entry writes an entry of a build cache last used at used.
func (p project) entry(t *testing.T, name string, used time.Time) string {
	t.Helper()
	path := filepath.Join(p.directory, model.ImageCachesDirName, model.ImageCacheName(cachedDigests["golang:new"]), "go-build", name, name+"-d")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))
	require.NoError(t, os.Chtimes(path, used, used))
	return path
}

// Under the floor every cache no sandbox mounts is offered, however shortly unused: a project
// nothing mounts whole, of a project in use its unmounted images. What a sandbox mounts and that
// project's downloads are not.
func TestEveryCacheNoRunUsesIsOffered(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	running := agent.execute(t, "golang:new")
	require.NoError(t, agent.execute(t, "golang:old").Release(t.Context()))
	idle := agent.other(t)
	idle.entry(t, "aa", time.Now())
	idle.download(t, "go-mod", time.Now())
	download := filepath.Join(agent.data, "cache", agent.project.String(), "go-mod")

	unused, err := agent.executor.UnusedCaches()

	require.Equal(t, 2, removeAll(t, unused, err))
	require.NoDirExists(t, idle.directory)
	require.NoDirExists(t, agent.imageCaches("golang:old"))
	require.DirExists(t, agent.imageCaches("golang:new"), "a running sandbox mounts it")
	require.DirExists(t, download)
	unused, err = agent.executor.UnusedCaches()
	require.Zero(t, removeAll(t, unused, err), "nothing is left, however full the disk stays")
	require.NoError(t, running.Release(t.Context()))
}

// Piece by piece only what is unused for an hour is offered, with its blocks: entries of image
// caches and downloads, each cache of downloads whole and by its own last use.
func TestEntriesAndDownloadsAreOfferedAfterAnHour(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	idle, now := agent.other(t), time.Now()
	oldest := idle.entry(t, "aa", now.Add(-72*time.Hour))
	young := idle.entry(t, "bb", now.Add(-30*time.Minute))
	modules := idle.download(t, "go-mod", now.Add(-48*time.Hour))
	packages := idle.download(t, "bun", now.Add(-30*time.Minute))

	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	var total int64
	for _, removable := range unused.Removables {
		total += removable.Bytes()
	}
	require.Equal(t, 2*block(t), total)
	require.Equal(t, 2, removeAll(t, unused, nil))
	require.NoFileExists(t, oldest)
	require.NoDirExists(t, modules)
	require.FileExists(t, young)
	require.DirExists(t, packages)
}

// What a sandbox mounts is offered to no cleanup, old or not, so it is in no sum either; and what
// one takes between the listing and the removal stays.
func TestNothingASandboxMountsGoes(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	now := time.Now()
	entry := agent.entry(t, "golang:new", "golangci-lint/aa/aa-d", now.Add(-4*time.Hour))
	own := agent.own()
	download := own.download(t, "go-mod", now.Add(-4*time.Hour))
	entries, err := agent.executor.UnusedEntries(t.Context(), now)
	require.NoError(t, err)
	require.Len(t, entries.Removables, 2)
	caches, err := agent.executor.UnusedCaches()
	require.NoError(t, err)
	require.Len(t, caches.Removables, 1)

	running := agent.execute(t, "golang:new")

	require.Zero(t, removeAll(t, entries, nil))
	require.Zero(t, removeAll(t, caches, nil))
	listed, err := agent.executor.UnusedEntries(t.Context(), now)
	require.NoError(t, err)
	require.Empty(t, listed.Removables)
	require.NoError(t, running.Release(t.Context()))
	require.Zero(t, removeAll(t, caches, nil), "the project was used since the listing")
	require.FileExists(t, entry)
	require.DirExists(t, download)
}

// What was used between the listing and the removal has a new time and stays, though no sandbox
// mounts it any more: an entry, a cache of downloads and an image's caches.
func TestWhatWasUsedSinceTheListingStays(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	running := agent.execute(t, "golang:new") // so the other image's caches are offered by themselves
	require.NoError(t, agent.execute(t, "golang:old").Release(t.Context()))
	agent.usedAgo(t, "golang:old", 48*time.Hour)
	idle, now := agent.other(t), time.Now()
	entry := idle.entry(t, "aa", now.Add(-48*time.Hour))
	download := idle.download(t, "go-mod", now.Add(-48*time.Hour))
	unused, err := agent.executor.UnusedEntries(t.Context(), now)
	require.NoError(t, err)
	require.Len(t, unused.Removables, 2)
	caches, err := agent.executor.UnusedCaches()
	require.NoError(t, err)
	unused.Add(caches)
	used := time.Now()
	for _, path := range []string{entry, download, agent.imageCaches("golang:old")} {
		require.NoError(t, os.Chtimes(path, used, used))
	}

	require.Zero(t, removeAll(t, unused, nil))

	require.FileExists(t, entry)
	require.DirExists(t, download)
	require.DirExists(t, agent.imageCaches("golang:old"))
	require.NoError(t, running.Release(t.Context()))
}

// A cache of downloads was last used when a sandbox last mounted it. That another one went, which
// changes the project's directory, is no use.
func TestRemovingOneDownloadMakesNoOtherYounger(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	idle, tenDays := agent.other(t), time.Now().Add(-240*time.Hour)
	modules := idle.download(t, "go-mod", tenDays)
	packages := idle.download(t, "bun", tenDays)

	for range 2 {
		unused, err := agent.executor.UnusedEntries(t.Context(), time.Now())
		require.NoError(t, err)
		require.NotEmpty(t, unused.Removables)
		removed, err := unused.Removables[0].Remove(t.Context())
		require.NoError(t, err)
		require.True(t, removed)
	}

	require.NoDirExists(t, modules)
	require.NoDirExists(t, packages)
}

// What cannot be read is reported and passed over, whether an entry's directory or a download's,
// and the others are offered all the same.
func TestWhatCannotBeReadIsPassedOver(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	idle, now := agent.other(t), time.Now()
	lock := func(directory string) {
		require.NoError(t, os.Chmod(directory, 0))
		t.Cleanup(func() { _ = os.Chmod(directory, 0o700) }) //nolint:gosec // G302: the test's own directory
	}
	old := idle.entry(t, "bb", now.Add(-48*time.Hour))
	lock(filepath.Dir(idle.entry(t, "00", now.Add(-48*time.Hour))))
	modules := idle.download(t, "go-mod", now.Add(-48*time.Hour))
	lock(modules)

	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	require.Len(t, unused.Unreadable, 2)
	for _, failure := range unused.Unreadable {
		require.ErrorIs(t, failure, fs.ErrPermission)
	}
	require.Equal(t, 1, removeAll(t, execute.Unused{Removables: unused.Removables}, nil))
	require.NoFileExists(t, old)
	require.DirExists(t, modules)
}

// A listing that runs out of its time answers what it found beside the error.
func TestACutListingSaysSo(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	agent.other(t).entry(t, "aa", time.Now().Add(-48*time.Hour))
	ended, end := context.WithCancel(t.Context())
	end()

	_, err := agent.executor.UnusedEntries(ended, time.Now())

	require.ErrorIs(t, err, context.Canceled)
}

// spent is a context that ends after its Err was asked so many times.
type spent struct {
	context.Context //nolint:containedctx // it is one itself
	asked           int
	asking          func() // runs at every question, when set
}

func (s *spent) Err() error {
	if s.asking != nil {
		s.asking()
	}
	if s.asked--; s.asked < 0 {
		return context.DeadlineExceeded
	}
	return nil
}

// cutOnce makes a listing in parts as small as they can be until what it found is reached, before its
// end.
func (a cachedAgent) cutOnce(t *testing.T, now time.Time, reached func(found []execute.Removable) bool) []execute.Removable {
	t.Helper()
	for {
		unused, err := a.executor.UnusedEntries(&spent{Context: t.Context(), asked: 1}, now)
		require.Error(t, err)
		if reached(unused.Removables) {
			return unused.Removables
		}
	}
}

// entriesOf counts the entries of image caches among found.
func entriesOf(found []execute.Removable) int {
	entries := 0
	for _, removable := range found {
		if _, is := removable.(*imagecache.IdleEntry); is {
			entries++
		}
	}
	return entries
}

// A listing that is cut short answers what it found so far, and the next goes on with it: all of
// the caches come to their turn, however little each call reads, and count together. What went or is
// mounted by now is not in the whole one.
func TestACutListingIsGoneOnWith(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	twoDays := now.Add(-48 * time.Hour)
	own := agent.own()
	projects := []project{agent.other(t), agent.other(t), own}
	var others []string // what no sandbox will mount
	for _, project := range projects {
		written := []string{project.entry(t, "aa", twoDays), project.entry(t, "bb", twoDays), project.download(t, "go-mod", twoDays)}
		if project != own {
			others = append(others, written...)
		}
	}
	listed := func() ([]execute.Removable, error) {
		unused, err := agent.executor.UnusedEntries(&spent{Context: t.Context(), asked: 1}, now)
		require.Empty(t, unused.Unreadable)
		return unused.Removables, err
	}

	cuts, most := 0, 0
	var found []execute.Removable
	for {
		var err error
		found, err = listed()
		require.GreaterOrEqual(t, len(found), most, "what was found stays")
		most = len(found)
		if err == nil {
			break
		}
		require.ErrorIs(t, err, context.DeadlineExceeded)
		cuts++
	}
	require.Greater(t, cuts, 9, "each call read a directory")
	require.Len(t, found, 9)

	for found = nil; len(found) < 4; {
		found, _ = listed()
	}
	require.Equal(t, 4, removeAll(t, execute.Unused{Removables: found}, nil), "entries and downloads")
	var err error
	running := agent.execute(t, "golang:new") // mounts what its project has
	for err = context.DeadlineExceeded; err != nil; {
		found, err = listed()
	}
	require.NotEmpty(t, found)
	others = slices.DeleteFunc(others, func(path string) bool { _, err := os.Lstat(path); return err != nil })
	require.Len(t, found, len(others), "without what went and what is mounted")
	require.NoError(t, running.Release(t.Context()))
}

// What a sandbox used and left between two parts of a listing is young: the whole one has it no more.
// What it left alone in the same caches still does.
func TestWhatWasUsedSinceTheCutIsNoLongerListed(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	twoDays := now.Add(-48 * time.Hour)
	own := agent.own()
	used, left := own.entry(t, "aa", twoDays), own.entry(t, "bb", twoDays)
	own.download(t, "go-mod", twoDays)
	own.download(t, "bun", twoDays)
	agent.cutOnce(t, now, func(found []execute.Removable) bool { return len(found) >= 3 })

	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	require.NoError(t, os.Chtimes(used, time.Now(), time.Now()))
	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	require.Len(t, unused.Removables, 1, "the entry the sandbox did not use")
	require.Equal(t, 1, removeAll(t, unused, nil))
	require.FileExists(t, used)
	require.NoFileExists(t, left)
}

// A listing ends within a directory too, however many files it has, and goes on behind the last one.
func TestACutListingGoesOnWithinADirectory(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	first := agent.other(t).entry(t, "aa", now.Add(-48*time.Hour))
	const files = 50
	for number := range files - 1 {
		name := filepath.Join(filepath.Dir(first), fmt.Sprintf("%d-d", number))
		require.NoError(t, os.WriteFile(name, []byte("x"), 0o600))
		require.NoError(t, os.Chtimes(name, now.Add(-48*time.Hour), now.Add(-48*time.Hour)))
	}

	most, calls := 0, 0
	for err := context.DeadlineExceeded; err != nil; calls++ {
		var unused execute.Unused
		unused, err = agent.executor.UnusedEntries(&spent{Context: t.Context(), asked: 10}, now)
		require.LessOrEqual(t, len(unused.Removables), most+10)
		most = len(unused.Removables)
	}

	require.Equal(t, files, most)
	require.GreaterOrEqual(t, calls, files/10)
}

// What cannot be read is said by the part of the listing that met it: the caches may be mounted by
// the next.
func TestACutListingSaysWhatItCouldNotRead(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	own := agent.own()
	modules := own.download(t, "go-mod", now)
	locked := filepath.Join(modules, "example.com", "locked") // the last by name is read first
	require.NoError(t, os.Mkdir(filepath.Join(modules, "example.com", "another"), 0o750))
	require.NoError(t, os.Mkdir(locked, 0))
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) }) //nolint:gosec // G302: the test's own directory
	require.NoError(t, os.Chtimes(modules, now.Add(-48*time.Hour), now.Add(-48*time.Hour)))

	unused, err := agent.executor.UnusedEntries(&spent{Context: t.Context(), asked: 4}, now) // two directories, a file, the locked one
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, unused.Unreadable, 1)
	require.ErrorIs(t, unused.Unreadable[0], fs.ErrPermission)

	running := agent.execute(t, "golang:new")
	unused, err = agent.executor.UnusedEntries(t.Context(), now)
	require.NoError(t, err)
	require.Empty(t, unused.Unreadable)
	require.NoError(t, running.Release(t.Context()))
}

// What another cleanup took between two parts of a listing is looked at again before the listing is
// whole, for as many parts as that takes, and counts no longer then.
func TestAListingLooksAgainWhereACleanupWas(t *testing.T) {
	t.Parallel()
	agent, now := newBoundedAgent(t, 2*block(t)), time.Now()
	idle := agent.other(t)
	oldest := idle.entry(t, "aa", now.Add(-72*time.Hour))
	for _, name := range []string{"bb", "cc"} {
		idle.entry(t, name, now.Add(-48*time.Hour))
	}
	idle.download(t, "go-mod", now.Add(-48*time.Hour)) // still to be read when the entries are listed
	listed := func(asked int) (execute.Unused, error) {
		return agent.executor.UnusedEntries(&spent{Context: t.Context(), asked: asked}, now)
	}
	agent.cutOnce(t, now, func(found []execute.Removable) bool { return len(found) >= 3 })

	_, err := agent.executor.BoundCaches(t.Context(), now)
	require.NoError(t, err)
	require.NoFileExists(t, oldest)
	var unused execute.Unused
	for err = context.DeadlineExceeded; err != nil; {
		unused, err = listed(1)
		if err != nil {
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}
	}

	require.Len(t, unused.Removables, 2, "the entry the bound left and the download")
	require.Equal(t, 2, removeAll(t, unused, nil))
}

// An entry that cannot be looked at again is said and no longer offered.
func TestAnEntryThatCannotBeLookedAtAgainIsSaid(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	own := agent.own()
	own.entry(t, "aa", now.Add(-48*time.Hour))
	first := filepath.Dir(own.entry(t, "bb", now.Add(-48*time.Hour))) // the last by name is read first
	agent.cutOnce(t, now, func(found []execute.Removable) bool { return len(found) >= 1 })
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	require.NoError(t, os.Chmod(first, 0))
	t.Cleanup(func() { _ = os.Chmod(first, 0o700) }) //nolint:gosec // G302: the test's own directory

	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	require.Len(t, unused.Removables, 1, "the one read since")
	require.Len(t, unused.Unreadable, 1)
	require.ErrorIs(t, unused.Unreadable[0], fs.ErrPermission)
}

// So is a cache of downloads.
func TestADownloadThatCannotBeLookedAtAgainIsSaid(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	own := agent.own()
	own.download(t, "go-mod", now.Add(-48*time.Hour))
	own.download(t, "bun", now.Add(-48*time.Hour))
	agent.cutOnce(t, now, func(found []execute.Removable) bool { return len(found) >= 1 })
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	require.NoError(t, os.Chmod(own.directory, 0))
	t.Cleanup(func() { _ = os.Chmod(own.directory, 0o700) }) //nolint:gosec // G302: the test's own directory

	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	require.Empty(t, unused.Removables)
	require.Len(t, unused.Unreadable, 2, "the listed one and the one still to be read")
}

// What a sandbox mounts while others are looked at again is not answered either; of what one used
// and left by then, what it left alone is, after another look.
func TestWhatIsTakenDuringTheLooksIsNotAnswered(t *testing.T) {
	t.Parallel()
	for name, leaves := range map[string]bool{"mounted": false, "used and left": true} {
		answered := map[bool]int{false: 0, true: 1}[leaves] // of the used project: its entry, not its downloads
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			agent, now := newCachedAgent(t), time.Now()
			twoDays := now.Add(-48 * time.Hour)
			other := agent // of another project, whose entries have to be looked at again
			other.project = uuid.New()
			const looks = 8
			for _, own := range []project{agent.own(), other.own()} {
				own.entry(t, "aa", twoDays)
				own.download(t, "go-mod", twoDays)
			}
			for number := range looks - 1 {
				other.own().entry(t, fmt.Sprintf("b%d", number), twoDays)
			}
			agent.cutOnce(t, now, func(found []execute.Removable) bool { return entriesOf(found) == looks+1 })
			require.NoError(t, other.execute(t, "golang:new").Release(t.Context()))
			questions := 0
			take := func() {
				if questions++; questions != looks { // the walk's few are past then
					return
				}
				running := agent.execute(t, "golang:new")
				if leaves {
					require.NoError(t, running.Release(t.Context()))
				}
			}

			unused, err := agent.executor.UnusedEntries(&spent{Context: t.Context(), asked: 1000, asking: take}, now)

			require.NoError(t, err)
			require.Greater(t, questions, looks)
			require.Len(t, unused.Removables, looks+answered)
		})
	}
}

// While another cleanup has the caches claimed, an entry it took may still be listed: the listing
// waits for its end and looks again, with the time it has.
func TestAListingWaitsForACleanupBeside(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	idle := agent.other(t)
	taken := idle.entry(t, "aa", now.Add(-48*time.Hour))
	idle.entry(t, "bb", now.Add(-48*time.Hour))
	done, claimed := execute.ClaimEviction(agent.executor, idle.id, model.ImageCacheName(cachedDigests["golang:new"]))
	require.True(t, claimed)

	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := agent.executor.UnusedEntries(short, now)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the claim is still held")

	require.NoError(t, os.Remove(taken))
	time.AfterFunc(100*time.Millisecond, done)
	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	require.Len(t, unused.Removables, 1, "without the one the cleanup took")
}

// What an earlier part found is looked at again though nobody used it since: a cache of downloads
// that cannot be reached by then is said, and counts no longer.
func TestADownloadOutOfReachByThenIsSaid(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	idle := agent.other(t)
	idle.download(t, "go-mod", now.Add(-48*time.Hour))
	idle.download(t, "bun", now.Add(-48*time.Hour))
	agent.cutOnce(t, now, func(found []execute.Removable) bool { return len(found) >= 1 })
	require.NoError(t, os.Chmod(idle.directory, 0))
	t.Cleanup(func() { _ = os.Chmod(idle.directory, 0o700) }) //nolint:gosec // G302: the test's own directory

	unused, err := agent.executor.UnusedEntries(t.Context(), now)

	require.NoError(t, err)
	require.Empty(t, unused.Removables)
	require.Len(t, unused.Unreadable, 2, "the listed one and the one still to be read")
}

// What goes whole counts in no listing that was cut before.
func TestAListingEndsWithTheCachesItRead(t *testing.T) {
	t.Parallel()
	agent, now := newCachedAgent(t), time.Now()
	for range 2 {
		agent.other(t).entry(t, "aa", now.Add(-48*time.Hour))
	}
	var found execute.Unused
	for len(found.Removables) == 0 {
		found, _ = agent.executor.UnusedEntries(&spent{Context: t.Context(), asked: 1}, now)
	}

	caches, err := agent.executor.UnusedCaches()
	require.Equal(t, 2, removeAll(t, caches, err))

	left, err := agent.executor.UnusedEntries(t.Context(), now)
	require.NoError(t, err)
	require.Empty(t, left.Removables)
}

// The removals of what was interrupted end with their pass, at the next one.
func TestInterruptedRemovalsAreTakenUpWithinTheirTime(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	left := filepath.Join(agent.data, "cache", ".removing-left")
	require.NoError(t, os.MkdirAll(left, 0o750))
	ended, end := context.WithCancel(t.Context())
	end()

	require.ErrorIs(t, agent.executor.RemoveLeftCaches(ended), context.Canceled)
	require.DirExists(t, left)
}

// What an interrupted removal moved aside goes, wherever it lies; a removal under way is left to
// the task that makes it.
func TestOnlyInterruptedRemovalsAreTakenUp(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	idle := agent.other(t)
	idle.entry(t, "aa", time.Now())
	var left []string
	for _, parent := range []string{filepath.Join(agent.data, "cache"), idle.directory, filepath.Join(idle.directory, model.ImageCachesDirName)} {
		directory := filepath.Join(parent, ".removing-left")
		require.NoError(t, os.MkdirAll(filepath.Join(directory, "images"), 0o750))
		left = append(left, directory)
	}
	underWay := idle.download(t, "go-mod", time.Now())

	require.NoError(t, execute.Discard(agent.executor, idle.directory, "go-mod", func() {
		require.NoError(t, agent.executor.RemoveLeftCaches(t.Context()))
		aside, err := filepath.Glob(filepath.Join(idle.directory, ".removing-go-mod-*"))
		require.NoError(t, err)
		require.Len(t, aside, 1, "its own task removes it")
	}))

	for _, directory := range left {
		require.NoDirExists(t, directory)
	}
	require.NoDirExists(t, underWay)
	aside, err := filepath.Glob(filepath.Join(idle.directory, ".removing-*"))
	require.NoError(t, err)
	require.Empty(t, aside)
}

// Every sandbox marks the downloads it mounts as used.
func TestASandboxMarksItsDownloads(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	own := agent.own()
	directory := own.download(t, "go-mod", time.Now().Add(-48*time.Hour))

	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))

	information, err := os.Stat(directory)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), information.ModTime(), time.Minute)
}
