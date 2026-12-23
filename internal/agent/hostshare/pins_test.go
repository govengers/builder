package hostshare_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/testprocess"
)

// incompressible is size bytes of text a pack cannot shrink below half.
func incompressible(t *testing.T, size int) string {
	t.Helper()
	content := make([]byte, size/2)
	_, err := rand.Read(content)
	require.NoError(t, err)
	return hex.EncodeToString(content)
}

// The last commit fetched stays as the store's base after its run let it go, so the next commit
// brings only its difference (B146).
func TestTheNextCommitCostsOnlyItsDifference(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		big := incompressible(t, 1<<20)
		first := server.commit(map[string]string{"big.txt": big, "a.txt": "a\n"}, "")
		second := server.commit(map[string]string{"big.txt": big, "a.txt": "b\n"}, first)
		store := server.store(t)
		directory, err := store.Fetch(t.Context(), server.project, "one", first)
		require.NoError(t, err)
		require.NoError(t, store.Unpin(t.Context(), server.project, "one"))
		whole := directoryBytes(t, directory)

		_, err = store.Fetch(t.Context(), server.project, "two", second)

		require.NoError(t, err)
		require.Less(t, directoryBytes(t, directory)-whole, whole/20)
		requirePrepares(t, server, directory, second)
		require.Equal(t, "refs/pins/base/"+second+"\nrefs/pins/two/"+second,
			gitIn(t, directory, "for-each-ref", "--format=%(refname)", "refs/pins/"), "one base, the newest")
	})
}

// Many runs of one commit on a host are one fetch from the server, together or after the first let
// it go; a split run's parts, which ask for the commit a snapshot run's was made on, alike (B146).
func TestManyRunsOfOneCommitAskTheServerOnce(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, sourceServer, "sha1")
	base := server.commit(map[string]string{"a.txt": "a\n"}, "")
	snapshot := server.commit(map[string]string{"a.txt": "a\n", "b.txt": "b\n"}, base)
	store := server.store(t)
	together := func(prefix, commit string) {
		var group sync.WaitGroup
		failures := make([]error, 10)
		for index := range failures {
			group.Go(func() {
				pin := fmt.Sprintf("%s-%d", prefix, index)
				_, failures[index] = store.Fetch(t.Context(), server.project, pin, commit)
				if failures[index] == nil && index%2 == 0 {
					failures[index] = store.Unpin(t.Context(), server.project, pin)
				}
			})
		}
		group.Wait()
		for _, failure := range failures {
			require.NoError(t, failure)
		}
	}

	together("snapshot", snapshot)
	one := server.remote.requests.Load()
	require.Equal(t, int64(2), one, "one fetch: an advertisement and a request")
	together("part", base)

	require.Equal(t, 2*one, server.remote.requests.Load(), "one more for the parts' commit")
	requirePrepares(t, server, store.GitDirectory(server.project), base)
}

// A store over its bounds is replaced by an empty one, never while a run's pin reads it (B146).
func TestAStoreOverItsBoundsIsReplacedOnceNoRunReadsIt(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		first := server.commit(map[string]string{"a.txt": "a\n"}, "")
		second := server.commit(map[string]string{"b.txt": "b\n"}, "")
		third := server.commit(map[string]string{"c.txt": "c\n"}, "")
		registry := prometheus.NewRegistry()
		store := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })
		hostshare.BoundStore(store, 1<<30, 20, 0) // any pack is one too many
		directory, err := store.Fetch(t.Context(), server.project, "reading", first)
		require.NoError(t, err)

		_, err = store.Fetch(t.Context(), server.project, "other", second)

		require.NoError(t, err)
		requirePrepares(t, server, directory, first)

		require.NoError(t, store.Unpin(t.Context(), server.project, "reading"))
		require.NoError(t, store.Unpin(t.Context(), server.project, "other"))
		_, err = store.Fetch(t.Context(), server.project, "hit", second)
		require.NoError(t, err)
		gitIn(t, directory, "cat-file", "-e", first) // a commit the store has asks for no new one
		require.NoError(t, store.Unpin(t.Context(), server.project, "hit"))

		_, err = store.Fetch(t.Context(), server.project, "next", third)

		require.NoError(t, err)
		requirePrepares(t, server, directory, third)
		_, err = gitOutput(directory, "", nil, "cat-file", "-e", first)
		require.Error(t, err, "the old store went")
		left, err := os.ReadDir(filepath.Dir(directory))
		require.NoError(t, err)
		require.Len(t, left, 1)
		require.InDelta(t, 1, gather(t, registry)["builder_agent_store_packs"], 0)
	})
}

// A store's bytes are bounded by a multiple of a whole fetch.
func TestAStoreOverItsBytesIsReplaced(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	store := server.store(t)
	hostshare.BoundStore(store, 1, 2, 200)
	var commits []string
	var directory string
	for range 4 {
		commit := server.commit(map[string]string{"big.txt": incompressible(t, 1<<18)}, "")
		commits = append(commits, commit)
		var err error
		directory, err = store.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		require.NoError(t, store.Unpin(t.Context(), server.project, "run"))
	}

	// three whole fetches are over twice one: the fourth replaced them
	_, err := gitOutput(directory, "", nil, "cat-file", "-e", commits[0])
	require.Error(t, err)
	require.Less(t, directoryBytes(t, directory), int64(1<<19))
}

// An agent that ended between a replacement's rename and its removal leaves a directory the next
// start removes.
func TestAStartRemovesAReplacedStoreLeftBehind(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	left := filepath.Join(server.agentData, "agent", "git", ".replaced-4f9d")
	require.NoError(t, os.MkdirAll(filepath.Join(left, "objects", "pack"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(left, "objects", "pack", "pack-1.pack"), []byte("x"), 0o600))
	registry := prometheus.NewRegistry()

	server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })

	require.NoDirExists(t, left)
	require.Zero(t, gather(t, registry)["builder_agent_store_bytes"], "nothing of it is counted")
}

// The base is the store's own pin.
func TestTheBaseIsNoPinOfACaller(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)

	_, err := store.Fetch(t.Context(), server.project, "base", commit)
	require.ErrorContains(t, err, "is no pin of a caller")
	require.ErrorContains(t, store.Unpin(t.Context(), server.project, "base"), "is no pin of a caller")
}

// gitWrapper is a git that runs hook first; hook sees the arguments as "$*" between spaces.
func gitWrapper(t *testing.T, hook string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "git")
	testprocess.WriteExecutable(t, path, "#!/bin/sh\n"+hook+"\nexec git \"$@\"\n")
	return path
}

// A fetch that waited while another one's replacement was cancelled finds a store.
func TestACancelledReplacementFailsNoWaitingFetch(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	directory := t.TempDir()
	listing, making := filepath.Join(directory, "listing"), filepath.Join(directory, "making")
	slowList, hangInit := filepath.Join(directory, "slow-list"), filepath.Join(directory, "hang-init")
	git := gitWrapper(t, `case " $* " in
*" for-each-ref "*) if rm '`+slowList+`' 2>/dev/null; then : >'`+listing+`'; sleep 2; fi ;;
*" init "*) if rm '`+hangInit+`' 2>/dev/null; then : >'`+making+`'; exec sleep 60; fi ;;
esac`)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git = git })
	hostshare.BoundStore(store, 1<<30, 20, 0)
	_, err := store.Fetch(t.Context(), server.project, "run", first)
	require.NoError(t, err)
	require.NoError(t, store.Unpin(t.Context(), server.project, "run"))
	require.NoError(t, os.WriteFile(slowList, nil, 0o600))
	require.NoError(t, os.WriteFile(hangInit, nil, 0o600))
	exists := func(path string) func() bool {
		return func() bool { _, err := os.Stat(path); return err == nil }
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	replacing, waiting := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := store.Fetch(ctx, server.project, "replacing", second)
		replacing <- err
	}()
	require.Eventually(t, exists(listing), 30*time.Second, 10*time.Millisecond)
	go func() {
		_, err := store.Fetch(t.Context(), server.project, "waiting", second)
		waiting <- err
	}()
	require.Eventually(t, exists(making), 30*time.Second, 10*time.Millisecond)

	cancel()

	require.Error(t, <-replacing)
	require.NoError(t, <-waiting)
}

// A commit whose objects or base ref are lost is asked for again, into a new store.
func TestAStoreThatCannotPinIsFetchedAnew(t *testing.T) {
	t.Parallel()
	for name, damage := range map[string]func(t *testing.T, directory, commit string){
		"lost objects": func(t *testing.T, directory, _ string) {
			packs, err := os.ReadDir(filepath.Join(directory, "objects", "pack"))
			require.NoError(t, err)
			for _, pack := range packs {
				require.NoError(t, os.Remove(filepath.Join(directory, "objects", "pack", pack.Name())))
			}
		},
		"an empty base ref": func(t *testing.T, directory, commit string) {
			require.NoError(t, os.Truncate(filepath.Join(directory, "refs", "pins", "base", commit), 0))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			store := server.store(t)
			directory, err := store.Fetch(t.Context(), server.project, "run", commit)
			require.NoError(t, err)
			require.NoError(t, store.Unpin(t.Context(), server.project, "run"))
			damage(t, directory, commit)

			_, err = store.Fetch(t.Context(), server.project, "again", commit)

			require.NoError(t, err)
			requirePrepares(t, server, directory, commit)
		})
	}
}

// A commit asked for twice is pinned once, on a hit too.
func TestACommitAskedForTwiceIsPinnedOnce(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)

	for _, pin := range []string{"cold", "warm"} {
		_, err := store.Fetch(t.Context(), server.project, pin, commit, commit)
		require.NoError(t, err, pin)
	}
}

// A pin a git of a killed agent writes while the start sweeps is swept too: the sweep owns the
// store before it lists.
func TestTheSweepWaitsForTheStoreBeforeItListsItsPins(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	directory, err := store.Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)
	surviving, err := os.OpenFile(filepath.Join(directory, "builder-store.lock"), os.O_RDWR, 0) //nolint:gosec // G304: the test's store
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(surviving.Fd()), syscall.LOCK_EX))
	swept := make(chan error, 1)
	go func() { swept <- store.UnpinAllBut(t.Context(), func(string) bool { return false }) }()
	time.Sleep(500 * time.Millisecond) //nolint:forbidigo // a wait for a lock shows nothing to await
	gitIn(t, directory, "update-ref", "refs/pins/late/"+commit, commit)

	require.NoError(t, surviving.Close())

	require.NoError(t, <-swept)
	require.Equal(t, "refs/pins/base/"+commit, gitIn(t, directory, "for-each-ref", "--format=%(refname)", "refs/pins/"))
}

// The bound follows the store's first fetch, never a later pack, across a restart.
func TestTheBoundFollowsTheFirstFetch(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	small := server.commit(map[string]string{"a.txt": "a\n"}, "")
	grown := server.commit(map[string]string{"a.txt": "a\n", "big.txt": incompressible(t, 1<<18)}, small)
	last := server.commit(map[string]string{"a.txt": "b\n"}, "")
	first := server.store(t)
	var directory string
	var measures []string
	for _, commit := range []string{small, grown} {
		var err error
		directory, err = first.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		require.NoError(t, first.Unpin(t.Context(), server.project, "run"))
		measures = append(measures, measure(t, directory))
	}
	require.Equal(t, measures[0], measures[1], "written once")
	restarted := server.store(t)
	hostshare.BoundStore(restarted, 1, 20, 200)

	_, err := restarted.Fetch(t.Context(), server.project, "run", last)

	require.NoError(t, err)
	_, err = gitOutput(directory, "", nil, "cat-file", "-e", small)
	require.Error(t, err, "the store went")
	require.NotEqual(t, measures[0], measure(t, directory), "the new store measured again")
}

// A store without its measure, an older agent's, is replaced at its next fetch no run reads it at.
func TestAStoreWithoutItsMeasureIsReplaced(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	store := server.store(t)
	directory, err := store.Fetch(t.Context(), server.project, "run", first)
	require.NoError(t, err)
	require.NoError(t, store.Unpin(t.Context(), server.project, "run"))
	require.NoError(t, os.Remove(filepath.Join(directory, "builder-whole")))

	_, err = store.Fetch(t.Context(), server.project, "run", second)

	require.NoError(t, err)
	requirePrepares(t, server, directory, second)
	_, err = gitOutput(directory, "", nil, "cat-file", "-e", first)
	require.Error(t, err, "the store went")
	require.NotEmpty(t, measure(t, directory))
}

func measure(t *testing.T, directory string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(directory, "builder-whole")) //nolint:gosec // G304: the test's store
	require.NoError(t, err)
	return string(content)
}

// loseTree leaves the store the commit and none of its trees and blobs.
func loseTree(t *testing.T, directory, commit string) {
	t.Helper()
	object := runGit(t, directory, "", "cat-file", "commit", commit)
	packs := filepath.Join(directory, "objects", "pack")
	entries, err := os.ReadDir(packs)
	require.NoError(t, err)
	for _, entry := range entries {
		require.NoError(t, os.Remove(filepath.Join(packs, entry.Name())))
	}
	require.Equal(t, commit, strings.TrimSpace(runGit(t, directory, object, "hash-object", "-w", "-t", "commit", "--stdin")))
}

// A store that lacks objects of a commit only its run reads is replaced and fetched again; a
// complete one is left.
func TestAStoreThatLacksObjectsIsRepaired(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)
		directory, err := store.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		repaired, err := store.Repair(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		require.False(t, repaired, "complete")
		loseTree(t, directory, commit)

		repaired, err = store.Repair(t.Context(), server.project, "run", commit)

		require.NoError(t, err)
		require.True(t, repaired)
		requirePrepares(t, server, directory, commit)
		require.Equal(t, "refs/pins/base/"+commit+"\nrefs/pins/run/"+commit,
			gitIn(t, directory, "for-each-ref", "--format=%(refname)", "refs/pins/"))
	})
}

// While another run reads it, a damaged store is only marked; the next fetch no run reads it at
// replaces it, though the commit is a hit.
func TestADamagedStoreOthersReadIsReplacedOnceTheyAreGone(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	var directory string
	for _, pin := range []string{"run", "other"} {
		var err error
		directory, err = store.Fetch(t.Context(), server.project, pin, commit)
		require.NoError(t, err)
	}
	loseTree(t, directory, commit)

	repaired, err := store.Repair(t.Context(), server.project, "run", commit)

	require.ErrorIs(t, err, hostshare.ErrStoreDamaged)
	require.False(t, repaired)
	require.NoError(t, store.Unpin(t.Context(), server.project, "run"))
	require.NoError(t, store.Unpin(t.Context(), server.project, "other"))
	_, err = store.Fetch(t.Context(), server.project, "next", commit)
	require.NoError(t, err)
	requirePrepares(t, server, directory, commit)
}

// A store that cannot pin while a run reads it fails the fetch as damaged.
func TestAStoreThatCannotPinWhileARunReadsItIsDamaged(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	directory, err := store.Fetch(t.Context(), server.project, "reading", commit)
	require.NoError(t, err)
	packs, err := os.ReadDir(filepath.Join(directory, "objects", "pack"))
	require.NoError(t, err)
	for _, pack := range packs {
		require.NoError(t, os.Remove(filepath.Join(directory, "objects", "pack", pack.Name())))
	}

	_, err = store.Fetch(t.Context(), server.project, "again", commit)

	require.ErrorIs(t, err, hostshare.ErrStoreDamaged)
	require.FileExists(t, filepath.Join(directory, "builder-broken"))
}

// The stores are read when the agent holds its directory, not at New: what another agent fetched in
// between counts.
func TestTheStoresAreReadAtLoad(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	registry := prometheus.NewRegistry()
	standby, err := hostshare.New(&hostshare.Options{DataDirectory: server.agentData, Home: t.TempDir(), Registerer: registry, Namespace: "builder"})
	require.NoError(t, err)
	_, err = server.store(t).Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)

	require.NoError(t, standby.Load())

	require.InDelta(t, 1, gather(t, registry)["builder_agent_store_packs"], 0)
}

// A data directory whose name is a glob's pattern is swept itself, and no directory it matches.
func TestAStartSweepsItsOwnDataDirectoryLiterally(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	parent := t.TempDir()
	own := filepath.Join(parent, "data[1]", "agent", "git", ".replaced-own")
	sibling := filepath.Join(parent, "data1", "agent", "git", ".replaced-sibling")
	require.NoError(t, os.MkdirAll(own, 0o750))
	require.NoError(t, os.MkdirAll(sibling, 0o750))

	server.storeWith(t, func(options *hostshare.Options) { options.DataDirectory = filepath.Join(parent, "data[1]") })

	require.NoDirExists(t, own)
	require.DirExists(t, sibling)
}

// A pack that arrived counts though its pins failed.
func TestAnInstalledPackCountsThoughItsPinsFail(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	registry := prometheus.NewRegistry()
	git := gitWrapper(t, `case " $* " in *" update-ref "*) exit 1 ;; esac`)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git, options.Registerer = git, registry })

	_, err := store.Fetch(t.Context(), server.project, "run", commit)

	require.Error(t, err)
	require.InDelta(t, 1, gather(t, registry)["builder_agent_store_packs"], 0)
}
