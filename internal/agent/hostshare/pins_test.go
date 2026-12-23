package hostshare_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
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
		store.Unpin(server.project, "one")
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
					store.Unpin(server.project, pin)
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

// stores are the generations' directory names beside directory, sorted.
func stores(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(directory))
	require.NoError(t, err)
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// A store over its bounds hands over to an empty one though runs' pins read it: each keeps the
// store its pin is in until the pin is gone, and then that store is removed (B146).
func TestAStoreOverItsBoundsIsHandedOverWhileRunsReadIt(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		first := server.commit(map[string]string{"a.txt": "a\n"}, "")
		second := server.commit(map[string]string{"b.txt": "b\n"}, "")
		registry := prometheus.NewRegistry()
		store := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })
		hostshare.BoundStore(store, 1<<30, 20, 0) // any pack is one too many
		old, err := store.Fetch(t.Context(), server.project, "reading", first)
		require.NoError(t, err)

		next, err := store.Fetch(t.Context(), server.project, "other", second)

		require.NoError(t, err)
		require.NotEqual(t, old, next)
		require.Equal(t, next, store.GitDirectory(server.project))
		requirePrepares(t, server, old, first)
		requirePrepares(t, server, next, second)
		for pin, directory := range map[string]string{"reading": old, "other": next} {
			read, err := store.Source(t.Context(), server.project, pin)
			require.NoError(t, err)
			require.Equal(t, directory, read, pin)
		}
		require.InDelta(t, 2, gather(t, registry)["builder_agent_store_packs"], 0, "both are counted")

		store.Unpin(server.project, "reading")
		require.NoError(t, store.RemoveUnread(t.Context()))

		require.Equal(t, []string{filepath.Base(next)}, stores(t, next))
		require.InDelta(t, 1, gather(t, registry)["builder_agent_store_packs"], 0)
		store.Unpin(server.project, "other")
		require.DirExists(t, next, "the newest store stays without a pin")
		hit, err := store.Fetch(t.Context(), server.project, "hit", second)
		require.NoError(t, err)
		require.Equal(t, next, hit, "a commit the store has asks for no new one")
	})
}

// A commit both need is not shared: a caller of the new store fetches it again.
func TestACommitAnOldStoreHasIsFetchedIntoTheNewOne(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, sourceServer, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	store := server.store(t)
	hostshare.BoundStore(store, 1<<30, 20, 0)
	_, err := store.Fetch(t.Context(), server.project, "reading", first)
	require.NoError(t, err)
	_, err = store.Fetch(t.Context(), server.project, "other", second)
	require.NoError(t, err)
	hostshare.BoundStore(store, 1<<30, 20, 200)
	asked := server.remote.requests.Load()

	next, err := store.Fetch(t.Context(), server.project, "again", first)

	require.NoError(t, err)
	require.Greater(t, server.remote.requests.Load(), asked)
	requirePrepares(t, server, next, first)
}

// The sweep and the accounts span every generation an earlier agent left.
func TestAStartSweepsEveryGeneration(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	earlier := server.store(t)
	hostshare.BoundStore(earlier, 1<<30, 20, 0)
	_, err := earlier.Fetch(t.Context(), server.project, "reading", first)
	require.NoError(t, err)
	next, err := earlier.Fetch(t.Context(), server.project, "other", second)
	require.NoError(t, err)
	registry := prometheus.NewRegistry()
	restarted := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })
	require.InDelta(t, 2, gather(t, registry)["builder_agent_store_packs"], 0)

	require.NoError(t, restarted.UnpinAllBut(t.Context(), func(string) bool { return false }))

	require.Equal(t, []string{filepath.Base(next)}, stores(t, next))
	require.InDelta(t, 1, gather(t, registry)["builder_agent_store_packs"], 0)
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
		store.Unpin(server.project, "run")
	}

	require.Equal(t, []string{filepath.Base(directory)}, stores(t, directory), "nothing read the old one")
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
	store.Unpin(server.project, "run")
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
			store.Unpin(server.project, "run")
			damage(t, directory, commit)

			directory, err = store.Fetch(t.Context(), server.project, "again", commit)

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
	last := server.commit(map[string]string{"a.txt": "b\n", "c.txt": incompressible(t, 1<<10)}, "") // another size than small's pack
	first := server.store(t)
	var directory string
	var measures []string
	for _, commit := range []string{small, grown} {
		var err error
		directory, err = first.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		first.Unpin(server.project, "run")
		measures = append(measures, measure(t, directory))
	}
	require.Equal(t, measures[0], measures[1], "written once")
	restarted := server.store(t)
	hostshare.BoundStore(restarted, 1, 20, 200)

	next, err := restarted.Fetch(t.Context(), server.project, "run", last)

	require.NoError(t, err)
	require.NoDirExists(t, directory, "the store went")
	require.NotEqual(t, measures[0], measure(t, next), "the new store measured again")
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
	store.Unpin(server.project, "run")
	require.NoError(t, os.Remove(filepath.Join(directory, "builder-whole")))

	directory, err = store.Fetch(t.Context(), server.project, "run", second)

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

// A store a run's commit cannot be read from, a corrupt packed blob say, is left for a new one and
// the commit fetched again.
func TestAStoreThatCannotBeReadIsRepaired(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)
		directory, err := store.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		corruptBlobs(t, directory)

		require.NoError(t, store.Repair(t.Context(), server.project, "run", commit))

		damaged := directory
		directory = store.GitDirectory(server.project)
		require.NotEqual(t, damaged, directory)
		requirePrepares(t, server, directory, commit)
		require.Equal(t, "refs/pins/base/"+commit+"\nrefs/pins/run/"+commit,
			gitIn(t, directory, "for-each-ref", "--format=%(refname)", "refs/pins/"))
		store.Unpin(server.project, "run")
		require.NoError(t, store.RemoveUnread(t.Context()))
		require.Equal(t, []string{filepath.Base(directory)}, stores(t, directory))
	})
}

// A damaged store other runs read is left to them, and the run that found it gets the new one.
func TestADamagedStoreOthersReadIsHandedOver(t *testing.T) {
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

	require.NoError(t, store.Repair(t.Context(), server.project, "run", commit))

	next, err := store.Source(t.Context(), server.project, "run")
	require.NoError(t, err)
	require.NotEqual(t, directory, next)
	requirePrepares(t, server, next, commit)
	require.DirExists(t, directory, "the other run's pin is in it")
	require.NoError(t, store.Repair(t.Context(), server.project, "other", commit))
	require.Equal(t, []string{filepath.Base(next)}, stores(t, next), "the newest was taken, and nobody reads the old one")
	store.Unpin(server.project, "other")
	store.Unpin(server.project, "run")
	require.NoError(t, store.RemoveUnread(t.Context()))
	require.Equal(t, []string{filepath.Base(next)}, stores(t, next))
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

// corruptBlobs damages the content of every packed blob and leaves commits and trees: git lists
// every object and reads no file.
func corruptBlobs(t *testing.T, directory string) {
	t.Helper()
	indexes, err := filepath.Glob(filepath.Join(directory, "objects", "pack", "*.idx"))
	require.NoError(t, err)
	require.NotEmpty(t, indexes)
	damaged := 0
	for _, index := range indexes {
		pack := strings.TrimSuffix(index, ".idx") + ".pack"
		listing := runGit(t, directory, "", "verify-pack", "-v", index)
		content, err := os.ReadFile(pack) //nolint:gosec // G304: the test's store
		require.NoError(t, err)
		for line := range strings.SplitSeq(listing, "\n") {
			fields := strings.Fields(line) // id, type, size, size in the pack, offset
			if len(fields) < 5 || fields[1] != "blob" {
				continue
			}
			size, err := strconv.Atoi(fields[3])
			require.NoError(t, err)
			offset, err := strconv.Atoi(fields[4])
			require.NoError(t, err)
			for at := offset + 2; at < offset+size; at++ {
				content[at] ^= 0x55
			}
			damaged++
		}
		require.NoError(t, os.Chmod(pack, 0o600))
		require.NoError(t, os.WriteFile(pack, content, 0o600)) //nolint:gosec // G703: the test's store
	}
	require.NotZero(t, damaged)
}
