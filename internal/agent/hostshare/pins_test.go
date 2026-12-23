package hostshare_test

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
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
