package hostshare_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
)

// A newest store that git cannot fetch into, after a power loss say, fails no later fetch: the
// commit goes into a new one (B146).
func TestADamagedNewestStoreIsHandedOver(t *testing.T) {
	t.Parallel()
	for name, damage := range map[string]func(t *testing.T, directory string){
		"an empty HEAD": func(t *testing.T, directory string) {
			require.NoError(t, os.Truncate(filepath.Join(directory, "HEAD"), 0))
		},
		"a broken shallow": func(t *testing.T, directory string) {
			require.NoError(t, os.WriteFile(filepath.Join(directory, "shallow"), []byte("broken\n"), 0o600))
		},
		"no configuration and no objects": func(t *testing.T, directory string) {
			require.NoError(t, os.Remove(filepath.Join(directory, "config")))
			require.NoError(t, os.RemoveAll(filepath.Join(directory, "objects")))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, "sha1")
			first := server.commit(map[string]string{"a.txt": "a\n"}, "")
			second := server.commit(map[string]string{"b.txt": "b\n"}, "")
			store := server.store(t)
			damaged, err := store.Fetch(t.Context(), server.project, "run", first)
			require.NoError(t, err)
			store.Unpin(server.project, "run")
			damage(t, damaged)

			next, err := store.Fetch(t.Context(), server.project, "again", second)

			require.NoError(t, err)
			require.NotEqual(t, damaged, next)
			requirePrepares(t, server, next, second)
			require.Equal(t, []string{filepath.Base(next)}, stores(t, next))
		})
	}
}

// A commit the server lacks is no fault of the store: it stays.
func TestAFailureOfTheSourceKeepsTheStore(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)
		directory, err := store.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)

		_, err = store.Fetch(t.Context(), server.project, "other", "0123456789012345678901234567890123456789")

		require.ErrorIs(t, err, hostshare.ErrCommitMissing)
		require.Equal(t, []string{filepath.Base(directory)}, stores(t, directory))
	})
}

// Which store a run reads is not read back from git: neither its own lost ref nor another
// generation past reading moves it or removes its store.
func TestARunKeepsItsStoreWhateverGitReads(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	store := server.store(t)
	hostshare.BoundStore(store, 1<<30, 20, 0)
	old, err := store.Fetch(t.Context(), server.project, "reading", first)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(filepath.Join(old, "refs", "pins", "reading", first), 0))

	next, err := store.Fetch(t.Context(), server.project, "other", second)

	require.NoError(t, err)
	require.DirExists(t, old)
	require.NoError(t, os.Truncate(filepath.Join(next, "HEAD"), 0))
	read, err := store.Source(t.Context(), server.project, "reading")
	require.NoError(t, err)
	require.Equal(t, old, read)
}

// A release runs no git and waits for no fetch, and removes the old store at its last reader; what
// an earlier removal left goes with it.
func TestAReleaseWaitsForNoFetch(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	directory := t.TempDir()
	hang, hanging := filepath.Join(directory, "hang"), filepath.Join(directory, "hanging")
	git := gitWrapper(t, `case " $* " in *" fetch "*) if test -e '`+hang+`'; then : >'`+hanging+`'; while test -e '`+hang+`'; do sleep 0.1; done; fi ;; esac`)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git = git })
	hostshare.BoundStore(store, 1<<30, 20, 0)
	old, err := store.Fetch(t.Context(), server.project, "reading", first)
	require.NoError(t, err)
	next, err := store.Fetch(t.Context(), server.project, "other", second)
	require.NoError(t, err)
	left := filepath.Join(filepath.Dir(old), ".replaced-left")
	require.NoError(t, os.Mkdir(left, 0o750))
	require.NoError(t, os.WriteFile(hang, nil, 0o600))
	third := server.commit(map[string]string{"c.txt": "c\n"}, "")
	fetched := make(chan error, 1)
	go func() {
		_, err := store.Fetch(t.Context(), server.project, "third", third)
		fetched <- err
	}()
	require.Eventually(t, func() bool { _, err := os.Stat(hanging); return err == nil }, 30*time.Second, 10*time.Millisecond)

	store.Unpin(server.project, "reading")
	require.NoError(t, store.RemoveUnread(t.Context()))

	require.NoDirExists(t, old)
	require.NoDirExists(t, left)
	require.DirExists(t, next, "the other run reads it")
	require.NoError(t, os.Remove(hang))
	require.NoError(t, <-fetched)
}

// The start fails for no damaged store: every older one goes, and the newest too when git cannot
// read it; a half-made one goes at once.
func TestAStartSurvivesDamagedStores(t *testing.T) {
	t.Parallel()
	for name, damaged := range map[string]struct {
		newest bool
		left   int
	}{"an older one": {newest: false, left: 1}, "the newest": {newest: true, left: 0}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, "sha1")
			first := server.commit(map[string]string{"a.txt": "a\n"}, "")
			second := server.commit(map[string]string{"b.txt": "b\n"}, "")
			earlier := server.store(t)
			hostshare.BoundStore(earlier, 1<<30, 20, 0)
			old, err := earlier.Fetch(t.Context(), server.project, "reading", first)
			require.NoError(t, err)
			next, err := earlier.Fetch(t.Context(), server.project, "other", second)
			require.NoError(t, err)
			broken := old
			if damaged.newest {
				broken = next
			}
			require.NoError(t, os.RemoveAll(filepath.Join(broken, "objects")))
			staged := filepath.Join(filepath.Dir(old), "."+server.project.String()+"-half")
			require.NoError(t, os.Mkdir(staged, 0o750))

			restarted := server.store(t)

			require.NoDirExists(t, staged)
			require.NoError(t, restarted.UnpinAllBut(t.Context(), func(string) bool { return false }))
			require.Len(t, stores(t, next), damaged.left)
			fetched, err := restarted.Fetch(t.Context(), server.project, "after", second)
			require.NoError(t, err)
			requirePrepares(t, server, fetched, second)
		})
	}
}

// A listing of the stores that fails is the fetch's failure, never taken for a project without one.
func TestAFailedListingIsPassedOn(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads every directory")
	}
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	directory, err := store.Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)
	listed := filepath.Dir(directory)
	require.NoError(t, os.Chmod(listed, 0o300))       //nolint:gosec // G302: searchable, not listable
	t.Cleanup(func() { _ = os.Chmod(listed, 0o750) }) //nolint:gosec // G302: the test's directory again

	_, err = store.Fetch(t.Context(), server.project, "other", commit)
	require.ErrorContains(t, err, "list the stores")
	_, err = store.Source(t.Context(), uuid.New(), "none")
	require.ErrorContains(t, err, "list the stores")
}

// A pack counts in the store it went into, though the fetch then left that store.
func TestAPackCountsInTheStoreItWentInto(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	once := filepath.Join(t.TempDir(), "once")
	registry := prometheus.NewRegistry()
	git := gitWrapper(t, `case " $* " in *" update-ref "*) if rm '`+once+`' 2>/dev/null; then exit 1; fi ;; esac`)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git, options.Registerer = git, registry })
	_, err := store.Fetch(t.Context(), server.project, "reading", first)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(once, nil, 0o600))

	_, err = store.Fetch(t.Context(), server.project, "other", second)

	require.NoError(t, err)
	require.InDelta(t, 3, gather(t, registry)["builder_agent_store_packs"], 0)
	require.Equal(t, map[string]float64{"broken": 1, "outgrown": 0}, handovers(t, registry))
	hostshare.BoundStore(store, 1<<30, 20, 0)
	_, err = store.Fetch(t.Context(), server.project, "outgrown", server.commit(map[string]string{"c.txt": "c\n"}, ""))
	require.NoError(t, err)
	require.Equal(t, map[string]float64{"broken": 1, "outgrown": 1}, handovers(t, registry))
}

// handovers are the hand-overs counted by their reason.
func handovers(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	counted := map[string]float64{}
	for _, family := range families {
		if family.GetName() == "builder_agent_store_handovers_total" {
			for _, metric := range family.GetMetric() {
				counted[metric.GetLabel()[0].GetValue()] = metric.GetCounter().GetValue()
			}
		}
	}
	return counted
}

// Every fetch keeps its objects as one pack though the store's configuration lost that: the bounds
// count packs.
func TestAFetchInstallsOnePackWhateverTheConfiguration(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	registry := prometheus.NewRegistry()
	store := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })
	directory, err := store.Fetch(t.Context(), server.project, "run", first)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, "config"), []byte("[core]\n\trepositoryformatversion = 0\n\tbare = true\n"), 0o600))

	_, err = store.Fetch(t.Context(), server.project, "other", second)

	require.NoError(t, err)
	require.InDelta(t, 2, gather(t, registry)["builder_agent_store_packs"], 0)
}

// The start counts the newest store again once it owns it: a git of a killed agent may have added
// to it since the stores were read.
func TestTheStartCountsWhatArrivedSinceItReadTheStores(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	earlier := server.store(t)
	_, err := earlier.Fetch(t.Context(), server.project, "run", first)
	require.NoError(t, err)
	registry := prometheus.NewRegistry()
	restarted := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })
	_, err = earlier.Fetch(t.Context(), server.project, "late", second)
	require.NoError(t, err)

	require.NoError(t, restarted.UnpinAllBut(t.Context(), func(string) bool { return false }))

	require.InDelta(t, 2, gather(t, registry)["builder_agent_store_packs"], 0)
}

// A replaced store that cannot be removed stays counted, across a restart too, is answered once and
// fails no later release, its own project's or another's; it goes once it can.
func TestAStoreThatCannotBeRemovedStaysCounted(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root removes from every directory")
	}
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	registry := prometheus.NewRegistry()
	store := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })
	hostshare.BoundStore(store, 1<<30, 20, 0)
	old, err := store.Fetch(t.Context(), server.project, "reading", first)
	require.NoError(t, err)
	_, err = store.Fetch(t.Context(), server.project, "other", second)
	require.NoError(t, err)
	locked := filepath.Join(old, "objects", "pack")
	require.NoError(t, os.Chmod(locked, 0o500)) //nolint:gosec // G302: nothing in it can be removed
	unlock := func() {
		left, err := filepath.Glob(filepath.Join(filepath.Dir(old), ".replaced-*", "objects", "pack"))
		require.NoError(t, err)
		for _, directory := range left {
			require.NoError(t, os.Chmod(directory, 0o750)) //nolint:gosec // G302: the test's directory again
		}
	}
	t.Cleanup(unlock)

	store.Unpin(server.project, "reading")

	require.Error(t, store.RemoveUnread(t.Context()))
	require.InDelta(t, 2, gather(t, registry)["builder_agent_store_packs"], 0, "still on the disk")
	store.Unpin(uuid.New(), "elsewhere")
	require.NoError(t, store.RemoveUnread(t.Context()), "answered once")
	restartedRegistry := prometheus.NewRegistry()
	server.storeWith(t, func(options *hostshare.Options) { options.Registerer = restartedRegistry })
	require.InDelta(t, 2, gather(t, restartedRegistry)["builder_agent_store_packs"], 0, "read at the start")

	unlock()
	require.NoError(t, store.RemoveUnread(t.Context()))
	require.InDelta(t, 1, gather(t, registry)["builder_agent_store_packs"], 0)
}

// A fetch whose supervisor is killed is no fault of the store: nothing is tried again beside what
// it may have left running.
func TestAKilledSupervisorHandsNothingOver(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	directory, err := server.store(t).Fetch(t.Context(), server.project, "run", first)
	require.NoError(t, err)
	killed := server.storeWith(t, func(options *hostshare.Options) { options.Supervisor = []string{"sh", "-c", "kill -9 $$"} })

	_, err = killed.Fetch(t.Context(), server.project, "other", second)

	require.Error(t, err)
	require.Equal(t, []string{filepath.Base(directory)}, stores(t, directory))
}
