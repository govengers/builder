package hostshare_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/workspace"
)

func TestAFetchPinsItsCommitsWithEveryTreeAndBlob(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, format)
			root := server.commit(map[string]string{"a.txt": "a\n", "dir/b.txt": "b\n"}, "")
			child := server.commit(map[string]string{"a.txt": "changed\n", "dir/b.txt": "b\n", "dir/c.txt": "c\n"}, root)
			store := server.store(t)

			gitDirectory, err := store.Fetch(t.Context(), server.project, "run-1", child)

			require.NoError(t, err)
			require.Equal(t, store.GitDirectory(server.project), gitDirectory)
			require.Equal(t, child, gitIn(t, gitDirectory, "rev-parse", "refs/pins/run-1/"+child))
			requirePrepares(t, server, gitDirectory, child)
			require.Error(t, exec.CommandContext(t.Context(), "git", "--git-dir="+gitDirectory, "cat-file", "-e", root).Run(), "not its history: depth 1")
		})
	}
}

// Shallow fetches build on each other: a later fetch of a fetched commit's child or parent, and
// two at once, each leave their commits complete.
func TestShallowFetchesOfRelatedCommitsStayComplete(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	parent := server.commit(map[string]string{"a.txt": "0\n", "keep.txt": "keep\n"}, "")
	middle := server.commit(map[string]string{"a.txt": "1\n", "keep.txt": "keep\n"}, parent)
	child := server.commit(map[string]string{"a.txt": "2\n", "keep.txt": "keep\n", "new.txt": "new\n"}, middle)
	store := server.store(t)

	_, err := store.Fetch(t.Context(), server.project, "first", middle)
	require.NoError(t, err)
	for name, commit := range map[string]string{"its child": child, "its parent": parent} {
		gitDirectory, err := store.Fetch(t.Context(), server.project, "later", commit)
		require.NoError(t, err, name)
		requirePrepares(t, server, gitDirectory, commit)
	}

	other := newServer(t, "sha1")
	former := other.commit(map[string]string{"shared.txt": "shared\n", "a.txt": "a\n"}, "")
	latter := other.commit(map[string]string{"shared.txt": "shared\n", "b.txt": "b\n"}, former)
	both := other.store(t)
	var group sync.WaitGroup
	failures := make([]error, 2)
	for index, commit := range []string{former, latter} {
		group.Go(func() {
			_, failures[index] = both.Fetch(t.Context(), other.project, fmt.Sprintf("at-once-%d", index), commit)
		})
	}
	group.Wait()
	require.NoError(t, failures[0])
	require.NoError(t, failures[1])
	for _, commit := range []string{former, latter} {
		requirePrepares(t, other, both.GitDirectory(other.project), commit)
	}
}

// Unpin removes one pin's refs; another pin's objects stay whole, shared or not.
func TestUnpinKeepsAnotherPinsObjects(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"shared.txt": "shared\n", "a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"shared.txt": "shared\n", "b.txt": "b\n"}, "")
	store := server.store(t)
	gitDirectory, err := store.Fetch(t.Context(), server.project, "sandbox-a", first)
	require.NoError(t, err)
	_, err = store.Fetch(t.Context(), server.project, "sandbox-b", second)
	require.NoError(t, err)

	require.NoError(t, store.Unpin(t.Context(), server.project, "sandbox-a"))

	require.Empty(t, gitIn(t, gitDirectory, "for-each-ref", "refs/pins/sandbox-a/"))
	require.Equal(t, second, gitIn(t, gitDirectory, "rev-parse", "refs/pins/sandbox-b/"+second))
	requirePrepares(t, server, gitDirectory, second)
	require.NoError(t, store.Unpin(t.Context(), server.project, "sandbox-a"), "unpinning twice is harmless")
	require.NoError(t, store.Unpin(t.Context(), uuid.New(), "never-fetched"))
}

func TestAFetchNamesWhatFailed(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)

	_, err := store.Fetch(t.Context(), uuid.New(), "run", strings.Repeat("a", 40))
	require.ErrorIs(t, err, hostshare.ErrNoRepository)

	_, err = store.Fetch(t.Context(), server.project, "run", strings.Repeat("b", 40))
	require.ErrorIs(t, err, hostshare.ErrCommitMissing)

	_, err = store.Fetch(t.Context(), server.project, "../escape", strings.Repeat("b", 40))
	require.ErrorContains(t, err, "is no pin")
	_, err = store.Fetch(t.Context(), server.project, "run", "HEAD")
	require.ErrorContains(t, err, "is no commit id")

	withoutLocks := newServer(t, "sha1")
	commit := withoutLocks.commit(map[string]string{"a.txt": "a\n"}, "")
	require.NoError(t, os.Remove(filepath.Join(withoutLocks.repository, "builder-collection.lock")))
	_, err = withoutLocks.store(t).Fetch(t.Context(), withoutLocks.project, "run", commit)
	require.ErrorContains(t, err, "builder-collection.lock")
}

// A collection that holds the repository's lock exclusively keeps a fetch waiting until its
// context ends, and says so; a finished fetch holds nothing (B117 (6)).
func TestAFetchWaitsForACollectionAndHoldsNothingAfterwards(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	_, err := store.Fetch(t.Context(), server.project, "first", commit) // the store exists: the wait below is the lock's alone
	require.NoError(t, err)
	server.requireLockFree(t)
	collection := server.lockExclusively(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err = store.Fetch(ctx, server.project, "run", commit)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "the lock was held")
	require.NoError(t, collection.Close())
	_, err = store.Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)
	server.requireLockFree(t)
}

// A fetch that hangs is killed by its timeout process; a canceled one by its context; a panic
// kills it before it goes on. In each case no process of it holds the server's lock afterwards.
func TestAFetchThatDoesNotEndLeavesNoProcess(t *testing.T) {
	t.Parallel()
	hanging := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\ncase \" $* \" in *\" fetch \"*) exec sleep 60;; esac\nexec git \"$@\"\n"
	require.NoError(t, os.WriteFile(hanging, []byte(script), 0o700)) //nolint:gosec // G306: a test's executable

	t.Run("the timeout", func(t *testing.T) {
		t.Parallel()
		server := newServer(t, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.storeWith(t, func(options *hostshare.Options) { options.Git, options.Timeout = hanging, time.Second })

		_, err := store.Fetch(t.Context(), server.project, "run", commit)

		require.ErrorIs(t, err, hostshare.ErrTimedOut)
		server.requireLockFree(t)
	})
	t.Run("a cancellation", func(t *testing.T) {
		t.Parallel()
		server := newServer(t, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.storeWith(t, func(options *hostshare.Options) { options.Git = hanging })
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		began := time.Now()

		_, err := store.Fetch(ctx, server.project, "run", commit)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(began), 5*time.Second)
		server.requireLockFree(t)
	})
	t.Run("a panic", func(t *testing.T) {
		t.Parallel()
		server := newServer(t, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.storeWith(t, func(options *hostshare.Options) { options.Git = hanging })
		hostshare.PanicAfterStart(store)

		panicked := func() (recovered any) {
			defer func() { recovered = recover() }()
			_, _ = store.Fetch(t.Context(), server.project, "run", commit)
			return nil
		}()

		require.NotNil(t, panicked)
		server.requireLockFree(t)
	})
}

// The store's size and its packs are gauges per project, measured after each fetch (B92: it gains
// one pack per fetch and only grows until W9b prunes and compacts it).
func TestTheStoresSizeAndPacksAreMeasured(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": strings.Repeat("a", 10000)}, "")
	second := server.commit(map[string]string{"b.txt": strings.Repeat("b", 10000)}, "")
	registry := prometheus.NewRegistry()
	store := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })

	_, err := store.Fetch(t.Context(), server.project, "first", first)
	require.NoError(t, err)
	_, err = store.Fetch(t.Context(), server.project, "second", second)
	require.NoError(t, err)

	gauges := map[string]float64{}
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		require.Len(t, family.GetMetric(), 1)
		require.Equal(t, server.project.String(), family.GetMetric()[0].GetLabel()[0].GetValue())
		gauges[family.GetName()] = family.GetMetric()[0].GetGauge().GetValue()
	}
	require.Greater(t, gauges["builder_agent_store_bytes"], 0.0)
	require.InDelta(t, 2, gauges["builder_agent_store_packs"], 0, "one pack per fetch")
}

// server is a test's data directory with one project's bare repository, as the server keeps it.
type server struct {
	data       string
	project    uuid.UUID
	repository string
}

func newServer(t *testing.T, format string) *server {
	t.Helper()
	created := &server{data: t.TempDir(), project: uuid.New()}
	created.repository = filepath.Join(created.data, "git", created.project.String()+".git")
	runGit(t, "", "", "init", "--quiet", "--bare", "--object-format="+format, created.repository)
	for _, name := range []string{"builder-collection.gate", "builder-collection.lock"} {
		require.NoError(t, os.WriteFile(filepath.Join(created.repository, name), nil, 0o644)) //nolint:gosec // G306: readable by the agent, as the server makes them
	}
	return created
}

func (s *server) store(t *testing.T) *hostshare.Store {
	t.Helper()
	return s.storeWith(t, func(*hostshare.Options) {})
}

func (s *server) storeWith(t *testing.T, change func(options *hostshare.Options)) *hostshare.Store {
	t.Helper()
	options := &hostshare.Options{DataDirectory: s.data, Home: t.TempDir(), Registerer: prometheus.NewRegistry(), Namespace: "builder"}
	change(options)
	created, err := hostshare.New(options)
	require.NoError(t, err)
	return created
}

// commit writes a commit of exactly files into the server's repository.
func (s *server) commit(files map[string]string, parent string) string {
	return commitInto(s.repository, files, parent)
}

// lockExclusively holds the repository's lock as a collection does.
func (s *server) lockExclusively(t *testing.T) *os.File {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(s.repository, "builder-collection.lock"), os.O_RDWR, 0)
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	return file
}

// requireLockFree requires the repository's lock free within moments: every process of a fetch
// was killed, and a killed process lets its lock go as it exits.
func (s *server) requireLockFree(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		file, err := os.OpenFile(filepath.Join(s.repository, "builder-collection.lock"), os.O_RDWR, 0)
		if err != nil {
			return false
		}
		defer func() { _ = file.Close() }()
		return syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil
	}, 2*time.Second, 10*time.Millisecond, "no process of the fetch holds the server's lock")
}

func requirePrepares(t *testing.T, server *server, gitDirectory, commit string) {
	t.Helper()
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), MaximumEntries: 1000})
	require.NoError(t, err)
	tree := gitIn(t, server.repository, "rev-parse", commit+"^{tree}")
	require.NoError(t, workspaces.Prepare(t.Context(), workspace.Preparation{
		Source: gitDirectory, Directory: filepath.Join(t.TempDir(), "workspace"), Tree: tree, Commit: commit,
	}), "the store holds every tree and blob of %s", commit)
}

func gitIn(t *testing.T, gitDirectory string, arguments ...string) string {
	t.Helper()
	return strings.TrimSpace(runGit(t, gitDirectory, "", arguments...))
}

func runGit(t *testing.T, gitDirectory, input string, arguments ...string) string {
	t.Helper()
	output, err := gitOutput(gitDirectory, input, nil, arguments...)
	require.NoError(t, err, "git %v: %s", arguments, output)
	return output
}

func gitOutput(gitDirectory, input string, environment []string, arguments ...string) (string, error) {
	if gitDirectory != "" {
		arguments = append([]string{"--git-dir=" + gitDirectory}, arguments...)
	}
	command := exec.CommandContext(context.Background(), "git", append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com"}, arguments...)...)
	command.Env = append(os.Environ(), append([]string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}, environment...)...)
	command.Stdin = strings.NewReader(input)
	output, err := command.CombinedOutput()
	return string(output), err
}

func commitInto(repository string, files map[string]string, parent string) string {
	index := filepath.Join(os.TempDir(), "hostshare-index-"+uuid.NewString())
	defer func() { _ = os.Remove(index) }()
	var listing strings.Builder
	for name, content := range files {
		blob, err := gitOutput(repository, content, nil, "hash-object", "-w", "--stdin")
		if err != nil {
			panic(blob)
		}
		fmt.Fprintf(&listing, "100644 %s\t%s\n", strings.TrimSpace(blob), name)
	}
	environment := []string{"GIT_INDEX_FILE=" + index}
	if output, err := gitOutput(repository, listing.String(), environment, "update-index", "--add", "--index-info"); err != nil {
		panic(output)
	}
	tree, err := gitOutput(repository, "", environment, "write-tree")
	if err != nil {
		panic(tree)
	}
	arguments := []string{"commit-tree", strings.TrimSpace(tree), "-m", "test"}
	if parent != "" {
		arguments = append(arguments, "-p", parent)
	}
	commit, err := gitOutput(repository, "", nil, arguments...)
	if err != nil {
		panic(commit)
	}
	return strings.TrimSpace(commit)
}
