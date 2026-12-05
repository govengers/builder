package hostshare_test

import (
	"bufio"
	"context"
	"errors"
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
	hanging := hangingGit(t)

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

// The supervisor kills git's whole group when the agent goes, whether the agent's end of the pipe
// closes or the agent is killed: the server's lock is free at once, not at the deadline (B117
// (6)).
func TestTheSupervisorEndsTheFetchWhenTheAgentGoes(t *testing.T) {
	t.Parallel()
	hanging := hangingGit(t)
	t.Run("the pipe's end", func(t *testing.T) {
		t.Parallel()
		server := newServer(t, "sha1")
		lock, err := os.Open(filepath.Join(server.repository, "builder-collection.lock"))
		require.NoError(t, err)
		require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_SH))
		reader, writer, err := os.Pipe()
		require.NoError(t, err)
		supervisor := exec.CommandContext(t.Context(), os.Args[0], "agent", hostshare.SupervisorCommand, "--deadline", "60", "--", hanging, "fetch") //nolint:gosec // G204: this test binary
		supervisor.Stdin, supervisor.ExtraFiles = reader, []*os.File{lock}
		require.NoError(t, supervisor.Start())
		require.NoError(t, errors.Join(lock.Close(), reader.Close()))
		requireLockHeld(t, server)

		require.NoError(t, writer.Close())

		server.requireLockFree(t)
		var exited *exec.ExitError
		require.ErrorAs(t, supervisor.Wait(), &exited)
		require.Equal(t, 125, exited.ExitCode(), "the agent went")
	})
	t.Run("the agent killed", func(t *testing.T) {
		t.Parallel()
		server := newServer(t, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		agent := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // G204: this test binary, playing an agent
		agent.Env = append(os.Environ(), variableAgent+"="+server.data, variableProject+"="+server.project.String(), variableCommit+"="+commit, variableGit+"="+hanging)
		output, err := agent.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, agent.Start())
		announced, err := bufio.NewReader(output).ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, announcedStarted+"\n", announced)
		requireLockHeld(t, server)

		require.NoError(t, agent.Process.Kill())
		_ = agent.Wait()

		server.requireLockFree(t)
	})
}

// requireLockHeld requires the repository's lock held by a fetch: a collection cannot take it.
func requireLockHeld(t *testing.T, server *server) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(server.repository, "builder-collection.lock"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	require.ErrorIs(t, syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB), syscall.EWOULDBLOCK, "the fetch holds the server's lock")
}

// The stores' size and packs are unlabelled gauges kept as running totals: a store is read whole
// at its first fetch, every later fetch adds its new pack (B92: one pack per fetch until W9b
// compacts the store).
func TestTheStoresSizeAndPacksAreMeasured(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": strings.Repeat("a", 10000)}, "")
	second := server.commit(map[string]string{"b.txt": strings.Repeat("b", 10000)}, "")
	other := newServerIn(t, server.data, "sha1")
	third := other.commit(map[string]string{"c.txt": strings.Repeat("c", 10000)}, "")
	registry := prometheus.NewRegistry()
	store := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = registry })

	for _, fetch := range []struct {
		project uuid.UUID
		commit  string
	}{{server.project, first}, {server.project, second}, {other.project, third}} {
		_, err := store.Fetch(t.Context(), fetch.project, "pin", fetch.commit)
		require.NoError(t, err)
	}

	gauges := gather(t, registry)
	require.InDelta(t, 3, gauges["builder_agent_store_packs"], 0, "one pack per fetch, both stores together")
	stores := directoryBytes(t, store.GitDirectory(server.project)) + directoryBytes(t, store.GitDirectory(other.project))
	require.InDelta(t, float64(stores), gauges["builder_agent_store_bytes"], 0, "the running total equals the stores' objects")

	restarted := server.storeWith(t, func(options *hostshare.Options) { options.Registerer = prometheus.NewRegistry() })
	_, err := restarted.Fetch(t.Context(), server.project, "after", first)
	require.NoError(t, err)
	require.Equal(t, directoryBytes(t, store.GitDirectory(server.project)), directoryBytes(t, restarted.GitDirectory(server.project)))
}

// gather answers each unlabelled gauge's value by its name.
func gather(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	gauges := map[string]float64{}
	for _, family := range families {
		require.Len(t, family.GetMetric(), 1)
		require.Empty(t, family.GetMetric()[0].GetLabel(), "no label: a project's id is no label value (MET-004)")
		gauges[family.GetName()] = family.GetMetric()[0].GetGauge().GetValue()
	}
	return gauges
}

// directoryBytes is the bytes of every file below the store's objects.
func directoryBytes(t *testing.T, store string) int64 {
	t.Helper()
	var total int64
	require.NoError(t, filepath.Walk(filepath.Join(store, "objects"), func(_ string, information os.FileInfo, err error) error {
		if err == nil && information.Mode().IsRegular() {
			total += information.Size()
		}
		return err
	}))
	return total
}

// A fetch that died leaves git's locks in the store; the next turn removes them, through the same
// Store or a new one (review of #97: a canceled shallow fetch left shallow.lock, and every later
// fetch failed on it).
func TestStaleLocksOfADeadFetchAreRemovedAtTheNextTurn(t *testing.T) {
	t.Parallel()
	hanging := hangingGit(t)
	for name, change := range map[string]func(options *hostshare.Options){
		"a cancellation": func(options *hostshare.Options) { options.Git = hanging },
		"a timeout":      func(options *hostshare.Options) { options.Git, options.Timeout = hanging, time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newServer(t, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			dying := server.storeWith(t, change)
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			_, err := dying.Fetch(ctx, server.project, "run", commit)
			require.Error(t, err)
			store := dying.GitDirectory(server.project)
			// what a git fetch killed mid-way leaves behind
			require.NoError(t, os.WriteFile(filepath.Join(store, "shallow.lock"), nil, 0o600))
			require.NoError(t, os.MkdirAll(filepath.Join(store, "refs", "pins", "run"), 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(store, "refs", "pins", "run", commit+".lock"), nil, 0o600))

			for _, next := range []*hostshare.Store{server.store(t), server.store(t)} {
				_, err = next.Fetch(t.Context(), server.project, "run", commit)
				require.NoError(t, err, "the dead fetch's locks are gone")
			}
			require.NoFileExists(t, filepath.Join(store, "shallow.lock"))
		})
	}
}

// Unpin holds the store's turn across its listing and its deletion: against a fetch of the same
// pin the outcome is that of one order or the other, never a mix (review of #97).
func TestUnpinAndAFetchOfTheSamePinEndAsInOneOrder(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first := server.commit(map[string]string{"a.txt": "a\n"}, "")
	second := server.commit(map[string]string{"b.txt": "b\n"}, "")
	store := server.store(t)
	for round := range 4 {
		pin := fmt.Sprintf("pin-%d", round)
		_, err := store.Fetch(t.Context(), server.project, pin, first)
		require.NoError(t, err)
		var group sync.WaitGroup
		var unpinned, fetched error
		group.Go(func() { unpinned = store.Unpin(t.Context(), server.project, pin) })
		group.Go(func() { _, fetched = store.Fetch(t.Context(), server.project, pin, first, second) })
		group.Wait()
		require.NoError(t, unpinned)
		require.NoError(t, fetched)

		refs := gitIn(t, store.GitDirectory(server.project), "for-each-ref", "--format=%(refname)", "refs/pins/"+pin+"/")
		require.Contains(t, []string{"", "refs/pins/" + pin + "/" + min(first, second) + "\nrefs/pins/" + pin + "/" + max(first, second)}, refs,
			"unpin then fetch leaves both commits pinned, fetch then unpin none")
	}
}

// A server repository that goes after the store was made is ErrNoRepository too.
func TestARepositoryGoneSinceTheStoreWasMadeIsNoRepository(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	_, err := store.Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(server.repository))

	_, err = store.Fetch(t.Context(), server.project, "run", commit)

	require.ErrorIs(t, err, hostshare.ErrNoRepository)
}

// A fetch killed before its timeout passed (the kernel's kill for memory) is no timeout.
func TestAKillBeforeTheTimeoutIsNoTimeout(t *testing.T) {
	t.Parallel()
	killed := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\ncase \" $* \" in *\" fetch \"*) kill -KILL $$;; esac\nexec git \"$@\"\n"
	require.NoError(t, os.WriteFile(killed, []byte(script), 0o700)) //nolint:gosec // G306: a test's executable
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git = killed })

	_, err := store.Fetch(t.Context(), server.project, "run", commit)

	require.Error(t, err)
	require.NotErrorIs(t, err, hostshare.ErrTimedOut)
}

// hangingGit is a git whose fetch never ends.
func hangingGit(t *testing.T) string {
	t.Helper()
	hanging := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\ncase \" $* \" in *\" fetch \"*) exec sleep 60;; esac\nexec git \"$@\"\n"
	require.NoError(t, os.WriteFile(hanging, []byte(script), 0o700)) //nolint:gosec // G306: a test's executable
	return hanging
}

// server is a test's data directory with one project's bare repository, as the server keeps it.
type server struct {
	data       string
	project    uuid.UUID
	repository string
}

func newServer(t *testing.T, format string) *server {
	t.Helper()
	return newServerIn(t, t.TempDir(), format)
}

// newServerIn is another project's repository in the data directory data.
func newServerIn(t *testing.T, data, format string) *server {
	t.Helper()
	created := &server{data: data, project: uuid.New()}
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
