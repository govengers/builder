package hostshare_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/internal/workspace"
)

func TestAFetchPinsItsCommitsWithEveryTreeAndBlob(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		for _, format := range []string{"sha1", "sha256"} {
			t.Run(format, func(t *testing.T) {
				t.Parallel()
				server := newServerOn(t, source, format)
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
	})
}

// Shallow fetches build on each other: a later fetch of a fetched commit's child or parent, and
// two at once, each leave their commits complete.
func TestShallowFetchesOfRelatedCommitsStayComplete(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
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

		other := newServerOn(t, source, "sha1")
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
	})
}

// A released pin's refs go with the next fetch; another pin's objects stay whole, shared or not.
func TestUnpinKeepsAnotherPinsObjects(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		first := server.commit(map[string]string{"shared.txt": "shared\n", "a.txt": "a\n"}, "")
		second := server.commit(map[string]string{"shared.txt": "shared\n", "b.txt": "b\n"}, "")
		store := server.store(t)
		gitDirectory, err := store.Fetch(t.Context(), server.project, "sandbox-a", first)
		require.NoError(t, err)
		_, err = store.Fetch(t.Context(), server.project, "sandbox-b", second)
		require.NoError(t, err)

		store.Unpin(server.project, "sandbox-a")
		_, err = store.Fetch(t.Context(), server.project, "sandbox-b", second) // its refs go with the next fetch
		require.NoError(t, err)

		require.Empty(t, gitIn(t, gitDirectory, "for-each-ref", "refs/pins/sandbox-a/"))
		require.Equal(t, second, gitIn(t, gitDirectory, "rev-parse", "refs/pins/sandbox-b/"+second))
		requirePrepares(t, server, gitDirectory, second)
		store.Unpin(server.project, "sandbox-a")
		store.Unpin(uuid.New(), "never-fetched")
	})
}

func TestAFetchNamesWhatFailed(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)

		_, err := store.Fetch(t.Context(), uuid.New(), "run", strings.Repeat("a", 40))
		require.ErrorIs(t, err, hostshare.ErrNoRepository)

		_, err = store.Fetch(t.Context(), server.project, "run", strings.Repeat("b", 40))
		require.ErrorIs(t, err, hostshare.ErrCommitMissing)
		require.Equal(t, source == sourceServer, errors.Is(err, hostshare.ErrCommitFinal), "only the server's answer is final: %v", err)

		_, err = store.Fetch(t.Context(), server.project, "../escape", strings.Repeat("b", 40))
		require.ErrorContains(t, err, "is no pin")
		_, err = store.Fetch(t.Context(), server.project, "run", "HEAD")
		require.ErrorContains(t, err, "is no commit id")
	})
}

// A repository without the server's lock files is no source of the directory's: the hold is the
// server's own.
func TestAFetchByPathNeedsTheServersLockFiles(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	require.NoError(t, os.Remove(filepath.Join(server.repository, "builder-collection.lock")))

	_, err := server.store(t).Fetch(t.Context(), server.project, "run", commit)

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
	later := server.commit(map[string]string{"b.txt": "b\n"}, "") // one the store lacks
	collection := server.lockExclusively(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err = store.Fetch(ctx, server.project, "run", later)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, hostshare.ErrHeld, "the wait ended while the collection held the lock")
	require.NoError(t, collection.Close())
	_, err = store.Fetch(t.Context(), server.project, "run", later)
	require.NoError(t, err)
	server.requireLockFree(t)
}

// A fetch that hangs is killed by its supervisor at the deadline, a canceled one by its context, a
// panicking one before the panic goes on. Its git has descendants that hold the locks too, so only
// a kill of the whole group frees them (review of #97).
func TestAFetchThatDoesNotEndLeavesNoProcess(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		t.Run("the deadline", func(t *testing.T) {
			t.Parallel()
			server := newServerOn(t, source, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			hanging := hangingGit(t)
			store := server.storeWith(t, func(options *hostshare.Options) { options.Git, options.Timeout = hanging.path, time.Second })

			_, err := store.Fetch(t.Context(), server.project, "run", commit)

			require.ErrorIs(t, err, hostshare.ErrTimedOut)
			hanging.requireStarted(t)
			server.requireLocksFree(t, store)
		})
		t.Run("a cancellation", func(t *testing.T) {
			t.Parallel()
			server := newServerOn(t, source, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			hanging := hangingGit(t)
			store := server.storeWith(t, func(options *hostshare.Options) { options.Git = hanging.path })
			ctx, cancel := context.WithCancel(t.Context())
			go func() { hanging.awaitStarted(); cancel() }()
			began := time.Now()

			_, err := store.Fetch(ctx, server.project, "run", commit)

			require.ErrorIs(t, err, context.Canceled)
			require.Less(t, time.Since(began), 10*time.Second)
			server.requireLocksFree(t, store)
		})
		t.Run("a panic", func(t *testing.T) {
			t.Parallel()
			server := newServerOn(t, source, "sha1")
			commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
			hanging := hangingGit(t)
			store := server.storeWith(t, func(options *hostshare.Options) { options.Git = hanging.path })
			hostshare.AnnounceStart(store, func(int) { hanging.awaitStarted(); panic("an injected panic after the fetch started") })

			panicked := func() (recovered any) {
				defer func() { recovered = recover() }()
				_, _ = store.Fetch(t.Context(), server.project, "run", commit)
				return nil
			}()

			require.NotNil(t, panicked)
			server.requireLocksFree(t, store)
		})
	})
}

// The supervisor kills git's whole group when the agent goes, whether the agent's end of the pipe
// closes or the agent is killed: the locks are free at once, not at the deadline (B117 (6)).
func TestTheSupervisorEndsTheFetchWhenTheAgentGoes(t *testing.T) {
	t.Parallel()
	t.Run("the pipe's end", func(t *testing.T) {
		t.Parallel()
		server := newServer(t, "sha1")
		hanging := hangingGit(t)
		lock, err := os.Open(filepath.Join(server.repository, "builder-collection.lock"))
		require.NoError(t, err)
		require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_SH))
		reader, writer, err := os.Pipe()
		require.NoError(t, err)
		owned, err := os.Create(filepath.Join(t.TempDir(), "builder-store.lock"))
		require.NoError(t, err)
		supervisor := exec.CommandContext(t.Context(), os.Args[0], "agent", hostshare.SupervisorCommand, "--held", "2", "--deadline", "60", "--", hanging.path, "fetch") //nolint:gosec // G204: this test binary
		supervisor.Stdin, supervisor.ExtraFiles = reader, []*os.File{lock, owned}
		require.NoError(t, supervisor.Start())
		require.NoError(t, errors.Join(lock.Close(), owned.Close(), reader.Close()))
		hanging.requireStarted(t)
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
		hanging := hangingGit(t)
		agent, _ := playAgentFetching(t, server, commit, hanging)
		requireLockHeld(t, server)

		require.NoError(t, agent.Process.Kill())
		_ = agent.Wait()

		server.requireLocksFree(t, server.store(t))
	})
}

// A new agent never clears the store under a fetch of an agent before it whose processes still
// live: it owns the store only once the last of them is gone (review of #97: with the old
// supervisor stopped and the old agent killed, the new one deleted shallow.lock under the old git).
func TestANewAgentWaitsForTheLastProcessOfAnOldFetch(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	hanging := hangingGit(t)
	agent, supervisor := playAgentFetching(t, server, commit, hanging)
	require.NoError(t, syscall.Kill(supervisor, syscall.SIGSTOP))
	t.Cleanup(func() { _ = syscall.Kill(supervisor, syscall.SIGCONT) }) // a failure before the SIGCONT below leaves no stopped process
	require.NoError(t, agent.Process.Kill())
	_ = agent.Wait()
	next := server.store(t)
	shallowLock := filepath.Join(next.GitDirectory(server.project), "shallow.lock")
	require.NoError(t, os.WriteFile(shallowLock, nil, 0o600)) // the old git's, as far as the new agent knows
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err := next.Fetch(ctx, server.project, "next", commit)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "own the store")
	require.FileExists(t, shallowLock, "nothing is cleared while the old fetch's processes live")

	require.NoError(t, syscall.Kill(supervisor, syscall.SIGCONT)) // it sees the old agent gone and ends its group
	_, err = next.Fetch(t.Context(), server.project, "next", commit)
	require.NoError(t, err)
	require.NoFileExists(t, shallowLock)
}

// A supervisor killed itself (the one case B117's bound leaves to the container's end) leaves git's
// group running: it keeps the store's ownership, so a new fetch waits and clears nothing until
// the group is gone (review of #97).
func TestAKilledSupervisorsGroupKeepsTheStore(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	hanging := hangingGit(t)
	_, supervisor := playAgentFetching(t, server, commit, hanging)
	group := hanging.group(t)
	t.Cleanup(func() { _ = syscall.Kill(-group, syscall.SIGKILL) })
	require.NoError(t, syscall.Kill(supervisor, syscall.SIGKILL))
	next := server.store(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err := next.Fetch(ctx, server.project, "next", commit)

	require.ErrorContains(t, err, "own the store", "git's group still holds the store")
	requireLockHeld(t, server) // and the server's lock: a collection waits for the group too
	require.NoError(t, syscall.Kill(-group, syscall.SIGKILL))
	server.requireLockFree(t)
	_, err = next.Fetch(t.Context(), server.project, "next", commit)
	require.NoError(t, err)
}

// A deletion of pins holds the store as long as it runs: killed with its agent mid-deletion, it
// still ends before a new agent's fetch of the same pin writes, so it never deletes that pin
// (review of #97: the surviving update-ref deleted the new agent's pin).
func TestAnUnpinOfADeadAgentEndsBeforeANewFetch(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	_, err := server.store(t).Fetch(t.Context(), server.project, "victim", commit)
	require.NoError(t, err)
	directory := t.TempDir()
	started := filepath.Join(directory, "started")
	slow := filepath.Join(directory, "git")
	done := filepath.Join(directory, "done")
	script := "#!/bin/sh\ncase \" $* \" in *\" update-ref \"*) echo started > '" + started + "'; sleep 1; git \"$@\"; status=$?; echo done > '" + done + "'; exit $status;; esac\nexec git \"$@\"\n"
	testprocess.WriteExecutable(t, slow, script)
	agent := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // G204: this test binary, playing an agent
	agent.Env = append(os.Environ(), variableAgent+"="+server.data, variableProject+"="+server.project.String(), variableGit+"="+slow, variableUnpin+"=1")
	require.NoError(t, agent.Start())
	require.Eventually(t, func() bool { _, err := os.Stat(started); return err == nil }, 30*time.Second, 10*time.Millisecond, "the deletion runs")
	require.NoError(t, agent.Process.Kill())
	_ = agent.Wait()
	next := server.store(t)

	_, err = next.Fetch(t.Context(), server.project, "victim", commit)

	require.NoError(t, err)
	require.Eventually(t, func() bool { _, err := os.Stat(done); return err == nil }, 10*time.Second, 10*time.Millisecond,
		"the old deletion ended (at once: the fetch owned the store only after it)")
	require.Equal(t, commit, gitIn(t, next.GitDirectory(server.project), "rev-parse", "refs/pins/victim/"+commit), "the new fetch's pin stays")
}

// A sweep whose context ends kills its deletion's whole group, a descendant that ignores SIGTERM
// included, and leaves the store free.
func TestACanceledUnpinLeavesNoProcess(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	_, err := server.store(t).Fetch(t.Context(), server.project, "pin", commit)
	require.NoError(t, err)
	directory := t.TempDir()
	started := filepath.Join(directory, "started")
	stuck := filepath.Join(directory, "git")
	script := "#!/bin/sh\ncase \" $* \" in *\" update-ref \"*) (trap '' TERM; exec sleep 60) & echo started > '" + started + "'; wait; exit 0;; esac\nexec git \"$@\"\n"
	testprocess.WriteExecutable(t, stuck, script)
	store := server.storeWith(t, func(options *hostshare.Options) { options.Git = stuck })
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if _, err := os.Stat(started); err == nil {
				break
			}
		}
		cancel()
	}()

	err = store.UnpinAllBut(ctx, func(string) bool { return false })

	require.ErrorIs(t, err, context.Canceled)
	server.requireLocksFree(t, store)
}

// playAgentFetching starts this test binary as an agent that fetches commit with the hanging git
// and answers it and the fetch's supervisor's pid once the git's descendants started.
func playAgentFetching(t *testing.T, server *server, commit string, hanging *hanging) (*exec.Cmd, int) {
	t.Helper()
	agent := exec.CommandContext(t.Context(), os.Args[0]) //nolint:gosec // G204: this test binary, playing an agent
	agent.Env = append(os.Environ(), variableAgent+"="+server.data, variableProject+"="+server.project.String(), variableCommit+"="+commit, variableGit+"="+hanging.path)
	output, err := agent.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, agent.Start())
	t.Cleanup(func() { _ = agent.Process.Kill(); _ = agent.Wait() })
	announced, err := bufio.NewReader(output).ReadString('\n')
	require.NoError(t, err)
	fields := strings.Fields(strings.TrimPrefix(announced, announcedStarted))
	require.Len(t, fields, 1, "announced %q", announced)
	supervisor, err := strconv.Atoi(fields[0])
	require.NoError(t, err)
	hanging.requireStarted(t)
	return agent, supervisor
}

// requireLockHeld requires the repository's lock held by a fetch: a collection cannot take it.
func requireLockHeld(t *testing.T, server *server) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(server.repository, "builder-collection.lock"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	require.ErrorIs(t, syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB), syscall.EWOULDBLOCK, "the fetch holds the server's lock")
}

// The stores' size and packs are unlabelled gauges kept as running totals: every store is read
// whole at the agent's start (a new one at its first fetch), every later fetch adds its new pack (B92: one pack per fetch until W9b
// compacts the store).
func TestTheStoresSizeAndPacksAreMeasured(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		first := server.commit(map[string]string{"a.txt": strings.Repeat("a", 10000)}, "")
		second := server.commit(map[string]string{"b.txt": strings.Repeat("b", 10000)}, "")
		other := server.another(t, "sha1")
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

		store.Unpin(server.project, "pin")
		// An agent started again reads every store once: its totals equal the disk's before any fetch,
		// the stores it does not fetch again included (the other project).
		restartedRegistry := prometheus.NewRegistry()
		server.storeWith(t, func(options *hostshare.Options) { options.Registerer = restartedRegistry })
		restarted := gather(t, restartedRegistry)
		require.InDelta(t, float64(stores), restarted["builder_agent_store_bytes"], 0, "every store, read at the start")
		require.InDelta(t, 3, restarted["builder_agent_store_packs"], 0)
	})
}

// gather answers each unlabelled gauge's value by its name.
func gather(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	gauges := map[string]float64{}
	for _, family := range families {
		if family.GetName() == "builder_agent_store_handovers_total" {
			continue // a counter by reason: handovers
		}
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
	eachSource(t, func(t *testing.T, source string) {
		hanging := hangingGit(t)
		for name, change := range map[string]func(options *hostshare.Options){
			"a cancellation": func(options *hostshare.Options) { options.Git = hanging.path },
			"a timeout":      func(options *hostshare.Options) { options.Git, options.Timeout = hanging.path, time.Second },
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				server := newServerOn(t, source, "sha1")
				commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
				_, err := server.store(t).Fetch(t.Context(), server.project, "first", commit) // the store exists
				require.NoError(t, err)
				later := server.commit(map[string]string{"b.txt": "b\n"}, commit) // one the store lacks
				dying := server.storeWith(t, change)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				_, err = dying.Fetch(ctx, server.project, "run", later)
				require.Error(t, err)
				store := dying.GitDirectory(server.project)
				// what a git fetch killed mid-way leaves behind
				require.NoError(t, os.WriteFile(filepath.Join(store, "shallow.lock"), nil, 0o600))
				require.NoError(t, os.MkdirAll(filepath.Join(store, "refs", "pins", "run"), 0o750))
				require.NoError(t, os.WriteFile(filepath.Join(store, "refs", "pins", "run", later+".lock"), nil, 0o600))
				temporary := filepath.Join(store, "objects", "pack", "tmp_pack_left")
				require.NoError(t, os.WriteFile(temporary, make([]byte, 4096), 0o600))

				for _, next := range []*hostshare.Store{server.store(t), server.store(t)} {
					_, err = next.Fetch(t.Context(), server.project, "run", later)
					require.NoError(t, err, "the dead fetch's locks are gone")
				}
				require.NoFileExists(t, filepath.Join(store, "shallow.lock"))
				require.NoFileExists(t, temporary, "a killed fetch's temporary pack goes too")
			})
		}
	})
}

// A release beside a fetch of the same pin leaves both commits pinned: it deletes no ref, which a
// later fetch does under the store's turn (review of #97).
func TestUnpinAndAFetchOfTheSamePinEndAsInOneOrder(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		first := server.commit(map[string]string{"a.txt": "a\n"}, "")
		second := server.commit(map[string]string{"b.txt": "b\n"}, "")
		store := server.store(t)
		for round := range 4 {
			pin := fmt.Sprintf("pin-%d", round)
			_, err := store.Fetch(t.Context(), server.project, pin, first)
			require.NoError(t, err)
			var group sync.WaitGroup
			var fetched error
			group.Go(func() { store.Unpin(server.project, pin) })
			group.Go(func() { _, fetched = store.Fetch(t.Context(), server.project, pin, first, second) })
			group.Wait()
			require.NoError(t, fetched)

			refs := gitIn(t, store.GitDirectory(server.project), "for-each-ref", "--format=%(refname)", "refs/pins/"+pin+"/")
			require.Equal(t, "refs/pins/"+pin+"/"+min(first, second)+"\nrefs/pins/"+pin+"/"+max(first, second), refs)
		}
	})
}

// A server repository that goes after the store was made is ErrNoRepository too.
func TestARepositoryGoneSinceTheStoreWasMadeIsNoRepository(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)
		_, err := store.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		later := server.commit(map[string]string{"b.txt": "b\n"}, commit) // one the store lacks
		require.NoError(t, os.RemoveAll(server.repository))

		_, err = store.Fetch(t.Context(), server.project, "run", later)

		require.ErrorIs(t, err, hostshare.ErrNoRepository)
	})
}

// A fetch killed before its timeout passed (the kernel's kill for memory) is no timeout.
func TestAKillBeforeTheTimeoutIsNoTimeout(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		killed := filepath.Join(t.TempDir(), "git")
		script := "#!/bin/sh\ncase \" $* \" in *\" fetch \"*) kill -KILL $$;; esac\nexec git \"$@\"\n"
		testprocess.WriteExecutable(t, killed, script)
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.storeWith(t, func(options *hostshare.Options) { options.Git = killed })

		_, err := store.Fetch(t.Context(), server.project, "run", commit)

		require.Error(t, err)
		require.NotErrorIs(t, err, hostshare.ErrTimedOut)
	})
}

// hanging is a git whose fetch never ends: it starts two descendants that hold every file it
// was handed (the locks) and ignore SIGTERM, says so in a file, and waits for them.
type hanging struct {
	path    string
	started string
}

func hangingGit(t *testing.T) *hanging {
	t.Helper()
	directory := t.TempDir()
	created := &hanging{path: filepath.Join(directory, "git"), started: filepath.Join(directory, "started")}
	// The descendants ignore SIGTERM (an ignored signal stays ignored across exec): only the group's
	// SIGKILL ends them. The started file names the group's leader, git's pid; it is written aside
	// and renamed, so a reader never sees it created but not yet written.
	descendant := "(trap '' TERM; exec sleep 60) & "
	announce := "echo $$ > '" + created.started + ".writing' && mv '" + created.started + ".writing' '" + created.started + "'; "
	script := "#!/bin/sh\ncase \" $* \" in *\" fetch \"*) " + descendant + descendant + announce + "wait; exit 0;; esac\nexec git \"$@\"\n"
	testprocess.WriteExecutable(t, created.path, script)
	return created
}

// awaitStarted waits until the fetch's descendants run, at most 30 s.
func (h *hanging) awaitStarted() {
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(h.started); err == nil {
			return
		}
	}
}

func (h *hanging) requireStarted(t *testing.T) {
	t.Helper()
	h.awaitStarted()
	require.FileExists(t, h.started, "the fetch's descendants started")
}

// group is the hanging git's process group, its leader's pid.
func (h *hanging) group(t *testing.T) int {
	t.Helper()
	h.requireStarted(t)
	content, err := os.ReadFile(h.started)
	require.NoError(t, err)
	leader, err := strconv.Atoi(strings.TrimSpace(string(content)))
	require.NoError(t, err)
	return leader
}

// server is a test's data directory with one project's bare repository, as the server keeps it.
type server struct {
	data       string
	project    uuid.UUID
	repository string
	// remote, set for an agent on another host, serves the data directory's repositories over
	// HTTP; agentData is then the agent's own data directory.
	remote    *remoteServer
	agentData string
}

// The two sources of a store's fetches.
const (
	sourceDirectory = "directory"
	sourceServer    = "server"
)

// eachSource runs test once per source.
func eachSource(t *testing.T, test func(t *testing.T, source string)) {
	t.Helper()
	for _, source := range []string{sourceDirectory, sourceServer} {
		t.Run(source, func(t *testing.T) {
			t.Parallel()
			test(t, source)
		})
	}
}

func newServer(t *testing.T, format string) *server {
	t.Helper()
	return newServerOn(t, sourceDirectory, format)
}

// newServerOn is a project's repository whose stores fetch from source.
func newServerOn(t *testing.T, source, format string) *server {
	t.Helper()
	data := t.TempDir()
	created := &server{data: data, agentData: data}
	if source == sourceServer {
		created.agentData, created.remote = t.TempDir(), serveObjects(t, data)
	}
	created.create(t, format)
	return created
}

// another is another project's repository on the same server.
func (s *server) another(t *testing.T, format string) *server {
	t.Helper()
	created := &server{data: s.data, agentData: s.agentData, remote: s.remote}
	created.create(t, format)
	return created
}

func (s *server) create(t *testing.T, format string) {
	t.Helper()
	s.project = uuid.New()
	s.repository = filepath.Join(s.data, "git", s.project.String()+".git")
	runGit(t, "", "", "init", "--quiet", "--bare", "--object-format="+format, s.repository)
	for _, name := range []string{"builder-collection.gate", "builder-collection.lock"} {
		require.NoError(t, os.WriteFile(filepath.Join(s.repository, name), nil, 0o644)) //nolint:gosec // G306: readable by the agent, as the server makes them
	}
}

func (s *server) store(t *testing.T) *hostshare.Store {
	t.Helper()
	return s.storeWith(t, func(*hostshare.Options) {})
}

func (s *server) storeWith(t *testing.T, change func(options *hostshare.Options)) *hostshare.Store {
	t.Helper()
	options := &hostshare.Options{DataDirectory: s.agentData, Home: t.TempDir(), Registerer: prometheus.NewRegistry(), Namespace: "builder"}
	if s.remote != nil {
		options.Source = s.remote.source(t, objectsKey)
	}
	change(options)
	created, err := hostshare.New(options)
	require.NoError(t, err)
	require.NoError(t, created.Load())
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

// requireLocksFree requires the server's lock and the store's free within moments.
func (s *server) requireLocksFree(t *testing.T, store *hostshare.Store) {
	t.Helper()
	s.requireLockFree(t)
	require.Eventually(t, func() bool {
		file, err := os.OpenFile(filepath.Join(store.GitDirectory(s.project), "builder-store.lock"), os.O_RDWR, 0)
		if err != nil {
			return false
		}
		defer func() { _ = file.Close() }()
		return syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil
	}, 2*time.Second, 10*time.Millisecond, "no process of the fetch owns the store")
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
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: model.TreeBounds{MaximumFiles: 500, MaximumBytes: 1 << 30}})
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

// UnpinAllBut deletes every pin keep does not keep, in every store, and keeps the rest (B92).
func TestUnpinAllButKeepsOnlyTheKeptPins(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)
		for _, pin := range []string{"held", "left"} {
			_, err := store.Fetch(t.Context(), server.project, pin, commit)
			require.NoError(t, err)
		}
		require.NoError(t, store.UnpinAllBut(t.Context(), func(pin string) bool { return pin == "held" }))
		pins := gitIn(t, store.GitDirectory(server.project), "for-each-ref", "--format=%(refname)", "refs/pins/")
		require.Equal(t, "refs/pins/base/"+commit+"\nrefs/pins/held/"+commit, pins, "the base stays")
	})
}

// A store is idle once no caller's pin reads it, whatever refs are left in it: a released pin's, or
// after a restart those of a pair the agent still reports, which has run and reads nothing. The
// next fetch brings a new one (B172).
func TestOnlyAnIdleStoreIsRemoved(t *testing.T) {
	t.Parallel()
	eachSource(t, func(t *testing.T, source string) {
		server := newServerOn(t, source, "sha1")
		commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
		store := server.store(t)
		idle := func() []*hostshare.IdleStore {
			stores, err := store.Idle()
			require.NoError(t, err)
			return stores
		}
		remove := func(listed *hostshare.IdleStore) bool {
			removed, err := listed.Remove(t.Context())
			require.NoError(t, err)
			return removed
		}
		directory, err := store.Fetch(t.Context(), server.project, "run", commit)
		require.NoError(t, err)
		require.Empty(t, idle(), "a caller reads it")

		store.Unpin(server.project, "run")
		listed := idle()
		require.Len(t, listed, 1)
		_, err = store.Fetch(t.Context(), server.project, "next", commit)
		require.NoError(t, err)
		mark := filepath.Join(directory, "last-use")
		require.NoError(t, os.Chtimes(mark, listed[0].Used(), listed[0].Used()))
		require.False(t, remove(listed[0]), "a pin reads it by now, whatever its mark says")
		require.NoError(t, os.Chtimes(mark, time.Now(), time.Now()))
		store.Unpin(server.project, "next")
		require.False(t, remove(listed[0]), "a pin read it since the listing")
		require.DirExists(t, directory)
		require.True(t, remove(idle()[0]))
		require.NoDirExists(t, directory)

		directory, err = store.Fetch(t.Context(), server.project, "held", commit)
		require.NoError(t, err)
		store.Unpin(server.project, "held") // the process ends, the refs stay
		require.NoError(t, store.UnpinAllBut(t.Context(), func(pin string) bool { return pin == "held" }))
		listed = idle()
		require.Len(t, listed, 1, "the pair it still reports has run")
		require.True(t, remove(listed[0]))
		require.NoDirExists(t, directory)
	})
}

// The background removal of a generation nobody reads and the removal of the whole idle store never
// mix: once all generations are gone the next one has the first one's name again, and what was
// decided about the old one must not take the new one, which a run reads (B172).
func TestARetiredGenerationNeverTakesItsSuccessorsStore(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	first, second := server.commit(map[string]string{"a.txt": "a\n"}, ""), server.commit(map[string]string{"b.txt": "b\n"}, "")
	store := server.store(t)
	hostshare.BoundStore(store, 1<<30, 20, 0)
	for pin, commit := range map[string]string{"one": first, "two": second} {
		_, err := store.Fetch(t.Context(), server.project, pin, commit)
		require.NoError(t, err)
	}
	store.Unpin(server.project, "one")
	store.Unpin(server.project, "two")
	deciding, decided := make(chan struct{}), make(chan struct{})
	hostshare.BeforeAside(store, func() {
		close(deciding)
		<-decided
	})
	unread := make(chan error, 1)
	go func() { unread <- store.RemoveUnread(t.Context()) }()
	<-deciding
	hostshare.BeforeAside(store, func() {})
	idle, err := store.Idle()
	require.NoError(t, err)
	require.Len(t, idle, 1)
	fetched := make(chan string, 1)
	go func() {
		_, _ = idle[0].Remove(t.Context())
		directory, _ := store.Fetch(t.Context(), server.project, "reading", first)
		fetched <- directory
	}()
	time.Sleep(time.Second) // long enough for both where nothing keeps them apart

	close(decided)

	require.NoError(t, <-unread)
	directory := <-fetched
	require.NotEmpty(t, directory)
	requirePrepares(t, server, directory, first)
}

// The removals of what was interrupted end with their pass.
func TestReplacedStoresAreRemovedWithinTheirTime(t *testing.T) {
	t.Parallel()
	server := newServer(t, "sha1")
	store := server.store(t)
	directory, err := store.Fetch(t.Context(), server.project, "run", server.commit(map[string]string{"a.txt": "a\n"}, ""))
	require.NoError(t, err)
	left := filepath.Join(filepath.Dir(directory), ".replaced-left")
	require.NoError(t, os.Mkdir(left, 0o750))
	ended, end := context.WithCancel(t.Context())
	end()

	require.ErrorIs(t, store.RemoveReplaced(ended), context.Canceled)
	require.DirExists(t, left)
	require.NoError(t, store.RemoveReplaced(t.Context()))
	require.NoDirExists(t, left)
}

// The last use of a store is when a pin began to read it, across a restart, and not the time of its
// directory, which git and the agent's own upkeep change.
func TestAStoresLastUseIsARunsNotItsUpkeeps(t *testing.T) {
	t.Parallel()
	server := newServerOn(t, "directory", "sha1")
	commit := server.commit(map[string]string{"a.txt": "a\n"}, "")
	store := server.store(t)
	directory, err := store.Fetch(t.Context(), server.project, "run", commit)
	require.NoError(t, err)
	store.Unpin(server.project, "run")
	yesterday := time.Now().Add(-24 * time.Hour)
	require.NoError(t, os.Chtimes(filepath.Join(directory, "last-use"), yesterday, yesterday))
	require.NoError(t, store.UnpinAllBut(t.Context(), func(string) bool { return false }))

	idle, err := store.Idle()

	require.NoError(t, err)
	require.Len(t, idle, 1)
	require.WithinDuration(t, yesterday, idle[0].Used(), time.Second)
	_, err = store.Fetch(t.Context(), server.project, "again", commit)
	require.NoError(t, err)
	store.Unpin(server.project, "again")
	idle, err = store.Idle()
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), idle[0].Used(), time.Minute)
}
