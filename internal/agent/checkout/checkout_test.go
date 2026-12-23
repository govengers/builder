package checkout_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

// The test binary is the fetch's supervisor too, as the agent's binary is.
func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "agent" && os.Args[2] == hostshare.SupervisorCommand {
		os.Exit(hostshare.Supervise(os.Args[3:], os.Stdin, os.Stderr))
	}
	os.Exit(m.Run())
}

// A checkout prepares the fetched tree and leaves the run's pin to the runs path, which took it.
func TestACheckoutPreparesTheFetchedTreeAndKeepsItsPin(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t)
	commit := fixture.commit(map[string]string{"a.txt": "a\n", "dir/b.txt": "b\n"})
	assignment := fixture.fetched(t, commit)
	directory := filepath.Join(t.TempDir(), "workspace")

	require.NoError(t, fixture.checkout(t, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20})(t.Context(), assignment, directory))

	content, err := os.ReadFile(filepath.Join(directory, "dir", "b.txt")) //nolint:gosec // G304: the test's own workspace
	require.NoError(t, err)
	require.Equal(t, "b\n", string(content))
	require.Equal(t, commit, git(t, filepath.Join(directory, ".git"), "rev-parse", "HEAD"))
	require.NotEmpty(t, git(t, fixture.stored(t), "for-each-ref", "refs/pins/"+assignment.Pin()+"/"), "the run's pin stays")
}

func TestACheckoutNamesB92sSummaries(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t)
	files := map[string]string{}
	for index := range 10 {
		files[fmt.Sprintf("f%d.txt", index)] = "x\n"
	}
	commit := fixture.commit(files)
	assignment := fixture.fetched(t, commit)

	err := fixture.checkout(t, model.TreeBounds{MaximumFiles: 2, MaximumBytes: 1 << 20})(t.Context(), assignment, filepath.Join(t.TempDir(), "workspace"))

	summarized, ok := errors.AsType[*execute.SummaryError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "the tree cannot be written: more than 2 files", summarized.Summary)
}

func TestACheckoutBeforeTheLeadersBoundsIsRefused(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t)
	run, err := checkout.New(&checkout.Options{Store: fixture.store, Home: t.TempDir(), Bounds: &checkout.Bounds{}})
	require.NoError(t, err)

	err = run(t.Context(), execute.Assignment{ID: uuid.New(), Project: fixture.project}, t.TempDir())

	require.ErrorIs(t, err, checkout.ErrNoBounds)
	summarized, ok := errors.AsType[*execute.SummaryError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "the sandbox could not be prepared: the leader named no workspace bounds; upgrade the server before its agents", summarized.Summary)
}

// A checkout refused before it read an object is no store's fault: nothing is fetched again.
func TestARefusedCheckoutRepairsNothing(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t)
	refused, err := checkout.New(&checkout.Options{Store: fixture.store, Home: t.TempDir(), Bounds: &checkout.Bounds{}})
	require.NoError(t, err)
	objects := &repairsCounted{Objects: fixture.store}

	err = agent.RepairingCheckout(objects, refused)(t.Context(), execute.Assignment{ID: uuid.New(), Project: fixture.project}, t.TempDir())

	require.ErrorIs(t, err, checkout.ErrNoBounds)
	require.Zero(t, objects.repairs)
}

// repairsCounted counts the repairs asked for.
type repairsCounted struct {
	hostshare.Objects
	repairs int
}

func (r *repairsCounted) Repair(context.Context, uuid.UUID, string, string) error {
	r.repairs++
	return nil
}

// A workspace git does not take as the tree's (a name git's index refuses to hold on NTFS, which
// the writer writes) is B92's mismatch, not the preparation's failure.
func TestAWorkspaceThatDoesNotMatchItsTreeIsNamedSo(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t)
	blob := gitInput(fixture.repository, "x\n", "hash-object", "-w", "--stdin")
	tree := gitInput(fixture.repository, "100644 blob "+blob+"\tgit~1\n", "mktree")
	commit := gitInput(fixture.repository, "", "commit-tree", tree, "-m", "test")
	assignment := fixture.fetched(t, commit)

	err := fixture.checkout(t, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20})(t.Context(), assignment, filepath.Join(t.TempDir(), "workspace"))

	require.ErrorIs(t, err, workspace.ErrMismatch)
	summarized, ok := errors.AsType[*execute.SummaryError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "the workspace does not match the tree", summarized.Summary)
}

// A store that lacks a tree of the run's commit is repaired and the checkout tried once more into
// the emptied workspace, whether or not another run reads the store (B146).
func TestACheckoutRepairsAStoreThatLacksObjects(t *testing.T) {
	t.Parallel()
	for _, read := range []bool{false, true} {
		fixture := newFixture(t)
		commit := fixture.commit(map[string]string{"a.txt": "a\n"})
		run := uuid.New()
		_, err := fixture.store.Fetch(t.Context(), fixture.project, run.String()+"-1", commit)
		require.NoError(t, err)
		if read {
			fixture.fetched(t, commit)
		}
		assignment := execute.Assignment{ID: run, Fence: 1, Project: fixture.project, Commit: commit, Tree: gitInput(fixture.repository, "", "rev-parse", commit+"^{tree}")}
		directory := fixture.stored(t)
		object := git(t, directory, "cat-file", "commit", commit) + "\n"
		require.NoError(t, os.RemoveAll(filepath.Join(directory, "objects", "pack")))
		require.NoError(t, os.Mkdir(filepath.Join(directory, "objects", "pack"), 0o750))
		require.Equal(t, commit, gitInput(directory, object, "hash-object", "-w", "-t", "commit", "--stdin"))
		repairing := agent.RepairingCheckout(fixture.store, fixture.checkout(t, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20}))
		workspaceDirectory := filepath.Join(t.TempDir(), "workspace")

		err = repairing(t.Context(), assignment, workspaceDirectory)

		require.NoError(t, err)
		content, err := os.ReadFile(filepath.Join(workspaceDirectory, "a.txt")) //nolint:gosec // G304: the test's own workspace
		require.NoError(t, err)
		require.Equal(t, "a\n", string(content))
	}
}

// A run that may run a second time keeps its objects pinned through both checkouts: a store handed
// over between them still holds them.
func TestASecondCheckoutFindsItsObjectsInAStoreHandedOver(t *testing.T) {
	t.Parallel()
	for _, again := range []bool{true, false} {
		fixture := newFixture(t)
		first, other := fixture.commit(map[string]string{"a.txt": "a\n"}), fixture.commit(map[string]string{"b.txt": "b\n"})
		assignment := fixture.fetched(t, first)
		if again {
			assignment.Again = &execute.Again{}
		}
		unpinning := agent.UnpinningCheckout(agent.NewUnpinner(fixture.store, nil), fixture.checkout(t, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20}))
		require.NoError(t, unpinning(t.Context(), assignment, filepath.Join(t.TempDir(), "workspace")))

		// another run's repair hands the project over to an empty store
		_, err := fixture.store.Fetch(t.Context(), fixture.project, "other-1", other)
		require.NoError(t, err)
		require.NoError(t, fixture.store.Repair(t.Context(), fixture.project, "other-1", other))
		fixture.store.Unpin(fixture.project, "other-1")
		require.NoError(t, fixture.store.RemoveUnread(t.Context()))

		err = unpinning(t.Context(), assignment, filepath.Join(t.TempDir(), "workspace"))

		if again {
			require.NoError(t, err)
		} else {
			require.Error(t, err, "without the pin the objects are gone")
		}
	}
}

// Any other failure is summarized without a path of the host (the store's directory, the
// workspace's), its cause kept for the wide event.
func TestAFailedCheckoutNamesNoPathOfTheHost(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t)
	commit := fixture.commit(map[string]string{"a.txt": "a\n"})
	assignment := execute.Assignment{ // a commit no fetch brought into the agent's store
		ID: uuid.New(), Project: fixture.project, Commit: commit, Tree: gitInput(fixture.repository, "", "rev-parse", commit+"^{tree}"),
	}

	err := fixture.checkout(t, model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20})(t.Context(), assignment, filepath.Join(t.TempDir(), "workspace"))

	summarized, ok := errors.AsType[*execute.SummaryError](err)
	require.True(t, ok, "%v", err)
	require.Equal(t, "the sandbox could not be prepared: the workspace could not be checked out", summarized.Summary)
	require.Contains(t, err.Error(), fixture.stored(t), "the cause names the store")
}

type fixture struct {
	data       string
	project    uuid.UUID
	repository string
	store      *hostshare.Store
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	created := &fixture{data: t.TempDir(), project: uuid.New()}
	created.repository = filepath.Join(created.data, "git", created.project.String()+".git")
	git(t, "", "init", "--quiet", "--bare", created.repository)
	for _, name := range []string{"builder-collection.gate", "builder-collection.lock"} {
		require.NoError(t, os.WriteFile(filepath.Join(created.repository, name), nil, 0o644)) //nolint:gosec // G306: as the server makes them
	}
	store, err := hostshare.New(&hostshare.Options{DataDirectory: created.data, Home: t.TempDir(), Registerer: prometheus.NewRegistry()})
	require.NoError(t, err)
	created.store = store
	return created
}

func (f *fixture) commit(files map[string]string) string {
	var listing strings.Builder
	for name, content := range files {
		blob := gitInput(f.repository, content, "hash-object", "-w", "--stdin")
		fmt.Fprintf(&listing, "100644 %s\t%s\n", blob, name)
	}
	index := filepath.Join(os.TempDir(), "checkout-index-"+uuid.NewString())
	defer func() { _ = os.Remove(index) }()
	gitWith(f.repository, listing.String(), []string{"GIT_INDEX_FILE=" + index}, "update-index", "--add", "--index-info")
	tree := gitWith(f.repository, "", []string{"GIT_INDEX_FILE=" + index}, "write-tree")
	return gitInput(f.repository, "", "commit-tree", tree, "-m", "test")
}

// fetched pins the commit in the agent's store as the runs path does, under the run's id.
func (f *fixture) fetched(t *testing.T, commit string) execute.Assignment {
	t.Helper()
	run := uuid.New()
	_, err := f.store.Fetch(t.Context(), f.project, execute.Assignment{ID: run}.Pin(), commit)
	require.NoError(t, err)
	return execute.Assignment{ID: run, Project: f.project, Commit: commit, Tree: gitInput(f.repository, "", "rev-parse", commit+"^{tree}")}
}

func (f *fixture) checkout(t *testing.T, bounds model.TreeBounds) execute.Checkout {
	t.Helper()
	known := &checkout.Bounds{}
	known.Set(bounds)
	run, err := checkout.New(&checkout.Options{Store: f.store, Home: t.TempDir(), Bounds: known})
	require.NoError(t, err)
	return run
}

func git(t *testing.T, gitDirectory string, arguments ...string) string {
	t.Helper()
	return gitInput(gitDirectory, "", arguments...)
}

func gitInput(gitDirectory, input string, arguments ...string) string {
	return gitWith(gitDirectory, input, nil, arguments...)
}

func gitWith(gitDirectory, input string, environment []string, arguments ...string) string {
	if gitDirectory != "" {
		arguments = append([]string{"--git-dir=" + gitDirectory}, arguments...)
	}
	command := exec.CommandContext(context.Background(), "git", append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com"}, arguments...)...)
	command.Env = append(os.Environ(), append([]string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}, environment...)...)
	command.Stdin = strings.NewReader(input)
	output, err := command.CombinedOutput()
	if err != nil {
		panic(fmt.Sprintf("git %v: %v: %s", arguments, err, output))
	}
	return strings.TrimSpace(string(output))
}

// stored is the store that takes the project's fetches: where a pin nobody holds reads.
func (f *fixture) stored(t *testing.T) string {
	t.Helper()
	directory, err := f.store.Source(t.Context(), f.project, "none")
	require.NoError(t, err)
	return directory
}
