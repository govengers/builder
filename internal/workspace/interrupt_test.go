package workspace_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/workspace"
)

// An apply that fails after it changed the workspace leaves it marked: no later apply takes it,
// whatever its index still names, so a half-applied workspace never runs a job (review of W9a A2:
// a failure in the write pass left the index at the base with files gone, and an apply of the base
// to itself then passed).
func TestAWorkspaceLeftHalfAppliedIsNeverAppliedAgain(t *testing.T) {
	t.Parallel()
	for name, failing := range map[string]*failingRunner{
		"the third diff-tree, after a changed file was removed": {matches: []string{"diff-tree"}, failOn: 3},
		"update-index before it takes index.lock":               {matches: []string{"update-index", "--add"}, failOn: 1},
		"update-index --force-remove after a file was deleted":  {matches: []string{"update-index", "--force-remove"}, failOn: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := newSource(t, "sha1")
			base := source.commit(map[string]string{"changed.txt": "before\n", "deleted.txt": "deleted\n", "kept.txt": "kept\n"}, "")
			commit := source.commit(map[string]string{"changed.txt": "after\n", "kept.txt": "kept\n"}, base)
			directory := prepared(t, source, base)
			interrupted, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: failing, MaximumEntries: testMaximumEntries})
			require.NoError(t, err)

			_, err = interrupted.Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: source.treeOf(commit), Commit: commit})
			require.ErrorIs(t, err, errInjected)
			content, _ := os.ReadFile(filepath.Join(directory, "changed.txt")) //nolint:gosec // G304: a test's own workspace
			require.NotEqual(t, "before\n", string(content), "the apply had changed the workspace")

			for _, retry := range []workspace.Application{
				{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: source.treeOf(base), Commit: base},
				{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: source.treeOf(commit), Commit: commit},
			} {
				_, err = newWorkspaces(t).Apply(t.Context(), retry)
				require.ErrorIs(t, err, workspace.ErrHalfApplied)
				require.NotErrorIs(t, err, workspace.ErrTree, "the pool's failure: the sandbox is prepared cold")
			}
		})
	}
}

// A new link no file system holds is refused before the workspace changes.
func TestABadLinkIsRefusedBeforeTheWorkspaceChanges(t *testing.T) {
	t.Parallel()
	for name, target := range map[string]string{"empty": "", "with a NUL": "a\x00b", "of 4096 bytes": strings.Repeat("l", 4096)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := newSource(t, "sha1")
			base := source.commit(map[string]string{"changed.txt": "before\n"}, "")
			link := source.gitInput(target, "hash-object", "-w", "--stdin")
			changed := source.gitInput("after\n", "hash-object", "-w", "--stdin")
			tree := source.gitInput("100644 blob "+changed+"\tchanged.txt\n120000 blob "+link+"\tlink\n", "mktree")
			commit := source.git("commit-tree", tree, "-m", "bad link", "-p", base)
			directory := prepared(t, source, base)

			_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: tree, Commit: commit})

			require.ErrorIs(t, err, workspace.ErrTree)
			require.Equal(t, "before\n", readFile(t, filepath.Join(directory, "changed.txt")), "nothing changed")
			_, err = newWorkspaces(t).Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: source.treeOf(base), Commit: base})
			require.NoError(t, err, "the workspace is still at its base and unmarked")
		})
	}
}

var errInjected = errors.New("an injected failure")

// failingRunner runs every program as process.Exec does, but fails the failOn-th git command whose
// arguments hold every one of matches, before it starts.
type failingRunner struct {
	matches []string
	failOn  int
	mutex   sync.Mutex
	seen    int
}

func (r *failingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	matched := true
	for _, match := range r.matches {
		matched = matched && slices.Contains(invocation.Arguments, match)
	}
	if matched {
		r.mutex.Lock()
		r.seen++
		fail := r.seen == r.failOn
		r.mutex.Unlock()
		if fail {
			return process.Result{}, errInjected
		}
	}
	return process.Exec{}.Run(ctx, invocation)
}
