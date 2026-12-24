package git_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// With standbys an accept writes P(T) also where the base's ref waits (B167), and a second accept does not
// bring back a base that was retired (B75).
func TestAnAcceptWritesTheSnapshotCommitAndKeepsARetiredBaseRetired(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20, MaximumBaseRefs: 1, KeepPacks: true})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	land := func(content string) (uuid.UUID, model.Snapshot) {
		run, caller := uuid.Must(uuid.NewV7()), newCheckout(t)
		caller.write("main.go", content)
		commit := caller.snapshot()
		caller.git("push", "--quiet", repositories.Path(project), commit+":refs/runs/"+run.String())
		snapshot, err := repositories.Snapshot(t.Context(), project, run)
		require.NoError(t, err)
		return run, snapshot
	}
	first, snapshot := land("package main\n")

	require.NoError(t, repositories.Accept(t.Context(), project, first, snapshot, false))

	commit, err := git.BaseCommitID(snapshot.Tree)
	require.NoError(t, err)
	_, err = repositories.TreeOf(t.Context(), project, commit)
	require.NoError(t, err)
	require.NotContains(t, advertised(t, repositories, project), "refs/bases/")

	require.NoError(t, repositories.Accept(t.Context(), project, first, snapshot, true))
	second, other := land("package other\n")
	require.NoError(t, repositories.Accept(t.Context(), project, second, other, true))
	require.NoError(t, repositories.RetireBases(t.Context(), project, noOpenRuns))
	require.NoError(t, repositories.Accept(t.Context(), project, first, snapshot, true))

	bases := advertised(t, repositories, project)
	require.NotContains(t, bases, "refs/bases/"+first.String())
	require.Contains(t, bases, "refs/bases/"+second.String())
}

// A kept body leaves out its parent only where a base ref names it: of an unpublished parent the
// record may hold nothing, so the body brings it.
func TestAKeptBodyLeavesOutAPublishedBaseAlone(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("kept.go", "package kept\n")
	parent := caller.commit(caller.tree())
	caller.write("new.go", "package kept // new\n")
	commit := caller.commit(caller.tree(), parent)
	run, base := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/runs/"+run.String())
	body := func() string {
		var made strings.Builder
		leftOut, err := repositories.PackOf(t.Context(), project, run, commit, &made)
		require.NoError(t, err)
		require.Equal(t, strings.Contains(advertised(t, repositories, project), "refs/bases/"), leftOut == parent, "the parent left out is the one a base names")
		return made.String()
	}
	replayed := func(body string) error {
		return repositories.Replay(t.Context(), uuid.Must(uuid.NewV7()), run, commit, strings.NewReader(body))
	}

	require.NoError(t, replayed(body()), "whole")
	caller.git("-C", repositories.Path(project), "update-ref", "refs/bases/"+base.String(), parent)

	require.Error(t, replayed(body()), "a replica without the base cannot take what leans on it")
}
