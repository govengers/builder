package git_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

func TestAFetchedStepIsImportedAndPublishedUnderTheMirrorsGeneration(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	main := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	emptied, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	require.True(t, emptied, "a new mirror is marked")
	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))
	require.NoError(t, err)

	imported, err := repositories.ImportMirror(t.Context(), project, fetched)
	require.NoError(t, err)
	require.True(t, imported)
	require.NoError(t, repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "main", New: main}}))

	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": main}, heads)
	require.Equal(t, "commit", runGit(t, repositories.Path(project), "cat-file", "-t", main), "the imported pack is seen at once")
	emptied, err = repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	require.False(t, emptied, "a mirror of the project's generation stays")
}

func TestAPublicationOfAFormerOriginPublishesNothing(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	main := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))
	require.NoError(t, err)
	_, err = repositories.ImportMirror(t.Context(), project, fetched)
	require.NoError(t, err)
	require.NoError(t, repositories.ResetMirror(t.Context(), project, 2), "a change of originUrl before its commit")

	err = repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "main", New: main}})

	require.ErrorIs(t, err, model.ErrMirrorGenerationMoved)
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Empty(t, heads)
}

func TestMarkingWithAnotherGenerationEmptiesTheMirror(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	seeds := publish(t, repositories, project, served)
	require.NotEmpty(t, seeds)

	emptied, err := repositories.MarkMirror(t.Context(), project, 2)

	require.NoError(t, err)
	require.True(t, emptied)
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Empty(t, heads)
}

func TestABranchReplacedByADirectoryOfItsNameNeedsTwoTransactions(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	main := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)
	require.NoError(t, repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "release", New: main}}))

	err = repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{
		{Branch: "release", Old: main}, {Branch: "release/1.0", New: main},
	})
	require.Error(t, err, "one transaction cannot delete release and create release/1.0")

	require.NoError(t, repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "release", Old: main}}))
	require.NoError(t, repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "release/1.0", New: main}}))
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": main, "release/1.0": main}, heads)
}

func TestARefThatMovedMeanwhileFailsTheWholeTransaction(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	first := served.commitFile("README", "first\n")
	second := served.commitFile("README", "second\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)
	runGit(t, repositories.Path(project), "update-ref", "refs/origin/heads/main", first)

	err = repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{
		{Branch: "main", Old: second, New: first}, {Branch: "other", New: first},
	})

	require.Error(t, err)
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": first}, heads, "nothing of the transaction happened")
}

func TestARefetchsPackThatTheRepositoryHoldsIsNotImported(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	head := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	runGit(t, repositories.Path(project), "-c", "protocol.file.allow=always", "fetch", "--quiet", served.directory, head+":refs/accepted/run")
	refetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	refetch.Refetch = true
	fetched, err := repositories.FetchMirror(t.Context(), refetch)
	require.NoError(t, err)
	packs := func() int {
		matches, err := filepath.Glob(filepath.Join(repositories.Path(project), "objects", "pack", "*.pack"))
		require.NoError(t, err)
		return len(matches)
	}
	before := packs()

	imported, err := repositories.ImportMirror(t.Context(), project, fetched)

	require.NoError(t, err)
	require.False(t, imported, "a restored branch costs no duplicate pack")
	require.Equal(t, before, packs())
}

func TestRepositoryBytesReadsTheObjectFiles(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("BIG", randomText(t, 128<<10))
	repositories, project := newMirror(t)
	empty, err := repositories.RepositoryBytes(project)
	require.NoError(t, err)

	publish(t, repositories, project, served)

	grown, err := repositories.RepositoryBytes(project)
	require.NoError(t, err)
	require.Greater(t, grown-empty, int64(64<<10))
	_, err = os.Stat(repositories.Path(project))
	require.NoError(t, err)
}

func TestFirstParentForwardTellsAForwardMoveFromARewrite(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	base := served.commitFile("README", "base\n")
	next := served.commitFile("README", "next\n")
	served.git("checkout", "--quiet", "-b", "topic", base)
	topic := served.commitFile("TOPIC", "topic\n")
	served.git("checkout", "--quiet", "main")
	served.git("merge", "--quiet", "--no-edit", "--no-ff", "topic")
	merged := served.git("rev-parse", "HEAD")
	served.git("checkout", "--quiet", "topic")
	served.git("merge", "--quiet", "--no-edit", "--no-ff", next) // a `git pull` merge: first parent the topic
	pulled := served.git("rev-parse", "HEAD")
	served.git("checkout", "--quiet", "main")
	repositories, project := newMirror(t)
	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main", "topic"}, nil))
	require.NoError(t, err)
	cases := []struct {
		old, new string
		forward  bool
	}{
		{old: base, new: next, forward: true},
		{old: next, new: merged, forward: true},
		{old: base, new: merged, forward: true},
		{old: next, new: pulled, forward: false},
		{old: next, new: topic, forward: false},
		{old: merged, new: merged, forward: true},
	}
	for _, test := range cases {
		forward, err := repositories.FirstParentForward(t.Context(), fetched.Directory, test.old, test.new)
		require.NoError(t, err)
		require.Equal(t, test.forward, forward, "%s -> %s", test.old, test.new)
	}
}
