package git_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/testprocess"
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

	needed, err := repositories.MirrorPackNeeded(t.Context(), project, fetched)
	require.NoError(t, err)
	require.True(t, needed)
	require.NoError(t, repositories.ImportMirror(project, fetched))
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
	require.NoError(t, repositories.ImportMirror(project, fetched))
	require.NoError(t, repositories.ResetMirror(t.Context(), project, 2), "a change of originUrl before its commit")

	err = repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "main", New: main}})

	// The transaction's own verify refuses it: nothing reads the marker before it.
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
	needed, err := repositories.MirrorPackNeeded(t.Context(), project, fetched)

	require.NoError(t, err)
	require.False(t, needed, "a restored branch costs no duplicate pack")
}

func TestARefetchsPackWithAnObjectTheRepositoryLacksIsImported(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	first := served.commitFile("README", "first\n")
	served.commitFile("README", "second\n")
	repositories, project := newMirror(t)
	runGit(t, repositories.Path(project), "-c", "protocol.file.allow=always", "fetch", "--quiet", served.directory, first+":refs/accepted/run")
	refetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	refetch.Refetch = true
	fetched, err := repositories.FetchMirror(t.Context(), refetch)
	require.NoError(t, err)

	needed, err := repositories.MirrorPackNeeded(t.Context(), project, fetched)

	require.NoError(t, err)
	require.True(t, needed, "the second commit is only in the pack")
}

func TestAnImportThatFailsLeavesNoPackBehind(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))
	require.NoError(t, err)
	require.NoError(t, os.Remove(strings.TrimSuffix(fetched.Pack, ".pack")+".idx"))

	require.Error(t, repositories.ImportMirror(project, fetched))

	linked, err := filepath.Glob(filepath.Join(repositories.Path(project), "objects", "pack", filepath.Base(fetched.Pack)))
	require.NoError(t, err)
	require.Empty(t, linked, "the pack linked before the failed index is unlinked")
}

func TestADeletionOfARefThatMovedFailsTheTransaction(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	first := served.commitFile("README", "first\n")
	second := served.commitFile("README", "second\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)

	err = repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "main", Old: first}})

	require.Error(t, err, "the deletion names the head its plan saw")
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": second}, heads)
}

func TestTheMirrorIsInNoAdvertisement(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)
	_, err = repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err, "marking again writes no second configuration entry")
	require.Equal(t, "refs/origin/", runGit(t, repositories.Path(project), "config", "--get-all", "transfer.hideRefs"))

	var advertisement strings.Builder
	require.NoError(t, repositories.Advertise(t.Context(), project, &advertisement))
	listed := runGit(t, t.TempDir(), "-c", "protocol.file.allow=always", "ls-remote", repositories.Path(project))

	require.NotContains(t, advertisement.String(), "refs/origin/", "a pusher's")
	require.NotContains(t, listed, "refs/origin/", "a fetch by path's")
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
		forward, err := repositories.FirstParentForward(t.Context(), fetched.Directory, test.old, test.new, model.NewFetchLimits(64))
		require.NoError(t, err)
		require.Equal(t, test.forward, forward, "%s -> %s", test.old, test.new)
	}
}

func TestAFailedTransactionsTextIsBounded(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	main := served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	long := strings.Repeat(strings.Repeat("x", 250)+"/", 3) + strings.Repeat("y", 200)

	err = repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: long, Old: main}})

	require.Error(t, err, "a deletion of a ref that does not exist")
	require.NotContains(t, err.Error(), long, "the origin chose the name: its text is bounded (B111)")
	require.Less(t, len(err.Error()), 700)
}

func TestAMarkerAWindowDeletedIsWrittenAgainByTheNextMark(t *testing.T) {
	t.Parallel()
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	path := repositories.Path(project)
	marker := runGit(t, path, "rev-parse", "refs/origin/generation")
	require.NoError(t, os.Remove(filepath.Join(path, "objects", marker[:2], marker[2:])), "the marker is a loose object")

	emptied, err := repositories.MarkMirror(t.Context(), project, 1)

	require.NoError(t, err)
	require.False(t, emptied, "the same generation: nothing to empty")
	require.Equal(t, "blob", runGit(t, path, "cat-file", "-t", marker), "the marker is back under its ref")
}

func TestALockFileAKilledTransactionLeftIsRemovedByTheNext(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	first := served.commitFile("README", "first\n")
	second := served.commitFile("README", "second\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)
	stale := filepath.Join(repositories.Path(project), "refs", "origin", "heads", "main.lock")
	// Under the refs lock held exclusive no git of the server holds any ref lock: a push's that a
	// killed transaction left is stale too, and goes with the mirror's (B75).
	pushing := filepath.Join(repositories.Path(project), "refs", "accepted", "run.lock")
	require.NoError(t, os.MkdirAll(filepath.Dir(pushing), 0o750))
	require.NoError(t, os.WriteFile(pushing, nil, 0o600))

	require.NoError(t, os.WriteFile(stale, []byte(first+"\n"), 0o600), "a publication's transaction killed mid-way")
	require.NoError(t, repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "main", Old: second, New: first}}))
	require.NoFileExists(t, stale)
	require.NoFileExists(t, pushing)

	require.NoError(t, os.WriteFile(stale, []byte(second+"\n"), 0o600), "a reset killed mid-way")
	require.NoError(t, repositories.ResetMirror(t.Context(), project, 2))
	require.NoFileExists(t, stale)
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	require.Empty(t, heads)
}

// A mirror transaction never removes a live writer's lock: a writer that holds the refs lock and
// its ref locks keeps them, the mirror's transaction fails without touching them, and the writer
// commits (B75).
func TestAMirrorTransactionLeavesALiveWritersLocks(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	repositories.ShortenRecoveryWait(500 * time.Millisecond)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)
	path := repositories.Path(project)
	heads, err := repositories.MirrorHeads(t.Context(), project)
	require.NoError(t, err)
	commit := preparedTransaction(t, path, "update refs/origin/heads/main "+heads["main"]+"\n")
	live := filepath.Join(path, "refs", "origin", "heads", "main.lock")
	require.FileExists(t, live)

	require.Error(t, repositories.ResetMirror(t.Context(), project, 2), "the live writer's lock keeps the reset out")
	require.FileExists(t, live, "a live writer's lock is never removed")
	require.NoError(t, commit(), "the live writer commits")
}

func TestAMirrorTransactionEndedByItsContextIsAskedToEnd(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("README", "first\n")
	repositories, project := newMirror(t)
	_, err := repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	publish(t, repositories, project, served)
	// A git whose ref transaction holds packed-refs.lock, as a deletion does, until it is asked to
	// end: SIGTERM lets it remove the lock, which no cleanup of refs/origin/ would.
	program := filepath.Join(t.TempDir(), "git")
	testprocess.WriteExecutable(t, program, `#!/bin/sh
directory=""; previous=""; transaction=""
for argument in "$@"; do
	[ "$previous" = "-C" ] && directory="$argument"
	[ "$argument" = "update-ref" ] && transaction=1
	previous="$argument"
done
if [ -n "$transaction" ]; then
	trap 'rm -f "$directory/packed-refs.lock"; exit 143' TERM
	touch "$directory/packed-refs.lock"
	while :; do sleep 0.05; done
fi
exec git "$@"
`)
	slow, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: filepath.Dir(filepath.Dir(repositories.Path(project))), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	require.Error(t, slow.ResetMirror(ctx, project, 2))

	require.NoFileExists(t, filepath.Join(repositories.Path(project), "packed-refs.lock"), "interrupted, never killed mid-transaction")
}
