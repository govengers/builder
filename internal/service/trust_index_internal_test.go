package service

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

// chain is a branch's first-parent chain, newest first: commit "<name><n>" with tree "t<name><n>"
// and committer time n, for n from newest down to 1.
func chain(name string, newest int) []git.TrustMark {
	marks := make([]git.TrustMark, 0, newest)
	for n := newest; n >= 1; n-- {
		marks = append(marks, git.TrustMark{Commit: fmt.Sprintf("%s%d", name, n), Tree: fmt.Sprintf("t%s%d", name, n), Committed: int64(n)})
	}
	return marks
}

// built builds every branch of a fresh index for generation 1 from the chains.
func built(t *testing.T, index *trustIndex, project uuid.UUID, defaultBranch string, chains map[string][]git.TrustMark) {
	t.Helper()
	branches := make([]string, 0, len(chains))
	for branch := range chains {
		branches = append(branches, branch)
	}
	index.begin(project, 1, defaultBranch, branches)
	for branch, marks := range chains {
		walk, found := index.start(project, branch)
		require.True(t, found)
		require.True(t, index.install(project, branch, walk, marks[0].Commit, marks))
	}
}

func TestALookupIsCleanOnlyForAMarkedTreeOfACompleteIndexAtItsGeneration(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(100, 1000), uuid.New()
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tmain3"), "no index")
	index.begin(project, 1, "main", []string{"main", "release"})
	walk, _ := index.start(project, "main")
	require.True(t, index.install(project, "main", walk, "main3", chain("main", 3)))
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tmain3"), "release is still to be built: incomplete reads snapshot")
	walk, _ = index.start(project, "release")
	require.True(t, index.install(project, "release", walk, "release2", chain("release", 2)))

	require.Equal(t, TrustAnswer{Trust: model.TrustClean, Commit: "main1", Branch: "main"}, index.lookup(project, 1, "tmain1"), "an older first-parent commit")
	require.Equal(t, TrustAnswer{Trust: model.TrustClean, Commit: "release2", Branch: "release"}, index.lookup(project, 1, "trelease2"))
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tother"))
	require.Equal(t, snapshotAnswer, index.lookup(project, 2, "tmain1"), "another origin generation")
}

func TestTheDefaultBranchJustifiesATreeItMarksAndTheNewestCommitIsNamed(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(100, 1000), uuid.New()
	shared := []git.TrustMark{{Commit: "c3", Tree: "shared", Committed: 3}, {Commit: "c2", Tree: "own", Committed: 2}, {Commit: "c1", Tree: "shared", Committed: 1}}
	built(t, index, project, "main", map[string][]git.TrustMark{
		"main": shared, "alpha": {{Commit: "a1", Tree: "shared", Committed: 1}},
	})

	require.Equal(t, TrustAnswer{Trust: model.TrustClean, Commit: "c3", Branch: "main"}, index.lookup(project, 1, "shared"))
	index.withdraw(project, map[string]string{"main": ""})
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "shared"), "a withdrawn branch is to be built again: incomplete")
	walk, _ := index.start(project, "main")
	require.True(t, index.install(project, "main", walk, "x1", []git.TrustMark{{Commit: "x1", Tree: "other", Committed: 9}}))
	require.Equal(t, TrustAnswer{Trust: model.TrustClean, Commit: "a1", Branch: "alpha"}, index.lookup(project, 1, "shared"), "dropping one branch leaves the shared tree clean")
}

func TestAWalkBegunBeforeAMoveOrADropIsDiscarded(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(100, 1000), uuid.New()
	index.begin(project, 1, "main", []string{"main"})
	walk, _ := index.start(project, "main")
	index.withdraw(project, map[string]string{"main": ""})
	require.False(t, index.install(project, "main", walk, "main2", chain("main", 2)), "the branch was withdrawn meanwhile")
	walk, _ = index.start(project, "main")
	index.drop(project)
	require.False(t, index.install(project, "main", walk, "main2", chain("main", 2)), "the origin generation changed meanwhile")
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tmain2"))
}

func TestAFastForwardAddsItsCommitsAndTheBranchsCapEvictsItsOldest(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(3, 1000), uuid.New()
	built(t, index, project, "main", map[string][]git.TrustMark{"main": chain("main", 3)})
	walk, _ := index.start(project, "main")
	require.True(t, index.add(project, "main", walk, "main5", chain("main", 5)[:2]))
	require.False(t, index.add(project, "main", walk, "main5", chain("main", 5)[:2]), "an addition from a head the branch left is discarded")

	require.Equal(t, TrustAnswer{Trust: model.TrustClean, Commit: "main5", Branch: "main"}, index.lookup(project, 1, "tmain5"))
	require.Equal(t, model.TrustClean, index.lookup(project, 1, "tmain3").Trust)
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tmain1"), "beyond the branch's cap")
	require.Equal(t, 3, index.commits())
}

func TestTheProjectsCapEvictsTheOtherBranchesOldestFirstAndKeepsTheDefaultBranchsNewest(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(10, 8), uuid.New()
	built(t, index, project, "main", map[string][]git.TrustMark{"main": chain("main", 4), "a": chain("a", 2), "b": chain("b", 2)})
	require.Equal(t, 8, index.commits(), "at the project's cap")
	fastForward := func(branch string, marks []git.TrustMark) {
		t.Helper()
		walk, _ := index.start(project, branch)
		require.True(t, index.add(project, branch, walk, marks[0].Commit, marks))
	}
	clean := func(tree string) bool { return index.lookup(project, 1, tree).Trust == model.TrustClean }

	fastForward("main", chain("main", 6)[:2])
	require.True(t, clean("tmain6"), "the default branch's new head")
	require.True(t, clean("tmain1"), "the default branch's oldest stay for its own additions while others have marks")
	require.False(t, clean("ta1"), "the others' oldest go first")
	require.False(t, clean("tb1"))
	require.True(t, clean("ta2"))
	require.Equal(t, 8, index.commits())

	fastForward("b", chain("b", 4)[:2])
	require.False(t, clean("ta2"), "another branch's oldest go before the branch's own")
	require.True(t, clean("tb4"))
	require.False(t, clean("tb2"), "then the branch's own oldest, never the default branch's")
	for n := 1; n <= 6; n++ {
		require.True(t, clean(fmt.Sprintf("tmain%d", n)), "main %d", n)
	}
	require.Equal(t, 8, index.commits())
}

func TestAForgottenBranchLeavesTheIndexCompleteAndItsTreesSnapshot(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(10, 100), uuid.New()
	built(t, index, project, "main", map[string][]git.TrustMark{"main": chain("main", 1), "gone": chain("gone", 1)})
	index.withdraw(project, map[string]string{"gone": ""})
	require.False(t, index.complete(project))

	index.forget(project, "gone")

	require.True(t, index.complete(project))
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tgone1"))
	require.Equal(t, model.TrustClean, index.lookup(project, 1, "tmain1").Trust)
	index.clear()
	require.Equal(t, snapshotAnswer, index.lookup(project, 1, "tmain1"), "a standby answers no lookup")
}

func TestAWalkOfAFormerOriginIsRefusedAfterADropAndARebuildAtTheSameVersion(t *testing.T) {
	t.Parallel()
	index, project := newTrustIndex(100, 1000), uuid.New()
	index.begin(project, 1, "main", []string{"main"})
	former, _ := index.start(project, "main") // origin A's first build: version 0

	index.drop(project)                                              // the URL changed
	index.track(project, 2, "main", map[string]string{"main": "b1"}) // origin B's main, tracked again at version 0
	current, _ := index.start(project, "main")
	require.Equal(t, former.version, current.version, "the branch's version alone cannot tell them apart")

	require.False(t, index.install(project, "main", former, "a1", chain("a", 1)), "origin A's walk is refused by the project's epoch")
	require.True(t, index.install(project, "main", current, "b1", chain("b", 1)))
	require.Equal(t, snapshotAnswer, index.lookup(project, 2, "ta1"))
	require.Equal(t, model.TrustClean, index.lookup(project, 2, "tb1").Trust)
}
