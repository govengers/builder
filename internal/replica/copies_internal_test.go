package replica

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A follower that falls behind is dropped, and with it the question it would have answered.
func TestAStandbyThatFallsBehindEndsTheWaitForItsCopy(t *testing.T) {
	t.Parallel()
	tree, err := NewTree(t.TempDir())
	require.NoError(t, err)
	feed := &Feed{
		options:   FeedOptions{Files: tree, Backlog: 1},
		followers: map[*subscription]struct{}{}, awaited: map[string]*awaitedCopy{},
	}
	_, leave := feed.follow() // never reads its lines
	defer leave()
	ended := make(chan struct{})

	log := filepath.Join(tree.directory, "runs", uuid.NewString(), "log")
	feed.AwaitCopy(t.Context(), log, 1, func() { close(ended) }) // fills the backlog
	feed.publish(Line{Kind: KindFile})

	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the wait for a copy did not end")
	}
}

// A wait that its caller gives up leaves nothing at the feed.
func TestAWaitForACopyThatIsGivenUpLeavesNothing(t *testing.T) {
	t.Parallel()
	tree, err := NewTree(t.TempDir())
	require.NoError(t, err)
	feed := &Feed{options: FeedOptions{Files: tree, Backlog: 4}, followers: map[*subscription]struct{}{}, awaited: map[string]*awaitedCopy{}}
	_, leave := feed.follow()
	defer leave()
	ctx, cancel := context.WithCancel(t.Context())

	feed.AwaitCopy(ctx, filepath.Join(tree.directory, "runs", uuid.NewString(), "log"), 1, func() { t.Error("ended") })
	cancel()

	require.Eventually(t, func() bool {
		feed.mutex.Lock()
		defer feed.mutex.Unlock()
		return len(feed.awaited) == 0
	}, 10*time.Second, time.Millisecond)
}

// A follower keeps no mark of a file that does not come.
func TestAMarkOfAFileThatDoesNotComeIsForgotten(t *testing.T) {
	t.Parallel()
	following := &session{asked: map[string][]askedMark{}}

	following.ask(Line{Path: "a", Size: 2, Mark: "no room"})
	following.unask("a", 2)
	require.Empty(t, following.asked)

	following.ask(Line{Path: "a", Size: 2, Mark: "never came"})
	following.asked["a"][0].since = time.Now().Add(-2 * askedFor)
	following.ask(Line{Path: "b", Size: 2, Mark: "later"})
	require.NotContains(t, following.asked, "a")
	require.Len(t, following.asked["b"], 1)
}

// A copy that was kept is not said to be on the disk while the disk cannot be synced.
func TestAMarkOfAFileThatCannotBeSyncedIsNotAnswered(t *testing.T) {
	t.Parallel()
	failing := errors.New("a failing disk")
	for name, one := range map[string]struct {
		broken func(log string) string
		fails  bool
	}{
		"synced":    {broken: func(string) string { return "" }},
		"file":      {broken: func(log string) string { return log }, fails: true},
		"directory": {broken: filepath.Dir, fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tree, err := NewTree(t.TempDir())
			require.NoError(t, err)
			log := "runs/" + uuid.NewString() + "/log"
			require.NoError(t, os.MkdirAll(filepath.Join(tree.directory, filepath.Dir(log)), 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(tree.directory, log), []byte("ab"), 0o600)) // by another hand
			tree.FailSyncs(func(synced string) error {
				if synced == one.broken(log) {
					return failing
				}
				return nil
			})
			following := &session{follower: &Follower{options: FollowerOptions{Files: tree}}, asked: map[string][]askedMark{}, answered: make(chan struct{}, 1)}

			following.ask(Line{Path: log, Size: 2, Mark: "mark"})
			following.have(log, 2)

			if one.fails {
				require.Empty(t, following.takeAnswers())
				require.True(t, tree.Failed())
				return
			}
			require.Equal(t, []string{"mark"}, following.takeAnswers())
		})
	}
}
