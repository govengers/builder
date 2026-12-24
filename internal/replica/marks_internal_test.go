package replica

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// listing is a connection that is still reading the leader's list, over a tree of its own.
func listing(t *testing.T) (following *session, log string) {
	t.Helper()
	tree, err := NewTree(t.TempDir())
	require.NoError(t, err)
	return &session{
		follower: &Follower{options: FollowerOptions{Files: tree}}, files: newQueue(time.Second),
		asked: map[string][]askedMark{}, answered: make(chan struct{}, 1), localFiles: map[string]File{}, listedFiles: map[string]bool{},
	}, "runs/" + uuid.NewString() + "/log"
}

// run does the one job that waits, as a worker would.
func (s *session) run(t *testing.T) error {
	t.Helper()
	next, _, _ := s.files.take()
	require.NotNil(t, next, "no job")
	return next.run(t.Context(), 0)
}

// The walk at the connection's start found the log here: no job is made of its line in the list,
// and one that a mark waits for is answered all the same.
func TestAMarkOfALogTheWalkFoundIsAnswered(t *testing.T) {
	t.Parallel()
	following, log := listing(t)
	path := filepath.Join(following.follower.options.Files.directory, log)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("ab"), 0o600))
	following.localFiles[log] = File{Path: log, Size: 2}

	following.takeFile(Line{Kind: KindFile, Path: log, Size: 2})
	next, _, _ := following.files.take()
	require.Nil(t, next, "the list's line makes no job")
	following.takeFile(Line{Kind: KindFile, Path: log, Size: 2, Mark: "mark"})

	require.ErrorIs(t, following.run(t), errNothing)
	require.Equal(t, []string{"mark"}, following.takeAnswers())
	require.Empty(t, following.asked)
}

// A file the leader says it has no longer never comes: its mark is forgotten at once.
func TestAMarkOfAFileThatIsGoneIsForgotten(t *testing.T) {
	t.Parallel()
	following, log := listing(t)
	leader := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set(NotHereHeader, "1")
		writer.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(leader.Close)
	address, err := url.Parse(leader.URL)
	require.NoError(t, err)
	following.leader, following.client = address, leader.Client()

	following.takeFile(Line{Kind: KindFile, Path: log, Size: 2, Mark: "mark"})

	require.ErrorIs(t, following.run(t), errNothing)
	require.Empty(t, following.asked)
	require.Empty(t, following.takeAnswers())
}

// A removal takes the place of the fetch that waited for the file, and of its mark.
func TestARemovalOverAMarkedFetchLeavesNoMark(t *testing.T) {
	t.Parallel()
	following, log := listing(t)
	following.takeFile(Line{Kind: KindFile, Path: log, Size: 2, Mark: "mark"})

	following.removeFile(log)

	require.Empty(t, following.asked)
	require.ErrorIs(t, following.run(t), errNothing, "the removal of what is not here")
	next, _, _ := following.files.take()
	require.Nil(t, next)
	require.Empty(t, following.takeAnswers())
}
