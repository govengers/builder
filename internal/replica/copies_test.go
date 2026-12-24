package replica_test

import (
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/testwait"
	wideevent "github.com/govengers/wide-event-logger"
)

// awaitCopy asks for a copy of the leader's log and answers what is closed when the wait ends.
func (l *leading) awaitCopy(t *testing.T, name, content string) <-chan struct{} {
	t.Helper()
	ended := make(chan struct{})
	l.feed.AwaitCopy(t.Context(), filepath.Join(l.directory, filepath.FromSlash(name)), int64(len(content)), func() { close(ended) })
	return ended
}

func requireEnded(t *testing.T, ended <-chan struct{}) {
	t.Helper()
	select {
	case <-ended:
	case <-time.After(20 * time.Second):
		t.Fatal("the wait for a copy did not end")
	}
}

func requireWaiting(t *testing.T, ended <-chan struct{}) {
	t.Helper()
	select {
	case <-ended:
		t.Fatal("the wait ended without a copy")
	case <-time.After(500 * time.Millisecond):
	}
}

// hangFetches keeps the first count fetches of the file until release.
func (l *leading) hangFetches(t *testing.T, name string, count int32) (release func()) {
	t.Helper()
	released, seen := make(chan struct{}), &atomic.Int32{}
	meddle := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, name) && seen.Add(1) <= count {
			<-released
		}
		return false
	}
	l.meddle.Store(&meddle)
	release = sync.OnceFunc(func() { close(released) })
	t.Cleanup(release)
	return release
}

func TestWithoutAStandbyNoCopyIsWaitedFor(t *testing.T) {
	t.Parallel()
	leader := newLeading(t)
	name := logName()
	leader.write(t, name, "the log")

	requireEnded(t, leader.awaitCopy(t, name, "the log"))
}

func TestACopyIsAwaitedUntilTheStandbyHasTheFile(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	name := logName()
	release := leader.hangFetches(t, name, 1)
	leader.write(t, name, "the log")

	ended := leader.awaitCopy(t, name, "the log")

	requireWaiting(t, ended)
	release()
	requireEnded(t, ended)
	require.Equal(t, "the log", standby.contents(t)[name])
}

func TestAStandbyThatHasTheFileAnswersAtOnce(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	name := logName()
	leader.write(t, name, "the log")
	leader.feed.FilePut(name, int64(len("the log")))
	require.Eventually(t, func() bool { return standby.contents(t)[name] == "the log" }, 20*time.Second, 10*time.Millisecond)

	requireEnded(t, leader.awaitCopy(t, name, "the log"))
}

func TestAStandbyThatLeavesEndsTheWaitForItsCopy(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	follower, stop := follow(t, leader, standby)
	requireComplete(t, follower)
	name := logName()
	release := leader.hangFetches(t, name, 1)
	leader.write(t, name, "the log")
	ended := leader.awaitCopy(t, name, "the log")
	requireWaiting(t, ended)

	left := make(chan struct{})
	go func() {
		defer close(left)
		stop()
	}()

	requireEnded(t, ended)
	require.NotContains(t, standby.contents(t), name)
	release()
	<-left
}

func TestOneStandbysCopyIsEnough(t *testing.T) {
	t.Parallel()
	leader, first, second := newLeading(t), newSide(t), newSide(t)
	one, _ := follow(t, leader, first)
	other, _ := follow(t, leader, second)
	requireComplete(t, one)
	requireComplete(t, other)
	name := logName()
	release := leader.hangFetches(t, name, 1) // one of the two hangs
	leader.write(t, name, "the log")

	requireEnded(t, leader.awaitCopy(t, name, "the log"))

	require.True(t, first.contents(t)[name] == "the log" || second.contents(t)[name] == "the log")
	release()
}

// The line of an early copy and the line with a mark for the same file end in one download.
func TestAnEarlyCopyAndItsMarkAreOneDownload(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	name := logName()
	released, downloads := make(chan struct{}), &atomic.Int32{}
	meddle := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, name) && request.URL.RawQuery == "" {
			downloads.Add(1)
			<-released
		}
		return false
	}
	leader.meddle.Store(&meddle)
	t.Cleanup(sync.OnceFunc(func() {
		select {
		case <-released:
		default:
			close(released)
		}
	}))
	leader.write(t, name, "the log")

	leader.feed.FilePut(name, int64(len("the log")))
	ended := leader.awaitCopy(t, name, "the log")
	requireWaiting(t, ended)
	close(released)

	requireEnded(t, ended)
	require.EqualValues(t, 1, downloads.Load())
}

// The mark of a file is said back by every standby: the later ones meet a wait that is over, which
// is no failure of theirs.
func TestAFilesMarkThatIsOverIsNoFailure(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	failures := &atomic.Int32{}
	answered := make(chan struct{}, 2)
	meddle := func(_ http.ResponseWriter, request *http.Request) bool {
		if request.URL.Path == replica.HandoverPath {
			defer func() { answered <- struct{}{} }()
		}
		return false
	}
	leader.meddle.Store(&meddle)
	counting := func(options *replica.FollowerOptions) {
		options.Emitter = wideevent.EmitterFunc(func(we *wideevent.Event) {
			if we.FieldsMap()["name"] == "replica.acknowledge" {
				failures.Add(1)
			}
		})
	}
	one, _ := follow(t, leader, standby, counting)
	other, _ := follow(t, leader, newSide(t), counting)
	requireComplete(t, one)
	requireComplete(t, other)
	name := logName()
	leader.write(t, name, "the log")

	requireEnded(t, leader.awaitCopy(t, name, "the log"))

	for range 2 {
		requireEnded(t, answered)
	}
	testwait.Never(t, func() bool { return failures.Load() > 0 }, 500*time.Millisecond, 10*time.Millisecond, "a standby's answer failed")
	require.False(t, leader.feed.Acknowledge("any other value"))
}
