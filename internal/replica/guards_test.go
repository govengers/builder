package replica_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/replica"
	"github.com/govengers/builder/internal/testwait"
)

// meddling answers the requests whose path ends in suffix with answer.
func (l *leading) meddling(suffix string, answer func(http.ResponseWriter, *http.Request)) {
	meddle := func(writer http.ResponseWriter, request *http.Request) bool {
		if !strings.HasSuffix(request.URL.Path, suffix) {
			return false
		}
		answer(writer, request)
		return true
	}
	l.meddle.Store(&meddle)
}

// answer sends body as a whole file with its own hash.
func answer(writer http.ResponseWriter, body string) {
	writer.Header().Set("Trailer", replica.HashTrailer)
	_, _ = io.WriteString(writer, body)
	sum := sha256.Sum256([]byte(body))
	writer.Header().Set(replica.HashTrailer, hex.EncodeToString(sum[:]))
}

// events are what a follower's events said, by name.
func events(seen chan<- map[string]any) func(*replica.FollowerOptions) {
	return func(options *replica.FollowerOptions) {
		options.Emitter = wideevent.EmitterFunc(func(we *wideevent.Event) {
			select {
			case seen <- we.FieldsMap():
			default:
			}
		})
	}
}

// A log that runs, or whose length is not the record's, is not copied: the one here stays. An
// ended one replaces a shorter one and a longer one that begins otherwise; a longer one of the
// same beginning is kept and named (B166).
func TestOnlyAnEndedLogTakesAPlaceAndNeverAShorterOne(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	running, cut, shorter, grown, rewritten := logName(), logName(), logName(), logName(), logName()
	for name, content := range map[string]string{running: "half", cut: "cut", shorter: "short", grown: "all of it", rewritten: "new order"} {
		leader.write(t, name, content)
	}
	for _, name := range []string{running, cut} {
		standby.write(t, name, "the whole log")
	}
	standby.write(t, shorter, "short, and more")
	standby.write(t, rewritten, "the former order, longer")
	standby.write(t, grown, "all")
	leader.running.Store(running, true)
	leader.recorded.Store(cut, int64(100))
	seen := make(chan map[string]any, 1000)

	follower, _ := follow(t, leader, standby, events(seen))
	requireComplete(t, follower)

	require.Equal(t, map[string]string{running: "the whole log", cut: "the whole log", shorter: "short, and more", grown: "all of it", rewritten: "new order"}, standby.contents(t))
	named := map[any][]any{}
	for len(seen) > 0 {
		if fields := <-seen; fields["name"] == "replica.kept_longer_log" || fields["name"] == "replica.replaced_longer_log" {
			named[fields["name"]] = append(named[fields["name"]], fields["replica"].(map[string]any)["file"]) //nolint:forcetypeassert // the event's own
		}
	}
	// A shorter log of the leader's never takes a longer one's place without a word.
	require.Equal(t, map[any][]any{"replica.kept_longer_log": {shorter}, "replica.replaced_longer_log": {rewritten}}, named)
}

// A longer log is said to be replaced once it is: a leader that gives the hash and not the file
// has taken nothing.
func TestALongerLogIsNotSaidReplacedBeforeItIs(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	name := logName()
	leader.write(t, name, "new order")
	standby.write(t, name, "the former order, longer")
	var asked atomic.Int32
	meddle := func(writer http.ResponseWriter, request *http.Request) bool {
		if !strings.HasSuffix(request.URL.Path, name) || request.URL.RawQuery != "" {
			return false
		}
		asked.Add(1)
		writer.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	leader.meddle.Store(&meddle)
	seen := make(chan map[string]any, 1000)

	follow(t, leader, standby, events(seen))

	require.Eventually(t, func() bool { return asked.Load() >= 2 }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, "the former order, longer", standby.contents(t)[name])
	for len(seen) > 0 {
		require.NotEqual(t, "replica.replaced_longer_log", (<-seen)["name"])
	}
}

// A log that arrives whole but not as long as the leader said takes no place.
func TestALogOfAnotherLengthTakesNoPlace(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	name := logName()
	leader.write(t, name, "the whole log")
	var asked atomic.Int32
	leader.meddling(name, func(writer http.ResponseWriter, _ *http.Request) {
		if asked.Add(1) == 1 {
			answer(writer, "the")
			return
		}
		answer(writer, "the whole log")
	})

	follower, _ := follow(t, leader, standby)

	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	require.Equal(t, int32(2), asked.Load())
}

// Nobody leads any more: the connection ends, and the copies are not complete.
func TestALostLeaderEndsTheConnection(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	var lost atomic.Bool
	follower, _ := follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Leader = func(context.Context) (replica.Leader, bool) {
			if lost.Load() {
				return replica.Leader{}, false
			}
			return leader.address(), true
		}
	})
	requireComplete(t, follower)

	lost.Store(true)

	require.Eventually(t, func() bool { return !follower.Complete() }, 10*time.Second, 10*time.Millisecond)
}

// Between two looks at who leads another server took over: nothing is removed or pruned on the
// former one's word.
func TestAFormerLeadersWordRemovesNothing(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	ref := "refs/pins/" + uuid.Must(uuid.NewV7()).String()
	leader.commit(t, project, ref, "pinned")
	name := blobName(project, "content")
	leader.write(t, name, "content")
	var over atomic.Bool
	failures := make(chan map[string]any, 1000)
	follower, _ := follow(t, leader, standby, events(failures), func(options *replica.FollowerOptions) {
		options.Poll = time.Hour
		options.Leader = func(context.Context) (replica.Leader, bool) {
			leading := leader.address()
			if over.Load() {
				leading.Epoch++
			}
			return leading, true
		}
	})
	requireEqual(t, leader, standby)
	requireComplete(t, follower)

	over.Store(true)
	leader.git(t, project, "", "update-ref", "-d", ref)
	leader.feed.ProjectChanged(project)
	require.NoError(t, leader.files.Remove(name))
	leader.feed.FileRemoved(name)

	// Both copies were tried again and again.
	require.Eventually(t, func() bool { return !follower.Complete() }, 30*time.Second, 10*time.Millisecond)
	require.Contains(t, standby.refs(t, project), ref)
	require.Contains(t, standby.contents(t), name)
}

// The feed says complete, the leader asked right before does not: nothing is destroyed.
func TestTheLeaderIsAskedBeforeAnythingIsDestroyed(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project, broken := leader.project(t), leader.project(t)
	ref := "refs/bases/" + uuid.Must(uuid.NewV7()).String()
	leader.commit(t, project, ref, "there")
	leader.commit(t, broken, ref, "there")
	only := "refs/pins/" + uuid.Must(uuid.NewV7()).String()
	require.NoError(t, standby.repositories.Ensure(t.Context(), project))
	standby.commit(t, project, only, "only here")
	other := standby.project(t)
	superfluous := blobName(project, "superfluous")
	standby.write(t, superfluous, "superfluous")
	standby.age(t, superfluous)
	require.NoError(t, standby.repositories.Ensure(t.Context(), broken))
	standby.commit(t, broken, only, "of a broken one")
	require.NoError(t, os.WriteFile(filepath.Join(standby.repositories.Path(broken), "config"), []byte("[broken"), 0o600))
	var asked atomic.Int32
	leader.meddling(replica.StatePath, func(writer http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		_, _ = io.WriteString(writer, `{"complete":false}`)
	})

	follower, _ := follow(t, leader, standby)

	// The pruning, the repository, the file and the fresh copy each asked, and again.
	require.Eventually(t, func() bool { return asked.Load() >= 12 }, 30*time.Second, 10*time.Millisecond)
	require.False(t, follower.Complete())
	require.Contains(t, standby.listRefs(t, project), only)
	require.DirExists(t, standby.repositories.Path(other))
	require.Contains(t, standby.contents(t), superfluous)
	content, err := os.ReadFile(filepath.Join(standby.repositories.Path(broken), "config"))
	require.NoError(t, err)
	require.Equal(t, "[broken", string(content))
}

// An object lost under a ref that does not change is found when the process first looks at the
// repository, and copied again.
func TestALostObjectIsFound(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	_, stop := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	stop()
	// The copy's objects, loose, so one can be lost.
	path := standby.repositories.Path(project)
	packs, err := filepath.Glob(filepath.Join(path, "objects", "pack", "*"))
	require.NoError(t, err)
	var pack []byte
	for _, name := range packs {
		if strings.HasSuffix(name, ".pack") {
			pack, err = os.ReadFile(name) //nolint:gosec // G304: a test's own file
			require.NoError(t, err)
		}
		require.NoError(t, os.Remove(name))
	}
	standby.git(t, project, string(pack), "unpack-objects", "-q")
	blob := leader.git(t, project, "base", "hash-object", "--stdin")
	require.NoError(t, os.Remove(filepath.Join(path, "objects", blob[:2], blob[2:])))

	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)

	requireEqual(t, leader, standby)
	fsck(t, standby)
}

// A repository left half made, which the next fetch heals first, is checked before anything is
// fetched into it: a torn object in it is never reported as held, whatever the leader may add
// (B166).
func TestAHealedRepositoryIsCheckedBeforeItIsFetchedInto(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	leader.incomplete.Store(true)
	project := leader.project(t)
	leader.commit(t, project, "refs/pins/"+uuid.Must(uuid.NewV7()).String(), "new at the leader")
	require.NoError(t, standby.repositories.Ensure(t.Context(), project))
	standby.commit(t, project, "refs/pins/"+uuid.Must(uuid.NewV7()).String(), "torn")
	blob := standby.git(t, project, "torn", "hash-object", "--stdin")
	path := standby.repositories.Path(project)
	require.NoError(t, os.Chmod(filepath.Join(path, "objects", blob[:2], blob[2:]), 0o600))
	require.NoError(t, os.Truncate(filepath.Join(path, "objects", blob[:2], blob[2:]), 5))
	held := standby.refs(t, project)
	for _, name := range []string{"HEAD", "builder-collection.lock"} {
		require.NoError(t, os.Remove(filepath.Join(path, name)))
	}

	follower, _ := follow(t, leader, standby)

	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(path, "HEAD"))
		return err == nil
	}, 10*time.Second, 10*time.Millisecond, "healed")
	testwait.Never(t, follower.Complete, 500*time.Millisecond, 10*time.Millisecond)
	require.Equal(t, held, standby.refs(t, project), "nothing was fetched into it")
	runs, err := standby.repositories.HeldRuns(t.Context(), project)
	require.Error(t, err)
	require.Empty(t, runs)
}

// A signature is for one installation and one leader: its name and its epoch.
func TestASignatureIsForOneLeader(t *testing.T) {
	t.Parallel()
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	elsewhere, err := replica.NewSigner(keys, "another installation", nil)
	require.NoError(t, err)
	asked := replica.Audience{Name: "leader", Epoch: 2}
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/path", http.NoBody)
	signer.Sign(request, nil, asked)

	require.False(t, signer.Verify(request, nil, replica.Audience{Name: "another", Epoch: 2}))
	require.False(t, signer.Verify(request, nil, replica.Audience{Name: "leader", Epoch: 3}))
	require.False(t, elsewhere.Verify(request, nil, asked))
	require.True(t, signer.Verify(request, nil, asked))
}

// A follower that lost a change is never told that it has everything up to a time, though what
// waits for it is still sent.
func TestNoMarkFollowsALostChange(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	var feed *replica.Feed
	var asked atomic.Int32
	feed, err := replica.NewFeed(&replica.FeedOptions{
		Repositories: side.repositories, Files: side.files, Heartbeat: time.Millisecond, Backlog: 2,
		Complete:  func() bool { return true },
		EndedLogs: func(context.Context, []string) (map[string]int64, error) { return nil, nil },
		Now: func(context.Context) (time.Time, error) {
			if asked.Add(1) == 2 { // the first line of life: one change more than waits
				for range 3 {
					feed.FileRemoved(logName())
				}
			}
			return time.Now(), nil
		},
	})
	require.NoError(t, err)
	var kinds []replica.Kind
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err = feed.Stream(ctx, func(line replica.Line) error {
		kinds = append(kinds, line.Kind)
		return nil
	})

	require.ErrorIs(t, err, replica.ErrLagged)
	require.NotContains(t, kinds, replica.KindAlive)
}

// A transfer that brings nothing is ended and tried again.
func TestAHangingTransferIsEnded(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	name := blobName(project, "content")
	leader.write(t, name, "content")
	var asked atomic.Int32
	leader.meddling(name, func(writer http.ResponseWriter, request *http.Request) {
		if asked.Add(1) == 1 {
			<-request.Context().Done()
			return
		}
		answer(writer, "content")
	})

	follower, _ := follow(t, leader, standby, func(options *replica.FollowerOptions) { options.TransferStall = time.Second })

	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	require.Equal(t, int32(2), asked.Load())
}

// A change that waits longer than the bound ends the completeness, though its transfer moves.
func TestALongOutstandingCopyEndsCompleteness(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	follower, _ := follow(t, leader, standby, func(options *replica.FollowerOptions) { options.TransferStall = time.Second })
	requireComplete(t, follower)
	name := blobName(project, "slow")
	var asked atomic.Int32
	leader.meddling(name, func(writer http.ResponseWriter, request *http.Request) {
		asked.Add(1)
		writer.Header().Set("Trailer", replica.HashTrailer)
		for request.Context().Err() == nil {
			_, _ = io.WriteString(writer, ".")
			writer.(http.Flusher).Flush() //nolint:forcetypeassert // the test server's writer is one
			time.Sleep(20 * time.Millisecond)
		}
	})

	leader.feed.FilePut(name, 1<<20)

	require.Eventually(t, func() bool { return asked.Load() == 1 && !follower.Complete() }, 30*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), asked.Load(), "the one transfer still runs")
}

// A collection told while the last renewal is too short ago is renewed for when its time comes,
// with nothing else told of the project.
func TestACollectionInsideTheWaitIsRenewedLater(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	counted := &renewals{Repositories: standby.repositories}
	follower, _ := follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Repositories, options.RenewEvery = counted, 2*time.Second
	})
	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	before := counted.count.Load()
	leader.feed.ProjectCollected(project)
	require.Eventually(t, func() bool { return counted.count.Load() == before+1 }, 30*time.Second, 10*time.Millisecond)

	leader.feed.ProjectCollected(project)

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		assert.Equal(check, before+2, counted.count.Load())
	}, 30*time.Second, 10*time.Millisecond)
}

// loosen leaves the copy's objects loose and answers where the blob of content is.
func loosen(t *testing.T, leader *leading, standby *side, project uuid.UUID, content string) string {
	t.Helper()
	path := standby.repositories.Path(project)
	packs, err := filepath.Glob(filepath.Join(path, "objects", "pack", "*"))
	require.NoError(t, err)
	var pack []byte
	for _, name := range packs {
		if strings.HasSuffix(name, ".pack") {
			pack, err = os.ReadFile(name) //nolint:gosec // G304: a test's own file
			require.NoError(t, err)
		}
		require.NoError(t, os.Remove(name))
	}
	standby.git(t, project, string(pack), "unpack-objects", "-q")
	blob := leader.git(t, project, content, "hash-object", "--stdin")
	return filepath.Join(path, "objects", blob[:2], blob[2:])
}

// What is lost while a follower is away from the leader is found at the next connection.
func TestAnObjectLostBetweenTwoConnectionsIsFound(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	follower, _ := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	lost := loosen(t, leader, standby, project, "base")
	require.NoError(t, os.Remove(lost))

	leader.server.CloseClientConnections()

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		_, err := os.Stat(lost)
		assert.Error(check, err, "still loose")
		assert.Positive(check, standby.packs(check, project), "copied whole")
	}, 30*time.Second, 20*time.Millisecond)
	requireComplete(t, follower)
	fsck(t, standby)
}

// held keeps a copy from ending until it is let go, whatever its context says.
type held struct {
	replica.Copies
	holding atomic.Bool
	reached chan struct{}
	release chan struct{}
}

func (h *held) Mirror(ctx context.Context, project uuid.UUID, url string, prune func() error) error {
	if h.holding.CompareAndSwap(true, false) {
		close(h.reached)
		<-h.release
		return nil
	}
	return h.Copies.Mirror(ctx, project, url, prune)
}

// A connection that is over is not complete, though a copy of its still runs and settles late.
func TestAConnectionThatIsOverIsNotComplete(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	holding := &held{Copies: standby.repositories, reached: make(chan struct{}), release: make(chan struct{})}
	var lost atomic.Bool
	follower, stop := follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Repositories = holding
		options.Leader = func(context.Context) (replica.Leader, bool) {
			return leader.address(), !lost.Load()
		}
	})
	t.Cleanup(sync.OnceFunc(func() { close(holding.release) }))
	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	holding.holding.Store(true)
	leader.feed.ProjectChanged(project)
	<-holding.reached

	lost.Store(true)

	require.Eventually(t, func() bool { return !follower.Complete() }, 10*time.Second, 10*time.Millisecond)
	testwait.Never(t, follower.Complete, 200*time.Millisecond, 10*time.Millisecond)
	holding.release <- struct{}{}
	testwait.Never(t, follower.Complete, 200*time.Millisecond, 10*time.Millisecond)
	stop()
}

// A log of the leader's name and length is the same log (B166), with its parts in another order
// too: neither it nor its hash is asked, both stay whole as they are, and no event says anything
// of it.
func TestAnEndedLogOfTheSameLengthIsNotAskedFor(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	name, short := logName(), logName()
	leader.write(t, name, "part 1\npart 2\n")
	standby.write(t, name, "part 2\npart 1\n")
	leader.write(t, short, "part 1\npart 2\n")
	standby.write(t, short, "part 1\n")
	var asked atomic.Int32
	counting := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, name) {
			asked.Add(1)
		}
		return false
	}
	leader.meddle.Store(&counting)

	var copies sync.Map
	follower, stop := follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Emitter = wideevent.EmitterFunc(func(event *wideevent.Event) {
			if fields := event.FieldsMap(); fields["name"] == "replica.copy" {
				copies.Store(fields["replica"].(map[string]any)["key"], true)
			}
		})
	})

	requireComplete(t, follower)
	stop()
	require.Equal(t, map[string]string{name: "part 2\npart 1\n", short: "part 1\npart 2\n"}, standby.contents(t), "the shorter one is fetched")
	require.Equal(t, map[string]string{name: "part 1\npart 2\n", short: "part 1\npart 2\n"}, leader.contents(t))
	require.Zero(t, asked.Load())
	_, told := copies.Load(name)
	require.False(t, told, "nothing was copied")
	_, told = copies.Load(short)
	require.True(t, told)
}

// A copy that keeps failing: the copies are not complete, however new the failure.
func TestACopyThatFailsForGoodEndsCompleteness(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	name := blobName(project, "refused")
	leader.meddling(name, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusInternalServerError)
	})

	leader.feed.FilePut(name, 7)

	require.Eventually(t, func() bool { return !follower.Complete() }, 10*time.Second, 10*time.Millisecond,
		"long before a waiting change is too old")
}

// copied-until never passes a copy that is not done: eligibility for the leadership reads it.
func TestCopiedUntilStandsStillWhileACopyIsNotDone(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	holding := &held{Copies: standby.repositories, reached: make(chan struct{}), release: make(chan struct{})}
	follower, _ := follow(t, leader, standby, func(options *replica.FollowerOptions) { options.Repositories = holding })
	t.Cleanup(sync.OnceFunc(func() { close(holding.release) }))
	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	holding.holding.Store(true)
	before := time.Now()
	leader.feed.ProjectChanged(project)
	<-holding.reached
	// The marks before the change may still be on their way.
	time.Sleep(200 * time.Millisecond)
	standing, err := replica.CopiedUntil(standby.directory)
	require.NoError(t, err)

	time.Sleep(500 * time.Millisecond) // ten lines of life

	until, err := replica.CopiedUntil(standby.directory)
	require.NoError(t, err)
	require.Equal(t, standing, until)
	holding.release <- struct{}{}
	require.Eventually(t, func() bool {
		until, err := replica.CopiedUntil(standby.directory)
		return err == nil && until.After(before.Add(700*time.Millisecond))
	}, 10*time.Second, 10*time.Millisecond)
}

// A change told before a line of life takes its time is sent before that line.
func TestWhatWaitsIsSentBeforeTheMark(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	var feed *replica.Feed
	var asked atomic.Int32
	feed, err := replica.NewFeed(&replica.FeedOptions{
		Repositories: side.repositories, Files: side.files, Heartbeat: time.Millisecond,
		Complete:  func() bool { return true },
		EndedLogs: func(context.Context, []string) (map[string]int64, error) { return nil, nil },
		Now: func(context.Context) (time.Time, error) {
			if asked.Add(1) == 2 {
				feed.FileRemoved(logName())
			}
			return time.Now(), nil
		},
	})
	require.NoError(t, err)
	var kinds []replica.Kind
	enough := errors.New("enough")

	for range 20 { // the change and the heartbeat race only without the drain
		kinds = nil
		asked.Store(0)
		err = feed.Stream(t.Context(), func(line replica.Line) error {
			kinds = append(kinds, line.Kind)
			if line.Kind == replica.KindAlive {
				return enough
			}
			return nil
		})
		require.ErrorIs(t, err, enough)
		require.Equal(t, []replica.Kind{replica.KindHead, replica.KindListed, replica.KindRemoved, replica.KindAlive}, kinds)
	}
}

// What a stopped copy left beside a file's place goes at the start, before anyone is followed.
func TestAStoppedCopysLeftoversGoAtTheStart(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	run, copied := uuid.Must(uuid.NewV7()).String(), ".copy-"+uuid.NewString()
	left := []string{"runs/" + run + "/" + copied, "blobs/" + project.String() + "/" + copied, copied}
	// Called alike, but no copy's: another name, or a place no copy writes to.
	others := []string{".copy-important", "git/" + copied, "runs/" + run + "/workspace/" + copied, "runs/" + run + "/.copy-example", "runs/other/" + copied}
	for _, name := range append(append([]string{}, left...), others...) {
		standby.write(t, name, "half")
	}

	require.NoError(t, standby.files.RemoveLeftovers())
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)

	for _, name := range left {
		require.NoFileExists(t, filepath.Join(standby.directory, filepath.FromSlash(name)))
	}
	for _, name := range others {
		require.FileExists(t, filepath.Join(standby.directory, filepath.FromSlash(name)))
	}
}

// Nothing behind a link is removed as a leftover.
func TestNoLeftoverIsRemovedBehindALink(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	behind := "git/" + uuid.Must(uuid.NewV7()).String() + "/.copy-" + uuid.NewString()
	side.write(t, behind, "another's")
	require.NoError(t, os.Symlink("git", filepath.Join(side.directory, "runs")))

	require.Error(t, side.files.RemoveLeftovers())

	require.FileExists(t, filepath.Join(side.directory, filepath.FromSlash(behind)))
}

// A hash is the file's that is there now: another one under the name, of the same size and time of
// change, is read anew.
func TestAHashIsNotKeptForAnotherFile(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	name := logName()
	side.write(t, name, "part 1\npart 2\n")
	side.age(t, name)
	place := filepath.Join(side.directory, filepath.FromSlash(name))
	before, err := os.Stat(place)
	require.NoError(t, err)
	former, err := side.files.Hash(name)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(place+".next", []byte("part 2\npart 1\n"), 0o600))
	require.NoError(t, os.Chtimes(place+".next", before.ModTime(), before.ModTime()))
	require.NoError(t, os.Rename(place+".next", place))

	now, err := side.files.Hash(name)
	require.NoError(t, err)
	require.NotEqual(t, former, now)
}

// A file between agents of the right size and the wrong bytes is fetched again.
func TestABlobOfTheRightSizeAndWrongBytesIsReplaced(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	name := blobName(leader.project(t), "12345")
	leader.write(t, name, "12345")
	standby.write(t, name, "54321")

	follower, _ := follow(t, leader, standby)

	requireComplete(t, follower)
	requireEqual(t, leader, standby)
}

// The feed said complete, and the leader turned incomplete before the next line of life: a removal
// it tells removes nothing.
func TestALeaderThatTurnedIncompleteRemovesNoFile(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	name := logName()
	leader.write(t, name, "the only copy")
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	requireEqual(t, leader, standby)
	var asked atomic.Int32
	leader.meddling(replica.StatePath, func(writer http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		_, _ = io.WriteString(writer, `{"complete":false}`)
	})

	leader.feed.FileRemoved(name)

	require.Eventually(t, func() bool { return asked.Load() >= 3 }, 10*time.Second, 10*time.Millisecond)
	require.Contains(t, standby.contents(t), name)
}

// An object whose file is torn is there by its name and reaches nowhere a connectivity check
// looks: the first look of a process reads it.
func TestATornObjectIsFoundAtAProcessStart(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	require.NoError(t, standby.repositories.Ensure(t.Context(), project))
	standby.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	blob := standby.git(t, project, "base", "hash-object", "--stdin")
	torn := filepath.Join(standby.repositories.Path(project), "objects", blob[:2], blob[2:])
	require.NoError(t, os.Chmod(torn, 0o600))
	require.NoError(t, os.Truncate(torn, 5))
	standby.git(t, project, "", "fsck", "--connectivity-only", "--no-progress") // which passes it

	follower, _ := follow(t, leader, standby)

	requireComplete(t, follower)
	fsck(t, standby)
	require.Equal(t, "base", standby.git(t, project, "", "cat-file", "blob", blob))
}

// The size told of an opened file is that file's, whatever is renamed over its name.
func TestAnOpenedFilesSizeIsItsOwn(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	name := logName()
	side.write(t, name, "short")
	place := filepath.Join(side.directory, filepath.FromSlash(name))
	done := make(chan struct{})
	var renaming sync.WaitGroup
	renaming.Go(func() {
		for round := 0; ; round++ {
			select {
			case <-done:
				return
			default:
			}
			next := place + ".next"
			assert.NoError(t, os.WriteFile(next, []byte(strings.Repeat("x", 1+round%2*100)), 0o600))
			assert.NoError(t, os.Rename(next, place))
		}
	})
	defer renaming.Wait()
	defer close(done)
	for range 5000 {
		file, size, err := side.files.Open(name)
		require.NoError(t, err)
		content, err := io.ReadAll(file)
		require.NoError(t, err)
		require.NoError(t, file.Close())
		require.Len(t, content, int(size))
	}
}

// A request without a signature of now is answered before any of it is read, and a GET's body
// never is.
func TestNothingIsReadOfAnUnsignedRequest(t *testing.T) {
	t.Parallel()
	leader := newLeading(t)
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	routes, err := controller.NewReplicaController(&controller.ReplicaControllerOptions{Signer: signer, Feed: leader.feed, Repositories: leader.repositories, Files: leader.files, Self: leader.self, Leading: func() bool { return true }, Confirm: func(context.Context) error { return nil }, Period: context.WithCancel})
	require.NoError(t, err)
	router := gin.New()
	routes.Register(router)
	upload := replica.RepositoriesPath + uuid.NewString() + ".git/git-upload-pack"
	for name, request := range map[string]struct {
		method, path string
		signed       bool
		status       int
	}{
		"an unsigned post": {method: http.MethodPost, path: upload, status: http.StatusNotFound},
		"a signed get":     {method: http.MethodGet, path: replica.StatePath, signed: true, status: http.StatusOK},
	} {
		body := &counted{Reader: strings.NewReader("a body")}
		sent := httptest.NewRequestWithContext(t.Context(), request.method, request.path, body)
		if request.signed {
			signer.Sign(sent, nil, leader.self())
		}
		answered := httptest.NewRecorder()

		router.ServeHTTP(answered, sent)

		require.Equal(t, request.status, answered.Code, name)
		require.Zero(t, body.reads, name)
	}
}

// A standby and a paused leader tell no feed and no state; a standby still serves what it has.
func TestOnlyALeaderTellsItsFeedAndState(t *testing.T) {
	t.Parallel()
	server := newLeading(t)
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	asked := func(path string) int {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.server.URL+path, http.NoBody)
		require.NoError(t, err)
		signer.Sign(request, nil, server.self())
		answered, err := server.server.Client().Do(request)
		require.NoError(t, err)
		require.NoError(t, answered.Body.Close())
		return answered.StatusCode
	}
	require.NoError(t, server.repositories.Ensure(t.Context(), uuid.Must(uuid.NewV7())))
	require.Equal(t, http.StatusOK, asked(replica.StatePath))
	server.deposed.Store(true)

	require.Equal(t, http.StatusNotFound, asked(replica.StatePath))
	require.Equal(t, http.StatusNotFound, asked(replica.ChangesPath))
	projects, err := server.repositories.Projects()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, asked(replica.RepositoriesPath+projects[0].String()+".git/info/refs?service=git-upload-pack"))
}

type counted struct {
	io.Reader
	reads int
}

func (c *counted) Read(data []byte) (int, error) {
	c.reads++
	return c.Reader.Read(data)
}

// A first list of very many files is queued and worked off in a time that grows with their number,
// not with its square.
// Not parallel: what it times shares the machine with no other test of the package.
func TestAVeryLongListIsQueuedQuickly(t *testing.T) { //nolint:paralleltest // alone, as above
	began := time.Now()

	replica.QueueChanges(200_000)

	// Seconds under the race detector; a queue that walks its list takes minutes.
	require.Less(t, time.Since(began), time.Minute)
}

// asked notes what a follower asks the record about.
type asked struct {
	named
	names sync.Map
}

func (a *asked) Named(ctx context.Context, names []string) (map[string]bool, error) {
	for _, name := range names {
		a.names.Store(name, true)
	}
	return a.named.Named(ctx, names)
}

// The removal of a file that is not here costs nothing (B166): a pass prunes thousands of runs at
// once, and a standby may have none of their logs.
func TestARemovalOfAFileThatIsNotHereAsksNobody(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	there, absent := logName(), logName()
	leader.write(t, there, "a log\n")
	record := &asked{}
	var confirmed atomic.Int32
	counting := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, replica.StatePath) {
			confirmed.Add(1)
		}
		return false
	}
	leader.meddle.Store(&counting)
	follower, stop := follow(t, leader, standby, func(options *replica.FollowerOptions) { options.Record = record })
	requireComplete(t, follower)
	require.NoError(t, os.Remove(filepath.Join(leader.directory, filepath.FromSlash(there))))

	leader.feed.FileRemoved(there)
	leader.feed.FileRemoved(absent)

	require.Eventually(t, func() bool { return len(standby.contents(t)) == 0 }, 10*time.Second, 10*time.Millisecond)
	stop()
	_, queried := record.names.Load(absent)
	require.False(t, queried)
	require.Equal(t, int32(1), confirmed.Load(), "for the file that was here")
}
