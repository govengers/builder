package replica_test

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/replica"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	goleak.VerifyTestMain(m)
}

var keys = []seal.Key{{ID: "test", Secret: []byte("0123456789abcdef0123456789abcdef")}}

// side is one replica's data directory.
type side struct {
	directory    string
	repositories *git.Repositories
	files        *replica.Tree
}

func newSide(t *testing.T) *side {
	t.Helper()
	directory := t.TempDir()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: directory, MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	files, err := replica.NewTree(directory)
	require.NoError(t, err)
	return &side{directory: directory, repositories: repositories, files: files}
}

// project makes a project's repository.
func (s *side) project(t *testing.T) uuid.UUID {
	t.Helper()
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, s.repositories.Ensure(t.Context(), project))
	return project
}

func (s *side) git(t *testing.T, project uuid.UUID, input string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", s.repositories.Path(project)}, arguments...)...)
	command.Stdin = strings.NewReader(input)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull,
		"GIT_AUTHOR_NAME=builder", "GIT_AUTHOR_EMAIL=builder@example.com", "GIT_COMMITTER_NAME=builder", "GIT_COMMITTER_EMAIL=builder@example.com")
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
	return strings.TrimSpace(string(output))
}

// commit points ref at a new commit of one file with content.
func (s *side) commit(t *testing.T, project uuid.UUID, ref, content string) string {
	t.Helper()
	blob := s.git(t, project, content, "hash-object", "-w", "--stdin")
	tree := s.git(t, project, "100644 blob "+blob+"\tfile\n", "mktree")
	commit := s.git(t, project, "", "commit-tree", "-m", content, tree)
	s.git(t, project, "", "update-ref", ref, commit)
	return commit
}

func (s *side) refs(t *testing.T, project uuid.UUID) string {
	t.Helper()
	return s.git(t, project, "", "for-each-ref", "--format=%(objectname) %(refname)")
}

// age makes a file of the side hours old.
func (s *side) age(t *testing.T, name string) {
	t.Helper()
	s.ageBy(t, name, 3*time.Hour)
}

// ageBy makes a file of the side as old as age.
func (s *side) ageBy(t *testing.T, name string, age time.Duration) {
	t.Helper()
	old := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(filepath.Join(s.directory, filepath.FromSlash(name)), old, old))
}

// listRefs is refs for a condition that is polled.
func (s *side) listRefs(check assert.TestingT, project uuid.UUID) string {
	output, err := exec.Command("git", "-C", s.repositories.Path(project), "for-each-ref", "--format=%(objectname) %(refname)").CombinedOutput() //nolint:noctx // ends by itself
	assert.NoError(check, err, "%s", output)
	return strings.TrimSpace(string(output))
}

func (s *side) packs(check assert.TestingT, project uuid.UUID) int {
	packs, err := s.repositories.PackCount(project)
	assert.NoError(check, err)
	return packs
}

func (s *side) write(t *testing.T, name, content string) {
	t.Helper()
	path := filepath.Join(s.directory, filepath.FromSlash(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func blobName(project uuid.UUID, content string) string {
	sum := sha256.Sum256([]byte(content))
	return "blobs/" + project.String() + "/" + hex.EncodeToString(sum[:])
}

func logName() string {
	return "runs/" + uuid.Must(uuid.NewV7()).String() + "/log"
}

// contents are the copied files of a side with what they hold.
func (s *side) contents(check assert.TestingT) map[string]string {
	files, err := s.files.List()
	assert.NoError(check, err)
	return s.read(check, files)
}

// read is what the listed files hold. One that is gone since it was listed is in no contents.
func (s *side) read(check assert.TestingT, files []replica.File) map[string]string {
	contents := map[string]string{}
	for _, file := range files {
		content, err := os.ReadFile(filepath.Join(s.directory, filepath.FromSlash(file.Path)))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		assert.NoError(check, err)
		contents[file.Path] = string(content)
	}
	return contents
}

// leading is a leader serving its data directory.
type leading struct {
	*side
	// name is the process name its requests are signed for, "leader" when empty.
	name   string
	feed   *replica.Feed
	server *httptest.Server
	// epoch is the one the server leads under.
	epoch atomic.Int64
	// running and recorded are what the record says of a log: not ended, or ended at a length.
	running, recorded sync.Map
	incomplete        atomic.Bool
	// deposed is a server that does not lead: a standby, or a leader that is paused.
	deposed atomic.Bool
	// unconfirmed is a leader that does not know yet that it is paused: its commit fails.
	unconfirmed atomic.Bool
	// whileConfirming, when set, happens during the commit; lost cancels the leading periods
	// given out.
	whileConfirming atomic.Pointer[func()]
	periods         periods
	// meddle, when set, answers a request instead of the routes.
	meddle atomic.Pointer[func(http.ResponseWriter, *http.Request) bool]
}

func newLeading(t *testing.T) *leading {
	t.Helper()
	created := &leading{side: newSide(t)}
	created.epoch.Store(1)
	feed, err := replica.NewFeed(&replica.FeedOptions{
		Repositories: created.repositories, Files: created.files, Heartbeat: 50 * time.Millisecond,
		Complete:  func() bool { return !created.incomplete.Load() },
		Now:       func(context.Context) (time.Time, error) { return time.Now(), nil },
		EndedLogs: created.endedLogs,
	})
	require.NoError(t, err)
	created.feed = feed
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	routes, err := controller.NewReplicaController(&controller.ReplicaControllerOptions{Signer: signer, Feed: feed, Repositories: created.repositories, Files: created.files, Self: created.self, Leading: func() bool { return !created.deposed.Load() }, Confirm: func(context.Context) error {
		if during := created.whileConfirming.Load(); during != nil {
			(*during)()
		}
		if created.unconfirmed.Load() {
			return errors.New("not confirmed")
		}
		return nil
	}, Period: created.periods.begin})
	require.NoError(t, err)
	router := gin.New()
	routes.Register(router)
	ctx, cancel := context.WithCancel(context.Background())
	created.server = httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if meddle := created.meddle.Load(); meddle != nil && (*meddle)(writer, request) {
			return
		}
		router.ServeHTTP(writer, request)
	}))
	created.server.Config.BaseContext = func(net.Listener) context.Context { return ctx }
	created.server.Start()
	t.Cleanup(func() {
		cancel()
		created.server.Close()
	})
	return created
}

// endedLogs is the record: every log named ended with the length it has, but the running ones and
// those recorded with another length.
func (l *leading) endedLogs(_ context.Context, names []string) (map[string]int64, error) {
	ended := map[string]int64{}
	for _, name := range names {
		if _, running := l.running.Load(name); running {
			continue
		}
		if length, found := l.recorded.Load(name); found {
			ended[name] = length.(int64) //nolint:forcetypeassert // lengths only
			continue
		}
		size, found, err := l.files.Size(name)
		if err != nil {
			return nil, err
		}
		if found {
			ended[name] = size
		}
	}
	return ended, nil
}

func (l *leading) self() replica.Audience {
	return replica.Audience{Name: cmp.Or(l.name, "leader"), Epoch: l.epoch.Load()}
}

// address is the leader as a follower is told of it.
func (l *leading) address() replica.Leader {
	return replica.Leader{Address: l.server.URL, Name: cmp.Or(l.name, "leader"), Epoch: l.epoch.Load()}
}

// follower runs a follower of the leader on side until the test ends, or stop.
func follow(t *testing.T, leader *leading, standby *side, adjust ...func(*replica.FollowerOptions)) (follower *replica.Follower, stop func()) {
	t.Helper()
	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	options := &replica.FollowerOptions{
		Leader: func(context.Context) (replica.Leader, bool) {
			return leader.address(), true
		},
		Signer: signer, Repositories: standby.repositories, Files: standby.files, Record: &named{}, Emitter: wideevent.EmitterFunc(func(we *wideevent.Event) {
			if we.HasError() {
				t.Log(we.FieldsMap())
			}
		}),
		Poll: 20 * time.Millisecond, Retry: 20 * time.Millisecond,
	}
	for _, change := range adjust {
		change(options)
	}
	follower, err = replica.NewFollower(options)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	var running sync.WaitGroup
	running.Go(func() { follower.Run(ctx) })
	stop = sync.OnceFunc(func() {
		cancel()
		running.Wait()
	})
	t.Cleanup(stop)
	return follower, stop
}

// requireEqual waits until every project and file of the two sides is the same.
func requireEqual(t *testing.T, leader *leading, standby *side) {
	t.Helper()
	requireCopied(t, leader, standby, func(check *assert.CollectT, expected, actual map[string]string) {
		assert.Equal(check, expected, actual)
	})
}

// requireCopied waits until the projects of the two sides are the same, and their files as files
// says.
func requireCopied(t *testing.T, leader *leading, standby *side, files func(check *assert.CollectT, expected, actual map[string]string)) {
	t.Helper()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		projects, err := leader.repositories.Projects()
		assert.NoError(check, err)
		copies, err := standby.repositories.Projects()
		assert.NoError(check, err)
		if !assert.Equal(check, projects, copies) {
			return
		}
		for _, project := range projects {
			assert.Equal(check, leader.listRefs(check, project), standby.listRefs(check, project), "the refs of %s", project)
		}
		files(check, leader.contents(check), standby.contents(check))
	}, 60*time.Second, 100*time.Millisecond)
}

func fsck(t *testing.T, standby *side) {
	t.Helper()
	projects, err := standby.repositories.Projects()
	require.NoError(t, err)
	for _, project := range projects {
		standby.git(t, project, "", "fsck", "--connectivity-only", "--no-dangling")
	}
}

func requireComplete(t *testing.T, follower *replica.Follower) {
	t.Helper()
	require.Eventually(t, follower.Complete, 30*time.Second, 10*time.Millisecond)
}

// burst makes changes at the leader and tells them: pushes of runs on the projects, some taken
// back, and logs and files put and removed.
func burst(t *testing.T, leader *leading, projects []uuid.UUID, changes int) {
	t.Helper()
	var refs, names []string
	for change := range changes {
		project := projects[change%len(projects)]
		switch change % 5 {
		case 0, 1:
			ref := "refs/accepted/" + uuid.Must(uuid.NewV7()).String()
			leader.commit(t, project, ref, fmt.Sprint("push ", change))
			refs = append(refs, project.String()+" "+ref)
			leader.feed.ProjectChanged(project)
		case 2:
			owner, ref, _ := strings.Cut(refs[0], " ")
			refs = refs[1:]
			leader.git(t, uuid.MustParse(owner), "", "update-ref", "-d", ref)
			leader.feed.ProjectChanged(uuid.MustParse(owner))
		case 3:
			content := fmt.Sprint("file ", change)
			name := blobName(project, content)
			if change%2 == 0 {
				name = logName()
			}
			leader.write(t, name, content)
			leader.feed.FilePut(name, int64(len(content)))
			names = append(names, name)
		case 4:
			if change%10 == 9 {
				require.NoError(t, leader.files.Remove(names[0]))
				leader.feed.FileRemoved(names[0])
				names = names[1:]
			}
		}
	}
}

// An empty side becomes complete, follows a burst of changes to the same refs and files, and names
// the time until which it was whole.
func TestAFollowerBecomesAndStaysEqual(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	projects := []uuid.UUID{leader.project(t), leader.project(t), leader.project(t)}
	for _, project := range projects {
		leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
		leader.commit(t, project, "refs/pins/"+uuid.Must(uuid.NewV7()).String(), "pinned")
	}
	leader.write(t, blobName(projects[0], "old"), "old")
	leader.write(t, "runs/"+uuid.Must(uuid.NewV7()).String()+"/log.2", "a log of the layout before")

	began := time.Now()
	follower, stop := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	requireComplete(t, follower)

	burst(t, leader, projects, 200)
	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	fsck(t, standby)
	after := time.Now()
	require.Eventually(t, func() bool {
		until, err := replica.CopiedUntil(standby.directory)
		return err == nil && !until.Before(after)
	}, 10*time.Second, 10*time.Millisecond, "copied-until moves with the feed")
	until, err := replica.CopiedUntil(standby.directory)
	require.NoError(t, err)
	require.True(t, until.After(began))
	held, err := standby.repositories.HeldRuns(t.Context(), projects[0])
	require.NoError(t, err)
	expected, err := leader.repositories.HeldRuns(t.Context(), projects[0])
	require.NoError(t, err)
	require.ElementsMatch(t, expected, held)
	require.NotEmpty(t, held)
	stop()
	require.False(t, follower.Complete(), "not connected")
}

// A connection cut in the middle of the changes leaves nothing half, and the sides become equal.
func TestACutConnectionIsMended(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	projects := []uuid.UUID{leader.project(t), leader.project(t)}

	follow(t, leader, standby)
	var cutting sync.WaitGroup
	done := make(chan struct{})
	cutting.Go(func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(150 * time.Millisecond):
				leader.server.CloseClientConnections()
			}
		}
	})
	burst(t, leader, projects, 100)
	close(done)
	cutting.Wait()

	// A file removed while the connection was down stays for its grace: nobody told its removal.
	requireCopied(t, leader, standby, func(check *assert.CollectT, expected, actual map[string]string) {
		for name, content := range expected {
			assert.Equal(check, content, actual[name], name)
		}
	})
	fsck(t, standby)
}

// An answer that was cut, or that is not what the leader hashed, never takes a file's place.
func TestAFileThatArrivesCutTakesNoPlace(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	whole := strings.Repeat("whole", 100_000)
	name := blobName(project, whole)
	leader.write(t, name, whole)
	var answers atomic.Int32
	spoilt := func(writer http.ResponseWriter, request *http.Request) bool {
		if !strings.HasSuffix(request.URL.Path, name) {
			return false
		}
		answer := answers.Add(1)
		if answer > 4 {
			return false
		}
		writer.Header().Set("Trailer", replica.HashTrailer)
		writer.Header().Set(replica.SizeHeader, fmt.Sprint(len(whole)))
		body := whole[:len(whole)/2]
		if answer >= 3 { // all of its length, and other bytes
			body = strings.Repeat("other", 100_000)
		}
		_, _ = io.WriteString(writer, body)
		writer.(http.Flusher).Flush()
		switch answer {
		case 1:
			panic(http.ErrAbortHandler) // the connection breaks
		case 3: // the hash of what the leader should have sent
			sum := sha256.Sum256([]byte(whole))
			writer.Header().Set(replica.HashTrailer, hex.EncodeToString(sum[:]))
		case 4: // the hash of what it sent, which is not what the path names
			sum := sha256.Sum256([]byte(body))
			writer.Header().Set(replica.HashTrailer, hex.EncodeToString(sum[:]))
		}
		return true // ends as a whole answer would
	}
	leader.meddle.Store(&spoilt)

	follower, _ := follow(t, leader, standby)

	requireEqual(t, leader, standby)
	requireComplete(t, follower)
	require.Equal(t, int32(5), answers.Load(), "each spoilt answer was refused and the file asked again")
}

// A file the leader named and has no longer, a log pruned before its fetch or before its hash was
// asked, keeps no standby incomplete (B166).
func TestAFileTheLeaderHasNoLongerIsOwedNoMore(t *testing.T) {
	t.Parallel()
	for name, standbys := range map[string]string{"not copied yet": "", "a copy to compare": "one line\n"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			leader, standby := newLeading(t), newSide(t)
			log := logName()
			leader.write(t, log, "one line\n")
			if standbys != "" {
				standby.write(t, log, standbys)
			}
			prune := func(_ http.ResponseWriter, request *http.Request) bool {
				if strings.HasSuffix(request.URL.Path, log) {
					assert.NoError(t, os.RemoveAll(filepath.Dir(filepath.Join(leader.directory, filepath.FromSlash(log)))))
				}
				return false
			}
			leader.meddle.Store(&prune)

			follower, _ := follow(t, leader, standby)

			requireComplete(t, follower)
		})
	}
}

// A log that grew behind the line that named it is taken whole, under the hash it ends with.
func TestALogThatGrewSinceItWasNamedIsTaken(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	log := logName()
	leader.write(t, log, "one line\n")
	var grown sync.Once
	grow := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, log) {
			grown.Do(func() { leader.write(t, log, "one line\nand another\n") })
		}
		return false
	}
	leader.meddle.Store(&grow)

	follower, _ := follow(t, leader, standby)

	requireComplete(t, follower)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		content, err := os.ReadFile(filepath.Join(standby.directory, filepath.FromSlash(log)))
		assert.NoError(check, err)
		assert.Equal(check, "one line\nand another\n", string(content))
	}, time.Minute, 10*time.Millisecond)
}

// A side that is days behind loses what the leader no longer has: refs, repositories and files.
func TestASideDaysBehindBecomesEqual(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "kept")
	_, stop := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	stop()
	gone := "refs/pins/" + uuid.Must(uuid.NewV7()).String()
	standby.commit(t, project, gone, "gone at the leader")
	removed := standby.project(t)
	standby.commit(t, removed, gone, "a project that is gone")
	swept, pruned, young := blobName(project, "swept"), logName(), logName()
	standby.write(t, swept, "swept")
	standby.write(t, pruned, "pruned")
	standby.age(t, swept)
	standby.age(t, pruned)
	leader.write(t, blobName(project, "new"), "new")
	standby.write(t, young, "perhaps the only copy")
	// A repository without a ref, and one that lost its last.
	leader.project(t)
	emptied := leader.project(t)
	require.NoError(t, standby.repositories.Ensure(t.Context(), emptied))
	standby.commit(t, emptied, gone, "the last ref")

	follower, _ := follow(t, leader, standby)

	requireCopied(t, leader, standby, func(check *assert.CollectT, expected, actual map[string]string) {
		expected[young] = "perhaps the only copy" // unlisted, and too young to remove on that alone
		assert.Equal(check, expected, actual)
	})
	requireComplete(t, follower)
	require.NotContains(t, standby.refs(t, project), gone)
	require.NoDirExists(t, standby.repositories.Path(removed))
	require.Empty(t, standby.refs(t, emptied))

	leader.feed.FileRemoved(young) // told, it goes however young
	requireEqual(t, leader, standby)
}

// The files between agents reach a standby as the leader's store puts them, and leave it as the
// store removes them: the feed is the store's publisher.
func TestTheStoresFilesAreCopied(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	store, err := blobs.NewStore(filepath.Join(leader.directory, blobs.DirectoryName))
	require.NoError(t, err)
	store.Publish(leader.feed)
	follower, _ := follow(t, leader, standby)
	requireComplete(t, follower)
	content := "a test binary"
	sum := sha256.Sum256([]byte(content))
	hash := hex.EncodeToString(sum[:])

	staged, err := store.Stage(project, hash, strings.NewReader(content))
	require.NoError(t, err)
	require.NoError(t, staged.Publish())

	requireEqual(t, leader, standby)
	require.Contains(t, standby.contents(t), "blobs/"+project.String()+"/"+hash)

	store.Removing(project, hash, func(gone func()) {
		require.NoError(t, os.Remove(filepath.Join(leader.directory, blobs.DirectoryName, project.String(), hash)))
		gone()
	})

	require.Eventually(t, func() bool {
		_, found, err := standby.files.Size("blobs/" + project.String() + "/" + hash)
		return err == nil && !found
	}, 10*time.Second, 10*time.Millisecond)
}

// A leader whose own copies are not complete is followed without removing anything, and its
// followers are not complete until it says it is.
func TestAnIncompleteLeaderRemovesNothing(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	leader.incomplete.Store(true)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "there")
	leader.write(t, blobName(project, "there"), "there")
	require.NoError(t, standby.repositories.Ensure(t.Context(), project))
	only := "refs/pins/" + uuid.Must(uuid.NewV7()).String()
	standby.commit(t, project, only, "only here")
	other := standby.project(t)
	standby.write(t, blobName(project, "only here"), "only here")
	standby.age(t, blobName(project, "only here"))

	follower, _ := follow(t, leader, standby)
	require.Eventually(t, func() bool { _, ok := standby.contents(t)[blobName(project, "there")]; return ok }, 30*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return strings.Contains(standby.listRefs(t, project), "refs/bases/") }, 30*time.Second, 20*time.Millisecond)
	// Another change and several lines of life later nothing is gone.
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "later")
	leader.feed.ProjectCollected(project) // no fresh copy on its word either
	leader.feed.FileRemoved(blobName(project, "only here"))
	marker := blobName(project, "told after the removal")
	leader.write(t, marker, "told after the removal")
	leader.feed.FilePut(marker, int64(len("told after the removal")))
	require.Eventually(t, func() bool { _, ok := standby.contents(t)[marker]; return ok }, 30*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return strings.Count(standby.listRefs(t, project), "refs/bases/") == 2 }, 30*time.Second, 20*time.Millisecond)

	require.Contains(t, standby.refs(t, project), only)
	require.DirExists(t, standby.repositories.Path(other))
	require.Contains(t, standby.contents(t), blobName(project, "only here"))
	require.False(t, follower.Complete())
	until, err := replica.CopiedUntil(standby.directory)
	require.NoError(t, err)
	require.Zero(t, until)

	leader.incomplete.Store(false)

	requireEqual(t, leader, standby)
	requireComplete(t, follower)
}

// A repository no fetch mends, one that is broken, is renewed.
func TestABrokenRepositoryIsRenewed(t *testing.T) {
	t.Parallel()
	for name, breaking := range map[string]func(t *testing.T, path string){
		"its configuration": func(t *testing.T, path string) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(path, "config"), []byte("[broken"), 0o600))
		},
		"a truncated pack": func(t *testing.T, path string) {
			t.Helper()
			packs, err := filepath.Glob(filepath.Join(path, "objects", "pack", "*.pack"))
			require.NoError(t, err)
			require.NotEmpty(t, packs)
			require.NoError(t, os.Chmod(packs[0], 0o600))
			require.NoError(t, os.Truncate(packs[0], 20))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			leader, standby := newLeading(t), newSide(t)
			project := leader.project(t)
			leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
			_, stop := follow(t, leader, standby)
			requireEqual(t, leader, standby)
			stop()
			breaking(t, standby.repositories.Path(project))

			follower, _ := follow(t, leader, standby)

			requireEqual(t, leader, standby)
			requireComplete(t, follower)
			fsck(t, standby)
		})
	}
}

// push makes one commit at the leader and waits until the standby has its ref.
func push(t *testing.T, leader *leading, standby *side, project uuid.UUID, content string) {
	t.Helper()
	ref := "refs/accepted/" + uuid.Must(uuid.NewV7()).String()
	leader.commit(t, project, ref, content)
	leader.feed.ProjectChanged(project)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		assert.Contains(check, standby.listRefs(check, project), ref)
	}, 30*time.Second, 10*time.Millisecond)
}

// Every fetch adds a pack: a copy with too many is renewed, and so is one of a repository the
// leader collected, at most once in the given time.
func TestACopyIsRenewedForItsPacksAndACollection(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	_, stop := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	for number := range 40 {
		push(t, leader, standby, project, fmt.Sprint("push ", number))
	}
	require.LessOrEqual(t, standby.packs(t, project), 32)
	require.Less(t, standby.packs(t, project), 16, "renewed after the 32nd")

	leader.feed.ProjectCollected(project)
	push(t, leader, standby, project, "after the collection")
	require.Greater(t, standby.packs(t, project), 1, "the second renewal waits its time")
	stop()

	follow(t, leader, standby, func(options *replica.FollowerOptions) { options.RenewEvery = time.Nanosecond })
	push(t, leader, standby, project, "one more")
	leader.feed.ProjectCollected(project)
	require.Eventually(t, func() bool { return standby.packs(t, project) == 1 }, 30*time.Second, 10*time.Millisecond)
	requireEqual(t, leader, standby)
	fsck(t, standby)
}

// A follower stopped in the middle of a fresh copy leaves the former one and nothing else.
func TestAFreshCopyThatIsStoppedChangesNothing(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	_, stop := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	stop()
	former := standby.refs(t, project)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "later")
	require.NoError(t, os.WriteFile(filepath.Join(standby.repositories.Path(project), "config"), []byte("[broken"), 0o600))
	// The fresh copy's fetch begins and gets no answer.
	asked := make(chan struct{})
	var once sync.Once
	hang := func(_ http.ResponseWriter, request *http.Request) bool {
		if !strings.HasSuffix(request.URL.Path, "/git-upload-pack") {
			return false
		}
		once.Do(func() { close(asked) })
		<-request.Context().Done()
		return true
	}
	leader.meddle.Store(&hang)
	_, stop = follow(t, leader, standby)
	<-asked

	stop()

	require.NoError(t, os.WriteFile(filepath.Join(standby.repositories.Path(project), "config"), []byte("[core]\n\tbare = true\n"), 0o600))
	require.Equal(t, former, standby.refs(t, project))
	staged, err := os.ReadDir(filepath.Join(standby.directory, "origin-staging"))
	require.NoError(t, err)
	require.Empty(t, staged)
	fsck(t, standby)
}

// uploads answers every request of a fetch's pack with a failure while failing.
func uploads(leader *leading, failing *atomic.Bool) {
	refuse := func(writer http.ResponseWriter, request *http.Request) bool {
		if !failing.Load() || !strings.HasSuffix(request.URL.Path, "/git-upload-pack") {
			return false
		}
		writer.WriteHeader(http.StatusInternalServerError)
		return true
	}
	leader.meddle.Store(&refuse)
}

// A fetch that fails under a leader that is not complete is only tried again: what only this side
// holds stays.
func TestAFailedFetchUnderAnIncompleteLeaderKeepsEveryRef(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	leader.incomplete.Store(true)
	project := leader.project(t)
	ref := "refs/bases/" + uuid.Must(uuid.NewV7()).String()
	leader.commit(t, project, ref, "there")
	require.NoError(t, standby.repositories.Ensure(t.Context(), project))
	only := "refs/pins/" + uuid.Must(uuid.NewV7()).String()
	standby.commit(t, project, only, "only here")
	var failing atomic.Bool
	failing.Store(true)
	uploads(leader, &failing)
	failures := make(chan struct{}, 1000)
	follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Emitter = wideevent.EmitterFunc(func(we *wideevent.Event) {
			if we.HasError() && len(failures) < cap(failures) {
				failures <- struct{}{}
			}
		})
	})
	for range 3 {
		<-failures
	}
	require.Contains(t, standby.listRefs(t, project), only)

	failing.Store(false)

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		assert.Contains(check, standby.listRefs(check, project), ref)
	}, 30*time.Second, 10*time.Millisecond)
	require.Contains(t, standby.listRefs(t, project), only)
}

// renewals counts the fresh copies.
type renewals struct {
	*git.Repositories
	count atomic.Int32
}

func (r *renewals) Renew(ctx context.Context, project uuid.UUID, url string, wanted func() error) error {
	r.count.Add(1)
	return r.Repositories.Renew(ctx, project, url, wanted)
}

// A repository the leader cannot serve is not fetched whole in a loop: the waits grow, and end
// with the first copy that succeeds.
func TestFailingFreshCopiesWaitLonger(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	var failing atomic.Bool
	failing.Store(true)
	uploads(leader, &failing)
	counted := &renewals{Repositories: standby.repositories}
	follow(t, leader, standby, func(options *replica.FollowerOptions) { options.Repositories = counted })

	time.Sleep(2 * time.Second)
	// Waits of 20 ms doubled: at most 7 in 2 s, a hundred without them.
	require.GreaterOrEqual(t, counted.count.Load(), int32(2))
	require.LessOrEqual(t, counted.count.Load(), int32(8))

	failing.Store(false)

	requireEqual(t, leader, standby)
}

// A leader that changes while a fresh copy is made: the copy is dropped, the former one stands.
func TestAFreshCopyOfAFormerLeaderIsDropped(t *testing.T) {
	t.Parallel()
	leader, standby := newLeading(t), newSide(t)
	project := leader.project(t)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "base")
	_, stop := follow(t, leader, standby)
	requireEqual(t, leader, standby)
	stop()
	former := standby.refs(t, project)
	leader.commit(t, project, "refs/bases/"+uuid.Must(uuid.NewV7()).String(), "of the former leader")
	config := filepath.Join(standby.repositories.Path(project), "config")
	whole, err := os.ReadFile(config) //nolint:gosec // G304: a test's own file
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(config, []byte("[broken"), 0o600))
	// Another server leads once the fresh copy asks for its pack; the follower, which does not
	// poll here, learns of it only when it asks before the swap.
	takeover := func(_ http.ResponseWriter, request *http.Request) bool {
		if strings.HasSuffix(request.URL.Path, "/git-upload-pack") {
			leader.epoch.Store(2)
		}
		return false
	}
	leader.meddle.Store(&takeover)
	dropped := make(chan struct{}, 1000)
	_, stop = follow(t, leader, standby, func(options *replica.FollowerOptions) {
		options.Poll = time.Hour
		options.Leader = func(context.Context) (replica.Leader, bool) {
			return leader.address(), true
		}
		options.Emitter = wideevent.EmitterFunc(func(we *wideevent.Event) {
			if we.HasError() && len(dropped) < cap(dropped) {
				dropped <- struct{}{}
			}
		})
	})
	select {
	case <-dropped:
	case <-time.After(30 * time.Second):
		t.Error("the fresh copy was not dropped")
	}
	stop()

	require.NoError(t, os.WriteFile(config, whole, 0o600)) //nolint:gosec // G703: a test's own file
	require.Equal(t, former, standby.refs(t, project))
}

// Only a signature of one of the keys, of now and not seen before, is served; everything else
// learns nothing.
func TestAnUnsignedRequestLearnsNothing(t *testing.T) {
	t.Parallel()
	leader := newLeading(t)
	project := leader.project(t)
	name := blobName(project, "content")
	leader.write(t, name, "content")
	request := func(t *testing.T, path string) *http.Request {
		t.Helper()
		created, err := http.NewRequestWithContext(t.Context(), http.MethodGet, leader.server.URL+path, http.NoBody)
		require.NoError(t, err)
		return created
	}
	signed := func(t *testing.T, request *http.Request, with []seal.Key, moment time.Time) *http.Request {
		t.Helper()
		signer, err := replica.NewSigner(with, "installation", func() time.Time { return moment })
		require.NoError(t, err)
		signer.Sign(request, nil, leader.self())
		return request
	}
	status := func(t *testing.T, request *http.Request) int {
		t.Helper()
		response, err := http.DefaultTransport.RoundTrip(request)
		require.NoError(t, err)
		_, err = io.Copy(io.Discard, response.Body)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		return response.StatusCode
	}
	file := replica.FilesPath + name
	other := []seal.Key{{ID: "other", Secret: []byte("another key of thirty-two bytes!")}}

	require.Equal(t, http.StatusNotFound, status(t, request(t, file)), "unsigned")
	require.Equal(t, http.StatusNotFound, status(t, request(t, replica.ChangesPath)), "unsigned")
	require.Equal(t, http.StatusNotFound, status(t, signed(t, request(t, file), other, time.Now())), "another key")
	require.Equal(t, http.StatusNotFound, status(t, signed(t, request(t, file), keys, time.Now().Add(-2*time.Minute))), "old")
	require.Equal(t, http.StatusNotFound, status(t, signed(t, request(t, file), keys, time.Now().Add(2*time.Minute))), "of the future")
	admitted := signed(t, request(t, file), keys, time.Now())
	require.Equal(t, http.StatusOK, status(t, admitted.Clone(t.Context())))
	require.Equal(t, http.StatusNotFound, status(t, admitted.Clone(t.Context())), "replayed")
	moved := signed(t, request(t, file), keys, time.Now())
	moved.URL.RawQuery = "other=1"
	require.Equal(t, http.StatusNotFound, status(t, moved), "another query")
}

// A request's signature of an old key is admitted while SEAL_KEYS holds it.
func TestAKeyBesideTheFirstIsAccepted(t *testing.T) {
	t.Parallel()
	former := seal.Key{ID: "former", Secret: []byte("another key of thirty-two bytes!")}
	signing, err := replica.NewSigner([]seal.Key{former}, "installation", nil)
	require.NoError(t, err)
	rotated, err := replica.NewSigner(append([]seal.Key{keys[0]}, former), "installation", nil)
	require.NoError(t, err)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/path?query=1", http.NoBody)
	self := replica.Audience{Name: "leader", Epoch: 1}
	signing.Sign(request, []byte("body"), self)
	require.False(t, rotated.Verify(request, []byte("another body"), self))
	require.True(t, rotated.Verify(request, []byte("body"), self))
	_, err = replica.NewSigner(nil, "installation", nil)
	require.Error(t, err)
}

// No path leads outside the copied files: no `..`, no link, no file of another kind.
func TestOnlyCopiedFilesAreServed(t *testing.T) {
	t.Parallel()
	leader := newLeading(t)
	project := leader.project(t)
	leader.write(t, blobName(project, "content"), "content")
	leader.write(t, "installation-id", "secret")
	run := uuid.Must(uuid.NewV7()).String()
	leader.write(t, "runs/"+run+"/workspace/log", "workspace")
	outside := filepath.Join(t.TempDir(), "outside")
	require.NoError(t, os.WriteFile(outside, []byte("outside"), 0o600))
	linked := blobName(project, "linked")
	require.NoError(t, os.Symlink(outside, filepath.Join(leader.directory, filepath.FromSlash(linked))))
	inward := blobName(project, "inward")
	require.NoError(t, os.Symlink("../../installation-id", filepath.Join(leader.directory, filepath.FromSlash(inward))))
	directory := "runs/" + uuid.Must(uuid.NewV7()).String()
	require.NoError(t, os.Symlink("../installation-id", filepath.Join(leader.directory, "runs", filepath.Base(directory))))

	listed, err := leader.files.List()
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, blobName(project, "content"), listed[0].Path)
	require.Equal(t, int64(7), listed[0].Size)

	signer, err := replica.NewSigner(keys, "installation", nil)
	require.NoError(t, err)
	for _, name := range []string{
		"installation-id", "blobs/../installation-id", "blobs/" + project.String() + "/../../installation-id", "runs/" + run + "/workspace/log",
		linked, inward, directory + "/log", "git/" + project.String() + ".git/config", blobName(project, "missing"),
	} {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, leader.server.URL+replica.FilesPath+name, http.NoBody)
		require.NoError(t, err)
		signer.Sign(request, nil, leader.self())
		response, err := http.DefaultTransport.RoundTrip(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusNotFound, response.StatusCode, name)
		_, _, err = leader.files.Open(name)
		require.Error(t, err, name)
		if name != blobName(project, "missing") && name != linked && name != inward && name != directory+"/log" {
			require.Error(t, leader.files.Put(name, func(io.Writer) error { return nil }), name)
		}
	}
	require.NoFileExists(t, filepath.Join(leader.directory, "blobs", "installation-id"))
}

// named is a record that names what a test puts in it, or does not answer.
type named struct {
	mutex    sync.Mutex
	files    map[string]bool
	projects map[uuid.UUID]bool
	failed   error
}

func (n *named) Named(_ context.Context, names []string) (map[string]bool, error) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	found := map[string]bool{}
	for _, name := range names {
		found[name] = n.files[name]
	}
	return found, n.failed
}

func (n *named) Projects(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	found := map[uuid.UUID]bool{}
	for _, id := range ids {
		found[id] = n.projects[id]
	}
	return found, n.failed
}

// periods are the leading periods given out, which ended ends.
type periods struct {
	mutex sync.Mutex
	ends  []context.CancelFunc
}

func (p *periods) begin(ctx context.Context) (context.Context, context.CancelFunc) {
	period, end := context.WithCancel(ctx)
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.ends = append(p.ends, end)
	return period, end
}

func (p *periods) ended() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	for _, end := range p.ends {
		end()
	}
}
