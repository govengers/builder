package service_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// housekeepingClock is housekeeping's clock in a test: the real time moved by an offset.
type housekeepingClock struct {
	offset atomic.Int64
}

func (c *housekeepingClock) now() time.Time { return time.Now().Add(time.Duration(c.offset.Load())) }

// newHousekeeping is a test application whose housekeeping runs on clock, with the project
// builder and its repository.
func newHousekeeping(t *testing.T, clock *housekeepingClock, options testapplication.ExecutionOptions) (*testapplication.Application, uuid.UUID) {
	t.Helper()
	options.HousekeepingNow = clock.now
	application := testapplication.NewWithExecution(t, postgres, options)
	projectID, _ := project(t, application)
	return application, projectID
}

// pushedRun requests a run, pushes a snapshot holding content over the git remote as the CLI
// does, and waits for its execution; it answers the run and its commit.
func pushedRun(t *testing.T, application *testapplication.Application, content string) (uuid.UUID, string) {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", content)
	commit := caller.Snapshot()
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	run := awaitExecution(t, application, requested.ID)
	require.Equal(t, model.VerdictGreen, run.Verdict)
	return requested.ID, commit
}

// endedAgo moves the end of a finished run into the past.
func endedAgo(t *testing.T, application *testapplication.Application, run uuid.UUID, ago time.Duration) {
	t.Helper()
	tag, err := application.Pool.Exec(t.Context(), "UPDATE run_files SET ended_at = now() - make_interval(secs => $2) WHERE run_id = $1", run, ago.Seconds())
	require.NoError(t, err)
	require.Equal(t, int64(1), tag.RowsAffected())
}

// pass runs one housekeeping pass on a wide event of its own and answers its fields.
func pass(t *testing.T, application *testapplication.Application) map[string]any {
	t.Helper()
	name := "test.housekeeping." + uuid.NewString()
	we := wideevent.Begin(application.Events, name)
	require.NoError(t, application.Execution.Housekeeping.Pass(wideevent.NewContext(t.Context(), we)))
	we.Emit()
	return application.Events.Await(t, "name", name)
}

// refExists says whether the project's repository has the ref.
func refExists(t *testing.T, application *testapplication.Application, projectID uuid.UUID, ref string) bool {
	t.Helper()
	return gitSucceeds(t, application.Execution.Remote.Path(projectID), "show-ref", "--verify", "--quiet", ref)
}

// objectExists says whether the project's repository holds the object.
func objectExists(t *testing.T, application *testapplication.Application, projectID uuid.UUID, object string) bool {
	t.Helper()
	return gitSucceeds(t, application.Execution.Remote.Path(projectID), "cat-file", "-e", object)
}

// gitSucceeds runs git in the repository with an empty configuration and says whether it
// succeeded.
func gitSucceeds(t *testing.T, repository string, arguments ...string) bool {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", repository}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	return command.Run() == nil
}

// removed is the counter of what housekeeping removed, of kind.
func removed(t *testing.T, application *testapplication.Application, kind model.RemovedKind) float64 {
	t.Helper()
	return gathered(t, application, "builder_housekeeping_removed_total", "kind", string(kind))
}

// gathered is the value of the metric's series whose label holds value; an empty label takes the
// metric's one series.
func gathered(t *testing.T, application *testapplication.Application, name, label, value string) float64 {
	t.Helper()
	families, err := application.Execution.Metrics.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if label == "" || hasLabel(metric, label, value) {
				return valueOf(metric)
			}
		}
	}
	t.Fatalf("no series %s{%s=%q}", name, label, value)
	return 0
}

func hasLabel(metric *dto.Metric, label, value string) bool {
	for _, pair := range metric.GetLabel() {
		if pair.GetName() == label && pair.GetValue() == value {
			return true
		}
	}
	return false
}

// valueOf is a counter's or a gauge's value, or a histogram's count of observations.
func valueOf(metric *dto.Metric) float64 {
	switch {
	case metric.GetCounter() != nil:
		return metric.GetCounter().GetValue()
	case metric.GetHistogram() != nil:
		return float64(metric.GetHistogram().GetSampleCount())
	default:
		return metric.GetGauge().GetValue()
	}
}

func TestAPassPrunesTheFilesAndTheRefOfARunPastTheRetentionOnly(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	old, oldCommit := pushedRun(t, application, "package old\n")
	recent, _ := pushedRun(t, application, "package recent\n")
	endedAgo(t, application, old, 31*24*time.Hour)
	runs := filepath.Join(application.Execution.DataDirectory, "runs")
	require.FileExists(t, filepath.Join(runs, old.String(), "log"))

	fields := pass(t, application)

	pruned, err := application.Runs.ByID(t.Context(), old)
	require.NoError(t, err)
	require.NotNil(t, pruned.FilesPrunedAt, "the record says it (B75)")
	require.Equal(t, model.RunStateFinished, pruned.State, "the row stays")
	require.NoDirExists(t, filepath.Join(runs, old.String()))
	require.False(t, refExists(t, application, projectID, "refs/accepted/"+old.String()))
	require.True(t, refExists(t, application, projectID, "refs/bases/"+old.String()), "a base ref is never removed (B68)")
	require.True(t, objectExists(t, application, projectID, oldCommit), "an object younger than the grace survives the collection")

	kept, err := application.Runs.ByID(t.Context(), recent)
	require.NoError(t, err)
	require.Nil(t, kept.FilesPrunedAt)
	require.FileExists(t, filepath.Join(runs, recent.String(), "log"))
	require.True(t, refExists(t, application, projectID, "refs/accepted/"+recent.String()))

	_, err = application.Execution.LogService.Follow(t.Context(), old)
	require.ErrorIs(t, err, model.ErrFilesPruned)
	require.InDelta(t, 1, removed(t, application, model.RemovedLog), 0)
	require.InDelta(t, 1, removed(t, application, model.RemovedRef), 0)
	require.Equal(t, "completed", fields["housekeeping"].(map[string]any)["result"])
	require.InDelta(t, 1, fields["housekeeping"].(map[string]any)["marked"], 0)

	again := pass(t, application)
	require.InDelta(t, 0, again["housekeeping"].(map[string]any)["marked"], 0, "a second pass finds nothing to do")
	require.InDelta(t, 1, removed(t, application, model.RemovedLog), 0)
}

// removedCopies are the files the standbys were told are gone.
type removedCopies struct {
	mutex sync.Mutex
	names []string
}

func (r *removedCopies) FileRemoved(name string) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.names = append(r.names, name)
}

func (r *removedCopies) told() []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return slices.Clone(r.names)
}

// The standbys are told of every generation of a log whose directory a pass removed, behind the
// removal, and of nothing else (B166).
func TestAPassTellsTheStandbysOfTheLogsItRemoved(t *testing.T) {
	t.Parallel()
	clock, copies := &housekeepingClock{}, &removedCopies{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{HousekeepingCopies: copies})
	old, _ := pushedRun(t, application, "package old\n")
	recent, _ := pushedRun(t, application, "package recent\n")
	endedAgo(t, application, old, 31*24*time.Hour)
	directory := filepath.Join(application.Execution.DataDirectory, "runs", old.String())
	require.NoError(t, os.WriteFile(filepath.Join(directory, "log.3"), []byte("a later attempt's"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "other"), []byte("no log"), 0o600))

	pass(t, application)

	require.NoDirExists(t, directory)
	require.ElementsMatch(t, []string{runlog.Name(old, 1), runlog.Name(old, 3)}, copies.told())
	require.FileExists(t, filepath.Join(application.Execution.DataDirectory, "runs", recent.String(), "log"))
}

// The caches of an image the project left go once no run used them for two days, but the
// project's newest; the per-project build and lint caches of a server before the split go at
// once; a name the server does not write is never touched; each removal is on the pass's event
// (B70, B75).
func TestAPassRemovesTheCachesOfImagesTheProjectLeft(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	project := filepath.Join(application.Execution.DataDirectory, "cache", projectID.String())
	images := filepath.Join(project, "images")
	namespace := func(fill byte, age time.Duration) string {
		directory := filepath.Join(images, strings.Repeat(string(fill), 64))
		require.NoError(t, os.MkdirAll(filepath.Join(directory, "go-build"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(directory, "go-build", "entry"), []byte("x"), 0o600))
		used := clock.now().Add(-age)
		require.NoError(t, os.Chtimes(directory, used, used))
		return directory
	}
	left := namespace('a', 10*24*time.Hour)
	justLeft := namespace('b', 3*24*time.Hour)
	recent := namespace('c', 24*time.Hour)
	newest := namespace('d', time.Hour)
	foreign := filepath.Join(images, "not-ours")
	require.NoError(t, os.MkdirAll(foreign, 0o750))
	old := clock.now().Add(-30 * 24 * time.Hour)
	require.NoError(t, os.Chtimes(foreign, old, old))
	legacy := filepath.Join(project, "go-build")
	require.NoError(t, os.MkdirAll(legacy, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(legacy, "entry"), []byte("a result of every image"), 0o600))
	downloads := filepath.Join(project, "go-mod")
	require.NoError(t, os.MkdirAll(downloads, 0o750))

	fields := pass(t, application)

	require.NoDirExists(t, left)
	require.NoDirExists(t, justLeft)
	require.DirExists(t, recent, "used within two days: a run may still mount it")
	require.DirExists(t, newest)
	require.DirExists(t, foreign, "a name the server does not write")
	require.NoDirExists(t, legacy, "the build cache of every image, from before the split")
	require.DirExists(t, downloads, "downloads are the project's")
	removals := fields["housekeeping"].(map[string]any)["cache_removals"].([]map[string]any)
	removed := map[string]bool{}
	for _, removal := range removals {
		require.Equal(t, projectID.String(), removal["project"])
		require.Contains(t, removal, "unused_seconds")
		removed[removal["cache"].(string)] = true
	}
	require.Equal(t, map[string]bool{"go-build": true, "images/" + filepath.Base(left): true, "images/" + filepath.Base(justLeft): true}, removed)

	clock.offset.Store(int64(30 * 24 * time.Hour))
	pass(t, application)
	require.DirExists(t, newest, "the image a run used last stays, however old")
	require.NoDirExists(t, recent)
}

// A packed-refs.lock a killed git left would fail every deletion of a ref: a pass removes it
// under the repository's refs lock before it deletes the refs, and says so on its event (B75).
func TestAPassRemovesAStalePackedRefsLockBeforeItDeletesRefs(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	old, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, old, 31*24*time.Hour)
	lock := filepath.Join(application.Execution.Remote.Path(projectID), "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))

	fields := pass(t, application)

	require.NoFileExists(t, lock)
	require.False(t, refExists(t, application, projectID, "refs/accepted/"+old.String()), "the deletion passed")
	housekeeping := fields["housekeeping"].(map[string]any)
	require.Equal(t, "completed", housekeeping["result"])
	locks := housekeeping["stale_ref_locks"].([]map[string]any)
	require.Len(t, locks, 1)
	require.Equal(t, projectID.String(), locks[0]["repository"])
	require.Equal(t, 1, locks[0]["files"])
	require.Contains(t, locks[0], "oldest_seconds")
}

// staleLocks is a StaleLockRemote whose repositories answer as the test says.
type staleLocks struct {
	projects []uuid.UUID
	listing  error
	answers  map[uuid.UUID]error
}

func (s staleLocks) Projects() ([]uuid.UUID, error) { return s.projects, s.listing }

func (s staleLocks) RemoveStaleRefLocks(_ context.Context, project uuid.UUID, within time.Duration) (git.StaleRefLocks, error) {
	if within != 0 {
		return git.StaleRefLocks{}, errors.New("the start never waits for a refs lock")
	}
	if err := s.answers[project]; err != nil {
		return git.StaleRefLocks{}, err
	}
	return git.StaleRefLocks{Files: 2, Oldest: time.Minute}, nil
}

// The start removes the stale locks it may and goes on past a repository whose refs lock a live
// git holds (named, degraded) and one whose lock cannot be removed; only a listing that fails
// fails it (B75).
func TestTheStartsRemovalOfStaleRefLocksSkipsABusyRepository(t *testing.T) {
	t.Parallel()
	removed, busy, broken := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
	var events []map[string]any
	emitter := wideevent.EmitterFunc(func(event *wideevent.Event) { events = append(events, event.FieldsMap()) })
	remote := staleLocks{projects: []uuid.UUID{broken, busy, removed}, answers: map[uuid.UUID]error{
		busy: fmt.Errorf("%w: %s", git.ErrRefsBusy, busy), broken: errors.New("permission denied"),
	}}
	require.NoError(t, service.RemoveStaleRefLocks(t.Context(), remote, emitter))
	require.Len(t, events, 1)
	fields := events[0]
	require.Equal(t, true, fields["degraded"])
	gitFields := fields["git"].(map[string]any)
	require.Equal(t, []string{busy.String()}, gitFields["ref_locks_busy"])
	locks := gitFields["stale_ref_locks"].([]map[string]any)
	require.Len(t, locks, 1)
	require.Equal(t, removed.String(), locks[0]["repository"])
	require.Equal(t, 2, locks[0]["files"])
	require.Contains(t, fmt.Sprint(gitFields["ref_lock_error"]), "permission denied")

	events = nil
	require.Error(t, service.RemoveStaleRefLocks(t.Context(), staleLocks{listing: errors.New("no data directory")}, emitter), "a listing that fails fails the start")
	require.Equal(t, "failure", events[0]["outcome"])

	for name, answer := range map[string]error{"busy only": fmt.Errorf("%w: %s", git.ErrRefsBusy, busy), "a failure only": errors.New("permission denied")} {
		events = nil
		alone := staleLocks{projects: []uuid.UUID{busy}, answers: map[uuid.UUID]error{busy: answer}}
		require.NoError(t, service.RemoveStaleRefLocks(t.Context(), alone, emitter))
		require.Equal(t, true, events[0]["degraded"], name)
	}
	events = nil
	require.NoError(t, service.RemoveStaleRefLocks(t.Context(), staleLocks{projects: []uuid.UUID{removed}}, emitter))
	require.NotContains(t, events[0], "degraded", "a removal alone is no degradation")
}

// A pass bounds a living project's image caches: over the bound, the oldest entries go and the
// eviction is on the pass's event (B70).
func TestAPassEvictsTheOldestEntriesOfAProjectOverItsCacheBound(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	// Two entries of one 4 KiB block each against a bound of 6000 bytes: one must go.
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{CacheProjectMaximumBytes: 6000})
	image := filepath.Join(application.Execution.DataDirectory, "cache", projectID.String(), "images", strings.Repeat("a", 64))
	entry := func(name string, age time.Duration) string {
		file := filepath.Join(image, "go-build", name[:2], name)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
		require.NoError(t, os.WriteFile(file, []byte(strings.Repeat("x", 600)), 0o600))
		used := clock.now().Add(-age)
		require.NoError(t, os.Chtimes(file, used, used))
		return file
	}
	oldest, newer := entry("aa-d", 30*time.Hour), entry("bb-d", 2*time.Hour)
	now := clock.now()
	require.NoError(t, os.Chtimes(image, now, now)) // the image a run used last: no sweep removes it

	fields := pass(t, application)

	require.NoFileExists(t, oldest)
	require.FileExists(t, newer)
	evictions := fields["housekeeping"].(map[string]any)["cache_evictions"].([]map[string]any)
	require.Len(t, evictions, 1)
	require.Equal(t, projectID.String(), evictions[0]["project"])
	require.Equal(t, 1, evictions[0]["files"])
}

// The cache bound's own job bounds the image caches between the daily passes, and says so on its
// event and in the housekeeping metrics (B70).
func TestTheCacheBoundJobEvictsBetweenThePasses(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{CacheProjectMaximumBytes: 6000})
	image := filepath.Join(application.Execution.DataDirectory, "cache", projectID.String(), "images", strings.Repeat("a", 64))
	entry := func(name string, age time.Duration) string {
		file := filepath.Join(image, "go-build", name[:2], name)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
		require.NoError(t, os.WriteFile(file, []byte(strings.Repeat("x", 600)), 0o600))
		used := clock.now().Add(-age)
		require.NoError(t, os.Chtimes(file, used, used))
		return file
	}
	oldest, newer := entry("aa-d", 30*time.Hour), entry("bb-d", 2*time.Hour)

	name := "test.cache_bound." + uuid.NewString()
	we := wideevent.Begin(application.Events, name)
	require.NoError(t, application.Execution.Housekeeping.BoundCaches(wideevent.NewContext(t.Context(), we)))
	we.Emit()

	require.NoFileExists(t, oldest)
	require.FileExists(t, newer)
	fields := application.Events.Await(t, "name", name)
	evictions := fields["housekeeping"].(map[string]any)["cache_evictions"].([]map[string]any)
	require.Len(t, evictions, 1)
	require.Equal(t, projectID.String(), evictions[0]["project"])
	require.InDelta(t, 1, removed(t, application, model.RemovedCacheEntry), 0)
}

// With agents executing (EXECUTION=agent) the living projects' caches are the agents': their
// executor mounts cache/<project>/<name>, and the server sees none of their sandboxes, so the
// pass touches none of them (B70, B90).
func TestAPassLeavesTheAgentsCachesAlone(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{AgentExecution: true, CacheProjectMaximumBytes: 1})
	project := filepath.Join(application.Execution.DataDirectory, "cache", projectID.String())
	var directories []string
	for _, name := range []string{"go-build", "golangci-lint", "go-mod", "bun", "images/" + strings.Repeat("a", 64)} {
		directory := filepath.Join(project, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(directory, 0o750))
		old := clock.now().Add(-30 * 24 * time.Hour)
		require.NoError(t, os.Chtimes(directory, old, old))
		directories = append(directories, directory)
	}
	require.NoError(t, os.MkdirAll(filepath.Join(project, "images", strings.Repeat("b", 64)), 0o750))
	entry := filepath.Join(project, "images", strings.Repeat("a", 64), "go-build", "aa", "aa-d")
	require.NoError(t, os.MkdirAll(filepath.Dir(entry), 0o750))
	require.NoError(t, os.WriteFile(entry, []byte("an entry over a bound of 1 byte"), 0o600))
	old := clock.now().Add(-30 * 24 * time.Hour)
	require.NoError(t, os.Chtimes(entry, old, old))

	fields := pass(t, application)

	for _, directory := range directories {
		require.DirExists(t, directory, "the agents' cache stays")
	}
	require.FileExists(t, entry, "no bound applies to the agents' caches")
	require.NoError(t, application.Execution.Housekeeping.BoundCaches(t.Context()))
	require.FileExists(t, entry, "nor does the cache bound's job")
	require.Empty(t, fields["housekeeping"].(map[string]any)["cache_removals"])
	require.Empty(t, fields["housekeeping"].(map[string]any)["cache_evictions"])
}

func TestAPassThatStoppedAfterItsMarksIsCompletedByTheNext(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, run, 31*24*time.Hour)

	// The first pass marked the run and stopped there: a crash before any file went.
	marked, err := application.Execution.HousekeepingRecords.MarkPruned(t.Context(), 30*24*time.Hour, 10, func([]uuid.UUID) {})
	require.NoError(t, err)
	require.Len(t, marked, 1)
	require.Equal(t, run, marked[0].ID)
	log := filepath.Join(application.Execution.DataDirectory, "runs", run.String(), "log")
	require.FileExists(t, log)
	_, err = application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruned, "a marked run never serves its log again, though its bytes are still there")

	pass(t, application)
	require.NoFileExists(t, log, "the next pass removes what the marks say")
	require.False(t, refExists(t, application, projectID, "refs/accepted/"+run.String()))
	require.InDelta(t, 1, removed(t, application, model.RemovedLog), 0)
}

func TestOpenRunsAndTheCommitsTheyUseAreKept(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{Slots: 1})
	old, oldCommit := pushedRun(t, application, "package old\n")
	endedAgo(t, application, old, 31*24*time.Hour)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("busy\n", started))
	running := requestRef(t, application, oldCommit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	queued := requestRef(t, application, oldCommit)
	runs := filepath.Join(application.Execution.DataDirectory, "runs")
	require.DirExists(t, filepath.Join(runs, running.String(), "workspace"))

	fields := pass(t, application)

	require.InDelta(t, 0, fields["housekeeping"].(map[string]any)["marked"], 0, "an open run checks out the old run's commit, so its ref stays")
	kept, err := application.Runs.ByID(t.Context(), old)
	require.NoError(t, err)
	require.Nil(t, kept.FilesPrunedAt)
	require.True(t, refExists(t, application, projectID, "refs/accepted/"+old.String()))
	require.DirExists(t, filepath.Join(runs, running.String(), "workspace"), "the workspace of a running run stays")
	waiting, err := application.Runs.ByID(t.Context(), queued)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, waiting.State)
	require.Nil(t, waiting.FilesPrunedAt)
}

func TestOrphansAndLeftoversGoWithoutFollowingALink(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	leftBehind, _ := pushedRun(t, application, "package a\n")
	mounted, _ := pushedRun(t, application, "package b\n")
	runs := filepath.Join(application.Execution.DataDirectory, "runs")
	caches := filepath.Join(application.Execution.DataDirectory, "cache")

	outside := t.TempDir()
	precious := filepath.Join(outside, "precious")
	require.NoError(t, os.WriteFile(precious, []byte("keep"), 0o600))
	workspace := filepath.Join(runs, leftBehind.String(), "workspace")
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "module"), 0o750))
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "escape")))
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "module", "go.mod"), []byte("module x\n"), 0o400))
	require.NoError(t, os.Chmod(filepath.Join(workspace, "module"), 0o500)) //nolint:gosec // G302: read-only as Go's module cache leaves it
	inUse := filepath.Join(runs, mounted.String(), "workspace")
	require.NoError(t, os.MkdirAll(inUse, 0o750))
	application.Execution.Sandboxes.LeaveBehind(mounted, nil)
	orphan := filepath.Join(runs, uuid.NewString())
	require.NoError(t, os.MkdirAll(orphan, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(orphan, "log"), []byte("lost"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(runs, uuid.NewString())))
	foreign := filepath.Join(runs, "not-a-run")
	require.NoError(t, os.MkdirAll(foreign, 0o750))
	goneProject := filepath.Join(caches, uuid.NewString(), "go-build")
	require.NoError(t, os.MkdirAll(goneProject, 0o750))
	livingProject := filepath.Join(caches, projectID.String(), "go-mod")
	require.NoError(t, os.MkdirAll(livingProject, 0o750))

	pass(t, application)

	require.NoDirExists(t, workspace, "an ended run's leftover workspace goes")
	require.FileExists(t, filepath.Join(runs, leftBehind.String(), "log"), "its log stays within the retention")
	require.FileExists(t, precious, "a link in a workspace is removed, never followed")
	require.DirExists(t, inUse, "a workspace a container of this installation still has stays")
	require.NoDirExists(t, orphan, "a directory without a run goes")
	require.DirExists(t, foreign, "a name that is no run id is never touched")
	require.FileExists(t, precious, "a link in place of a run's directory is removed itself")
	require.NoDirExists(t, filepath.Dir(goneProject), "the caches of a project that no longer exists go")
	require.DirExists(t, livingProject)
	require.InDelta(t, 1, removed(t, application, model.RemovedWorkspace), 0)
	require.InDelta(t, 2, removed(t, application, model.RemovedOrphan), 0)
	require.InDelta(t, 1, removed(t, application, model.RemovedCache), 0)
	require.Positive(t, gathered(t, application, "builder_housekeeping_removed_bytes_total", "kind", string(model.RemovedOrphan)))
}

func TestAPassDeletesRefsAndKeepsObjectsYoungerThanTheGrace(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	old, oldCommit := pushedRun(t, application, "package old\n")
	endedAgo(t, application, old, 31*24*time.Hour)

	pass(t, application)

	require.False(t, refExists(t, application, projectID, "refs/accepted/"+old.String()))
	require.True(t, refExists(t, application, projectID, "refs/bases/"+old.String()), "a base is never removed (B68)")
	require.True(t, objectExists(t, application, projectID, oldCommit), "unreachable, but younger than the grace (B117)")
	again, _ := pushedRun(t, application, "package old\n")
	require.NotEqual(t, old, again, "a push that leans on the kept base lands and runs")
}

// ageObjects moves the time of every object file of the project's repository a day back, past the
// collection's grace.
func ageObjects(t *testing.T, application *testapplication.Application, project uuid.UUID) {
	t.Helper()
	aged := time.Now().Add(-24 * time.Hour)
	objects := filepath.Join(application.Execution.Remote.Path(project), "objects")
	require.NoError(t, filepath.WalkDir(objects, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		return os.Chtimes(path, aged, aged) //nolint:gosec // G122: the test's own repository, which nothing else writes
	}))
}

// A pass collects the objects of a run its retention pruned once they are older than the grace,
// and every open run's and every base's objects stay (B117).
func TestAPassCollectsTheObjectsOfPrunedRuns(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	old, oldCommit := pushedRun(t, application, "package old\n")
	kept, keptCommit := pushedRun(t, application, "package kept\n")
	endedAgo(t, application, old, 31*24*time.Hour)
	ageObjects(t, application, projectID)

	fields := pass(t, application)

	require.False(t, objectExists(t, application, projectID, oldCommit), "unreachable and older than the grace")
	require.True(t, objectExists(t, application, projectID, keptCommit), "its run's refs reach it")
	require.True(t, refExists(t, application, projectID, "refs/accepted/"+kept.String()))
	collections, _ := fields["housekeeping"].(map[string]any)["collections"].([]map[string]any)
	require.Len(t, collections, 1, "one repository's window on the pass's wide event")
	require.Equal(t, "collected", collections[0]["result"])
	again, _ := pushedRun(t, application, "package old\n")
	require.NotEqual(t, old, again, "a push on a kept base still lands and runs")
}

// Not parallel: git consolidates back to back for the whole test, which would starve the other
// tests of the package of CPU and push them past their deadlines.
func TestPushesAndRunsDuringAConsolidationLoseNothing(t *testing.T) {
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	pushedRun(t, application, "package seed\n")
	ctx, stop := context.WithCancel(t.Context())
	consolidations := atomic.Int64{}
	var consolidating sync.WaitGroup
	var failure atomic.Value
	first := make(chan struct{})
	consolidating.Go(func() {
		for ctx.Err() == nil {
			err := application.Execution.Remote.Consolidate(ctx, projectID)
			if err != nil && ctx.Err() == nil {
				failure.Store(err)
			}
			if consolidations.Add(1) == 1 {
				close(first)
			}
		}
	})
	testapplication.Receive(t, first, testapplication.AwaitDeadline, "first")
	var commit string
	for range 6 {
		_, commit = pushedRun(t, application, "package during\n// "+uuid.NewString()+"\n")
	}
	stop()
	consolidating.Wait()
	require.Nil(t, failure.Load(), "every consolidation succeeded")
	require.Greater(t, consolidations.Load(), int64(1), "the pushes ran while git consolidated")
	// A push's objects arrive as a pack, never as loose objects, which repack's prune-packed
	// removal of an empty objects/<xx> directory would make fail to land.
	loose := filepath.Join(application.Execution.Remote.Path(projectID), "objects", commit[:2], commit[2:])
	require.NoFileExists(t, loose, "receive-pack keeps every push as a pack")
	require.True(t, objectExists(t, application, projectID, commit))
}

func TestOneConsolidationOfARepositoryRunsAtATimeAcrossProcesses(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	lock, err := os.OpenFile(filepath.Join(application.Execution.Remote.Path(projectID), "builder-consolidation.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Close() })
	require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB), "another process consolidates")

	require.ErrorIs(t, application.Execution.Remote.Consolidate(t.Context(), projectID), model.ErrConflict, "never waited for")
	name := "test.consolidation." + uuid.NewString()
	we := wideevent.Begin(application.Events, name)
	require.NoError(t, application.Execution.Housekeeping.Consolidate(wideevent.NewContext(t.Context(), we), projectID), "a busy repository is left to the other")
	we.Emit()
	require.Equal(t, "busy", application.Events.Await(t, "name", name)["housekeeping"].(map[string]any)["consolidation"])
}

func TestAPassReportsItsMeasures(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package measured\n")
	endedAgo(t, application, run, 10*24*time.Hour)
	cache := filepath.Join(application.Execution.DataDirectory, "cache", projectID.String(), "go-mod")
	require.NoError(t, os.WriteFile(filepath.Join(cache, "entry"), []byte("cached"), 0o600))
	blob := filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, projectID.String())
	require.NoError(t, os.MkdirAll(blob, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(blob, strings.Repeat("a", 64)), []byte("passed on"), 0o600))

	fields := pass(t, application)

	for _, kind := range model.DataKinds() {
		require.Positive(t, gathered(t, application, "builder_data_directory_bytes", "kind", string(kind)), kind)
	}
	age := gathered(t, application, "builder_housekeeping_oldest_retained_run_age_seconds", "", "")
	require.InDelta(t, (10 * 24 * time.Hour).Seconds(), age, 120)
	require.InDelta(t, 1, gathered(t, application, "builder_housekeeping_pass_duration_seconds", "result", "completed"), 0)
	require.Positive(t, gathered(t, application, "builder_housekeeping_last_success_timestamp_seconds", "", ""))
	require.NotNil(t, fields["data_directory"].(map[string]any)["bytes"])
	problems, err := testutil.GatherAndLint(application.Execution.Metrics, "builder_housekeeping_removed_total", "builder_housekeeping_removed_bytes_total",
		"builder_housekeeping_pass_duration_seconds", "builder_housekeeping_last_success_timestamp_seconds", "builder_housekeeping_oldest_retained_run_age_seconds",
		"builder_data_directory_bytes")
	require.NoError(t, err)
	require.Empty(t, problems)
}

func TestAPassWaitsForTheReconciliation(t *testing.T) {
	t.Parallel()
	// Idle: the dispatcher never runs, so it never reconciles.
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, application.Execution.Housekeeping.Pass(ctx), context.DeadlineExceeded, "no pass before the reconciliation (B66, B75)")
}

func TestLinksNeverLeadAPassOutOfItsDirectories(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	ended, _ := pushedRun(t, application, "package a\n")
	runs := filepath.Join(application.Execution.DataDirectory, "runs")
	outside := t.TempDir()
	precious := filepath.Join(outside, "workspace", "precious")
	require.NoError(t, os.MkdirAll(filepath.Dir(precious), 0o750))
	require.NoError(t, os.WriteFile(precious, []byte("keep"), 0o600))
	// The ended run's directory is a link to a directory outside that holds a "workspace".
	require.NoError(t, os.RemoveAll(filepath.Join(runs, ended.String())))
	require.NoError(t, os.Symlink(outside, filepath.Join(runs, ended.String())))

	fields := pass(t, application)

	require.FileExists(t, precious, "a link in place of a run's directory is removed itself, never followed")
	_, err := os.Lstat(filepath.Join(runs, ended.String()))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Equal(t, "completed", fields["housekeeping"].(map[string]any)["result"])
}

func TestALinkInPlaceOfTheRunsDirectoryIsNeverFollowed(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	runs := filepath.Join(application.Execution.DataDirectory, "runs")
	outside := t.TempDir()
	orphan := filepath.Join(outside, uuid.NewString(), "log")
	require.NoError(t, os.MkdirAll(filepath.Dir(orphan), 0o750))
	require.NoError(t, os.WriteFile(orphan, []byte("not ours"), 0o600))
	require.NoError(t, os.RemoveAll(runs))
	require.NoError(t, os.Symlink(outside, runs))

	name := "test.housekeeping." + uuid.NewString()
	we := wideevent.Begin(application.Events, name)
	err := application.Execution.Housekeeping.Pass(wideevent.NewContext(t.Context(), we))
	we.Emit()

	require.Error(t, err, "the pass reports what it could not do")
	require.FileExists(t, orphan, "nothing behind the link is touched")
	fields := application.Events.Await(t, "name", name)
	require.Equal(t, "failed", fields["housekeeping"].(map[string]any)["result"])
	require.Zero(t, gathered(t, application, "builder_housekeeping_last_success_timestamp_seconds", "", ""), "a failed pass is no success")
}

func TestADirectorySwappedForALinkWhileItIsRemovedIsLeftAlone(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	outside := t.TempDir()
	precious := filepath.Join(outside, "precious")
	require.NoError(t, os.WriteFile(precious, []byte("keep"), 0o600))
	var data string
	orphan := uuid.NewString()
	swapped := atomic.Bool{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{BeforeOpen: func(name string) {
		if name != orphan || swapped.Swap(true) {
			return
		}
		// Between the inspection of the directory and its opening, a link takes its place.
		directory := filepath.Join(data, "runs", orphan)
		if err := os.Rename(directory, directory+".moved"); err != nil {
			panic(err)
		}
		if err := os.Symlink(outside, directory); err != nil {
			panic(err)
		}
	}})
	data = application.Execution.DataDirectory
	require.NoError(t, os.MkdirAll(filepath.Join(data, "runs", orphan), 0o750))

	name := "test.housekeeping." + uuid.NewString()
	we := wideevent.Begin(application.Events, name)
	err := application.Execution.Housekeeping.Pass(wideevent.NewContext(t.Context(), we))
	we.Emit()

	require.True(t, swapped.Load())
	require.FileExists(t, precious, "the link that took the directory's place leads nowhere")
	require.Error(t, err, "the swap is reported")
	fields := application.Events.Await(t, "name", name)
	require.Equal(t, "partial", fields["housekeeping"].(map[string]any)["result"], "the rest of the pass did its work")
}

func TestARunWithRefHoldsItsCommitUntilItsFilesArePruned(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	pushed, commit := pushedRun(t, application, "package pinned\n")
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.True(t, refExists(t, application, projectID, "refs/pins/"+run.ID.String()), "the pin is written at the request (B75)")

	endedAgo(t, application, pushed, 31*24*time.Hour)
	pass(t, application)
	require.False(t, refExists(t, application, projectID, "refs/accepted/"+pushed.String()))
	require.True(t, refExists(t, application, projectID, "refs/pins/"+run.ID.String()), "the pin of the run with ref outlives its first run's refs")

	endedAgo(t, application, run.ID, 31*24*time.Hour)
	pass(t, application)
	require.False(t, refExists(t, application, projectID, "refs/pins/"+run.ID.String()), "the pin goes with its run's retention")
}

func TestAnAcceptAsksForAConsolidationOnceThePacksAreMany(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	repository := application.Execution.Remote.Path(projectID)
	for index := range 33 {
		object := gitInputOutput(t, repository, strings.Repeat("y", index+1), "hash-object", "-w", "--stdin")
		gitInputOutput(t, repository, object+"\n", "pack-objects", "-q", filepath.Join(repository, "objects", "pack", "pack"))
	}
	pushedRun(t, application, "package many\n")
	var waiting int
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT count(*) FROM govengers_jobs WHERE kind = 'housekeeping.consolidate' AND payload->>'projectId' = $1", projectID.String()).Scan(&waiting))
	require.Equal(t, 1, waiting, "the accept asked for its repository's packs to be merged (B75)")

	require.NoError(t, application.Execution.Housekeeping.Consolidate(t.Context(), projectID))
	packs, err := application.Execution.Remote.PackCount(projectID)
	require.NoError(t, err)
	require.Less(t, packs, 10)
}

func gitInputOutput(t *testing.T, repository, input string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", repository}, arguments...)...)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	command.Stdin = strings.NewReader(input)
	output, err := command.Output()
	require.NoError(t, err)
	return strings.TrimSpace(string(output))
}

// blockAccept makes the accept of the run fail: a ref below the name of its accepted ref; the
// returned function lifts it.
func blockAccept(t *testing.T, application *testapplication.Application, projectID, run uuid.UUID, commit string) func() {
	t.Helper()
	repository := application.Execution.Remote.Path(projectID)
	blocker := "refs/accepted/" + run.String() + "/blocker"
	require.True(t, gitSucceeds(t, repository, "update-ref", blocker, commit))
	return func() { require.True(t, gitSucceeds(t, repository, "update-ref", "-d", blocker)) }
}

// watchedAccepts is a remote that says when an accept first failed.
type watchedAccepts struct {
	*git.Repositories
	once   *sync.Once
	failed chan struct{}
}

func (w watchedAccepts) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	err := w.Repositories.Accept(ctx, project, run, snapshot, base)
	if err != nil {
		w.once.Do(func() { close(w.failed) })
	}
	return err
}

func TestAnAcceptThatHealsQueuesTheRunWithinSeconds(t *testing.T) {
	t.Parallel()
	failed := make(chan struct{})
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return watchedAccepts{Repositories: remote, once: &sync.Once{}, failed: failed}
		},
	})
	projectID, seed := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	unblock := blockAccept(t, application, projectID, requested.ID, seed)
	go func() {
		// The accept heals once it has failed at least once, however slow the runner.
		select {
		case <-failed:
			unblock()
		case <-t.Context().Done():
		}
	}()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)

	require.NoError(t, err, output)
	// Within the push's own recovery, not at the run's deadline: the push's own request accepted
	// it, after more than one attempt, and no deadline expired the run.
	request := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "git.push": "accepted", "run.id": requested.ID.String()})
	attempts, err := strconv.Atoi(fmt.Sprint(request["git"].(map[string]any)["accept_attempts"]))
	require.NoError(t, err)
	require.Greater(t, attempts, 1, "the accept was tried again (B66, B68)")
	run := awaitExecution(t, application, requested.ID)
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Empty(t, application.Events.Matching("name", "run.expire"), "no deadline took the run")
	require.True(t, refExists(t, application, projectID, "refs/bases/"+requested.ID.String()))
	require.False(t, refExists(t, application, projectID, requested.RefName), "the push left the advertisement")
}

// The accept is what never heals here, not the count: the tree is counted at once (scriptedTrees),
// so a loaded host's walk never runs past the second's window and ends the run errored ("the tree
// could not be counted in time") before the deadline's takeover.
func TestAnAcceptThatNeverHealsCancelsTheRunAtItsDeadline(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, scripted(&scriptedTrees{instant: true}, testapplication.ExecutionOptions{
		AfterFunc: timer.AfterFunc, RecoveryTimeout: 5 * time.Second, KeepReserve: 100 * time.Millisecond, // the accept's retries keep the window's 4.9 s
	}))
	projectID, seed := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	blockAccept(t, application, projectID, requested.ID, seed)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.Error(t, err, "git was told the ref landed, and the push was not taken: %s", output)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, waiting.State, "a run is queued only once its push is accepted (B66, B68)")

	timer.fireAll()

	awaitExpiry(t, timer, application, requested.ID, model.SummaryNotAccepted)
	cancelled, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State, "never left waiting")
	require.Equal(t, model.SummaryNotAccepted, cancelled.Summary)
	require.False(t, refExists(t, application, projectID, requested.RefName), "its pushed ref is dropped")
}

func TestAPassRecordsTheEndsOfAnOlderHistoryBeforeItsRetention(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	old, _ := pushedRun(t, application, "package old\n")
	// A run that ended before run_files and its triggers existed.
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET finished_at = now() - interval '40 days' WHERE id = $1", old)
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "DELETE FROM run_files WHERE run_id = $1", old)
	require.NoError(t, err)

	housekeeping := pass(t, application)["housekeeping"].(map[string]any)

	require.InDelta(t, 1, housekeeping["backfilled"], 0, "the end is recorded from the run (B75)")
	require.InDelta(t, 1, housekeeping["marked"], 0, "the retention starts once the record is complete")
	pruned, err := application.Runs.ByID(t.Context(), old)
	require.NoError(t, err)
	require.NotNil(t, pruned.FilesPrunedAt)
}

// hookedRecord is the record with a hook between the announcement of a mark and its commit;
// with failCommit a commit that fails after the announcement, with loseAnswer a commit whose
// answer is lost, and with failReads reads of the runs' files that fail.
type hookedRecord struct {
	*repository.HousekeepingRepository
	hook       func(runs []uuid.UUID)
	failCommit bool
	loseAnswer bool
	failReads  atomic.Bool
}

func (r *hookedRecord) MarkPruned(ctx context.Context, retention time.Duration, maximum int, announce func(runs []uuid.UUID)) ([]model.PrunedRun, error) {
	committing, cancel := context.WithCancel(ctx)
	defer cancel()
	marked, err := r.HousekeepingRepository.MarkPruned(committing, retention, maximum, func(runs []uuid.UUID) {
		announce(runs)
		if r.failCommit {
			cancel() // the transaction's commit fails
			return
		}
		if r.hook != nil {
			r.hook(runs)
		}
	})
	if r.loseAnswer && err == nil && len(marked) > 0 {
		return nil, errors.New("the connection broke before the commit's answer")
	}
	return marked, err
}

func (r *hookedRecord) SettledMarks(ctx context.Context, runs []uuid.UUID, lockTimeout time.Duration) (map[uuid.UUID]bool, error) {
	if r.failReads.Load() {
		return nil, errors.New("the record cannot be read")
	}
	return r.HousekeepingRepository.SettledMarks(ctx, runs, lockTimeout)
}

// inFlightRecord is the record whose mark's transaction stays open on a connection of its own
// after the announcement, while MarkPruned answers an error: a commit in flight past the client's
// failure. commit lets it commit; committed is closed once it did.
type inFlightRecord struct {
	*repository.HousekeepingRepository
	commit    chan struct{}
	committed chan struct{}
}

func (r *inFlightRecord) MarkPruned(ctx context.Context, retention time.Duration, maximum int, announce func(runs []uuid.UUID)) ([]model.PrunedRun, error) {
	announced := make(chan struct{})
	go func() {
		defer close(r.committed)
		_, _ = r.HousekeepingRepository.MarkPruned(context.WithoutCancel(ctx), retention, maximum, func(runs []uuid.UUID) {
			announce(runs)
			close(announced)
			<-r.commit // the transaction holds its update open until the test lets it commit
		})
	}()
	<-announced
	return nil, errors.New("the connection broke while the commit was in flight")
}

// hookedHousekeeping is a housekeeping service of the application on record.
func hookedHousekeeping(t *testing.T, application *testapplication.Application, record service.HousekeepingRecord) *service.HousekeepingService {
	t.Helper()
	return hookedHousekeepingWaiting(t, application, record, 0)
}

// hookedHousekeepingWaiting is hookedHousekeeping whose settlement waits at most settleLockTimeout
// for a mark still committing.
func hookedHousekeepingWaiting(t *testing.T, application *testapplication.Application, record service.HousekeepingRecord, settleLockTimeout time.Duration) *service.HousekeepingService {
	t.Helper()
	execution := application.Execution
	housekeeping, err := service.NewHousekeepingService(&service.HousekeepingServiceOptions{
		Record: record, Remote: execution.Remote, Sandboxes: execution.Sandboxes, ExecutionService: execution.Executions, Logs: execution.Logs,
		Reconciled: execution.Dispatcher.AwaitReconciled, DataDirectory: execution.DataDirectory, Retention: 30 * 24 * time.Hour,
		Room: service.NewRoomLedger(execution.DataDirectory), Blobs: execution.BlobSweeper,
		Registerer: prometheus.NewRegistry(), Namespace: "builder", SettleLockTimeout: settleLockTimeout,
	})
	require.NoError(t, err)
	return housekeeping
}

func TestTheLogIsWithdrawnFromItsReadersBeforeTheMarkCommits(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, run, 31*24*time.Hour)
	// A reader that followed before the announcement.
	early, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { _ = early.Close() }()
	hooked := false
	record := &hookedRecord{HousekeepingRepository: application.Execution.HousekeepingRecords, hook: func(runs []uuid.UUID) {
		hooked = true
		require.Equal(t, []uuid.UUID{run}, runs)
		require.False(t, early.AdmitEnd(), "the reader that came first sends no end frame from now on")
		waiting, cancelWaiting := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancelWaiting()
		_, _, waitError := early.Wait(waiting, 1<<40)
		require.ErrorIs(t, waitError, runlog.ErrPruned, "and is ended, to resume")
		_, followError := application.Execution.LogService.Follow(t.Context(), run)
		require.ErrorIs(t, followError, model.ErrFilesPruning, "a reader that comes between the announcement and the commit is held off")
	}}

	require.NoError(t, hookedHousekeeping(t, application, record).Pass(t.Context()))

	require.True(t, hooked)
	_, err = application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruned, "after the commit the record refuses it")
}

func TestAnAnnouncedPruneWhoseMarkFailsIsWithdrawn(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, run, 31*24*time.Hour)
	record := &hookedRecord{HousekeepingRepository: application.Execution.HousekeepingRecords, failCommit: true}

	early, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { _ = early.Close() }()

	require.Error(t, hookedHousekeeping(t, application, record).Pass(t.Context()))

	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err, "the log is served again: the reader resumes and reads on")
	require.True(t, reader.AdmitEnd())
	require.NoError(t, reader.Close())
}

// lateAccept is the git remote whose accept takes the push's whole duration: the clock is past it
// once the accept returns.
type lateAccept struct {
	*git.Repositories
	late *atomic.Bool
}

func (r lateAccept) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	r.late.Store(true)
	return r.Repositories.Accept(ctx, project, run, snapshot, base)
}

func TestAPushWhoseAcceptRanPastItsDurationIsNotQueued(t *testing.T) {
	t.Parallel()
	var late atomic.Bool
	clock := func() time.Time {
		if late.Load() {
			return time.Now().Add(service.PushDuration + time.Minute)
		}
		return time.Now()
	}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Now: clock, IntakeRemote: func(remote *git.Repositories) service.Remote { return lateAccept{Repositories: remote, late: &late} },
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)

	require.NoError(t, err, output)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, run.State, "the budget is checked again right before the queue (B66)")
	require.Equal(t, model.SummaryNoPush, run.Summary)
	require.False(t, refExists(t, application, projectID, "refs/accepted/"+requested.ID.String()), "the push is dropped")
	require.False(t, refExists(t, application, projectID, "refs/bases/"+requested.ID.String()))
}

func TestAMarkWhoseCommitAnswerIsLostIsSettledByTheRecord(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, run, 31*24*time.Hour)
	early, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { _ = early.Close() }()
	record := &hookedRecord{HousekeepingRepository: application.Execution.HousekeepingRecords, loseAnswer: true}

	require.Error(t, hookedHousekeeping(t, application, record).Pass(t.Context()), "the pass reports the lost answer")

	require.False(t, early.AdmitEnd(), "no verdict ever for a run whose mark committed")
	_, err = application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruned, "the reader's retry gets the final refusal")
	require.Empty(t, application.Execution.Logs.Pending(), "the record settled it")
}

func TestAnUnsettledPruneStaysClosedUntilTheRecordAnswers(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, run, 31*24*time.Hour)
	record := &hookedRecord{HousekeepingRepository: application.Execution.HousekeepingRecords, loseAnswer: true}
	record.failReads.Store(true)
	housekeeping := hookedHousekeeping(t, application, record)

	require.Error(t, housekeeping.Pass(t.Context()))

	require.Equal(t, []uuid.UUID{run}, application.Execution.Logs.Pending())
	_, err := application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruning, "held off: neither a verdict nor a final refusal while the outcome is open")

	record.failReads.Store(false)
	record.loseAnswer = false
	require.NoError(t, housekeeping.Pass(t.Context()), "the next pass settles it")
	require.Empty(t, application.Execution.Logs.Pending())
	_, err = application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruned)
}

// answeredRun pushes the same tree as an earlier green run and waits until the record answers it
// (B74); it answers the run.
func answeredRun(t *testing.T, application *testapplication.Application, content string) *model.Run {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", content)
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	application.Events.AwaitFields(t, map[string]string{"run.id": requested.ID.String(), "answer.found": "true"})
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	return run
}

func TestASourceKeepsItsFilesWhileARunItAnsweredIsWithinTheRetention(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	source, _ := pushedRun(t, application, "package answered\n")
	answered := answeredRun(t, application, "package answered\n")
	require.Equal(t, source, *answered.AnsweredFrom)
	endedAgo(t, application, source, 31*24*time.Hour)

	pass(t, application)

	kept, err := application.Runs.ByID(t.Context(), source)
	require.NoError(t, err)
	require.Nil(t, kept.FilesPrunedAt, "its answer's readers follow its log (B74)")
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET finished_at = now() - interval '31 days' WHERE id = $1", answered.ID)
	require.NoError(t, err)
	endedAgo(t, application, answered.ID, 31*24*time.Hour)

	pass(t, application)

	pruned, err := application.Runs.ByID(t.Context(), source)
	require.NoError(t, err)
	require.NotNil(t, pruned.FilesPrunedAt, "once its answers are past the retention too")
}

func TestARunWhoseFilesAreMarkedNeverAnswersAnother(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	source, _ := pushedRun(t, application, "package marked\n")
	endedAgo(t, application, source, 31*24*time.Hour)
	// Marked, its files not yet removed: the log is still on disk.
	marked, err := application.Execution.HousekeepingRecords.MarkPruned(t.Context(), 30*24*time.Hour, 10, func([]uuid.UUID) {})
	require.NoError(t, err)
	require.Len(t, marked, 1)

	again, _ := pushedRun(t, application, "package marked\n")

	run, err := application.Runs.ByID(t.Context(), again)
	require.NoError(t, err)
	require.Nil(t, run.AnsweredFrom, "the answer holds its source's files and finds them taken: the run executes")
}

func TestAMarkWhoseCommitIsStillInFlightIsSettledOnlyOnceItLanded(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package old\n")
	endedAgo(t, application, run, 31*24*time.Hour)
	record := &inFlightRecord{HousekeepingRepository: application.Execution.HousekeepingRecords, commit: make(chan struct{}), committed: make(chan struct{})}
	housekeeping := hookedHousekeepingWaiting(t, application, record, 200*time.Millisecond)
	commit := sync.OnceFunc(func() { close(record.commit) })
	t.Cleanup(func() {
		commit() // a failed assertion must not leave the transaction open under the database's teardown
		testapplication.Receive(t, record.committed, testapplication.AwaitDeadline, "record.committed")
	})

	// The client failed while the mark's transaction still holds its update: a plain read would
	// see the run unmarked and serve its log again; the settlement waits, runs out and keeps it
	// closed.
	require.Error(t, housekeeping.Pass(t.Context()))
	require.Equal(t, []uuid.UUID{run}, application.Execution.Logs.Pending(), "the outcome is open: admission stays closed")
	_, err := application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruning, "neither a verdict nor a final refusal while the commit is in flight")

	commit()
	testapplication.Receive(t, record.committed, testapplication.AwaitDeadline, "record.committed")
	settling := hookedHousekeeping(t, application, application.Execution.HousekeepingRecords)
	require.NoError(t, settling.Pass(t.Context()), "the next pass settles it")
	require.Empty(t, application.Execution.Logs.Pending())
	_, err = application.Execution.LogService.Follow(t.Context(), run)
	require.ErrorIs(t, err, model.ErrFilesPruned, "the mark landed: the log is closed for good")
}

// Under the agents the server has no container runtime (W8g): a pass asks none and completes.
func TestAPassUnderTheAgentsAsksNoRuntime(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	// a run's directory, whose sweep asks which runs are in use
	require.NoError(t, os.MkdirAll(filepath.Join(application.Execution.DataDirectory, "runs", uuid.NewString()), 0o750))
	fields := pass(t, application)
	require.NotNil(t, fields["housekeeping"], "the pass ran to its end")
}

// A build's and a unit's log lies under its assignment's id: it is its run's, kept and removed
// with it (B75, B143).
func TestAnAssignmentsLogLivesAndGoesWithItsRun(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package a\n")
	agent, _ := application.IssueAgentKey(t, "agent-1")
	assignment := uuid.New()
	_, err := application.Pool.Exec(t.Context(), `INSERT INTO assignments
		(id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at, verdict)
		VALUES ($1, $2, 'unit', 'example.com/a', 1, $3, $4, 1, 'finished', now(), now(), 'green')`, assignment, run, agent, uuid.New())
	require.NoError(t, err)
	directory := filepath.Join(application.Execution.DataDirectory, "runs", assignment.String())
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "log"), []byte("ok"), 0o600))

	pass(t, application)
	require.FileExists(t, filepath.Join(directory, "log"), "the run keeps its files, so its unit's too")

	endedAgo(t, application, run, 31*24*time.Hour)
	pass(t, application)
	require.NoDirExists(t, directory, "removed with its run's")
}
