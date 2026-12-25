package service_test

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// stuckSnapshots is troubledRemote whose snapshot reads, while stuck is set, wait for their
// context's end, saying so on entered.
type stuckSnapshots struct {
	troubledRemote
	stuck   *atomic.Bool
	entered chan struct{}
}

func (s stuckSnapshots) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	if s.stuck.Load() {
		select {
		case s.entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return model.Snapshot{}, ctx.Err()
	}
	return s.troubledRemote.Snapshot(ctx, project, run)
}

// expiryRig is an idle test application whose git remote fails while fail is set, and a waiting
// run of it; restart starts the next server's dispatcher on the same record.
type expiryRig struct {
	application *testapplication.Application
	fail        *atomic.Bool
	stuck       *atomic.Bool
	entered     chan struct{}
	run         uuid.UUID
}

// newExpiryRig requests a pushed run whose push landed but was never taken, or, with ref, a run
// of the project's commit whose intake was never taken; every read of the remote fails from then
// on.
func newExpiryRig(t *testing.T, withRef bool) *expiryRig {
	t.Helper()
	rig := &expiryRig{fail: &atomic.Bool{}, stuck: &atomic.Bool{}, entered: make(chan struct{}, 1)}
	rig.application = testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return stuckSnapshots{troubledRemote: troubledRemote{Repositories: remote, fail: rig.fail, lasting: true}, stuck: rig.stuck, entered: rig.entered}
		},
	})
	projectID, commit := project(t, rig.application)
	request := api.RequestRunRequest{Project: "builder", Recipe: "check"}
	if withRef {
		request.Ref = &commit
	}
	requested, err := rig.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	if !withRef {
		pushDirectly(t, rig.application, projectID, requested.RefName) // landed, never taken: the idle server
	}
	rig.run = requested.ID
	rig.fail.Store(true)
	return rig
}

// restart runs the next server's dispatcher on the record, with now as its clock and afterFunc
// arming its deadlines; the returned function stops it and waits for its end.
func (r *expiryRig) restart(t *testing.T, now func() time.Time, afterFunc func(time.Duration, func()) func() bool) (*prometheus.Registry, func()) {
	t.Helper()
	registry := prometheus.NewRegistry()
	application := r.application
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: silentFeed{}, Emitter: application.Events, Slots: 1, WaitingDeadline: 10 * time.Minute, Registerer: registry,
		Now: now, AfterFunc: afterFunc,
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "the dispatcher's end"))
		})
	}
	t.Cleanup(stop)
	return registry, stop
}

// triedAgain is the event of an expiry whose takeover failed for a moment and armed its next try.
const triedAgain = "its intake failed for a moment; tried again"

// expiryTest is the test awaitExpiry fails: a *testing.T, or a recorder of its failure.
type expiryTest interface {
	testing.TB
	Deadline() (deadline time.Time, ok bool)
}

// awaitExpiry waits for the expiry of run that ends with summary and answers its event. A try
// that failed for a moment on a loaded host (a git read or a count its window cut) is no failure
// of the test: its next try is fired, up to ten. While it waits it fires every timer the clock
// armed and nothing fired yet: a retry's next try, and a deadline armed late. On a loaded host the
// dispatcher's read of a new run can fail; its retry is then the arm a test took for the deadline,
// and the deadline is armed only once that retry ran, after the test fired what it had armed.
func awaitExpiry(test expiryTest, timer *clock, application *testapplication.Application, run uuid.UUID, summary string) map[string]any {
	test.Helper()
	started := time.Now()
	watch := &expiryWatch{timer: timer, application: application, run: run}
	for range 10 {
		deadline, bounded := test.Deadline()
		wait := expiryEventWait(deadline, bounded, time.Now()) // what is left of the test, at each event
		latest := watch.next(time.After(wait))                 //nolint:forbidigo // a bound: what is left of the test
		if latest == nil {
			// The events of the wait, so a stuck expiry shows where it stopped: an expiry never
			// armed, one that never ended, a pause, a read that failed for good.
			test.Fatalf("no further expiry of run %s within %s; the events since the wait began:\n%s", run, wait, application.Events.Report(started))
			return nil
		}
		if latest["run"].(map[string]any)["expire"] == summary {
			return latest
		}
	}
	test.Fatalf("the expiry of run %s never ended with %q; the events since the wait began:\n%s", run, summary, application.Events.Report(started))
	return nil
}

// expiryWatch looks for the expiries of a run, firing the clock's timers at each look.
type expiryWatch struct {
	timer       *clock
	application *testapplication.Application
	run         uuid.UUID
	seen        int
}

// next looks every 10 ms until an expiry of the run after the seen ones came, or bound; nil at the
// bound. Each look runs in a goroutine of its own, one at a time, so a look whose fired work
// blocks (a deadlocked dispatcher) still ends at the bound.
func (w *expiryWatch) next(bound <-chan time.Time) map[string]any {
	for {
		answered := make(chan map[string]any, 1)
		go func() { answered <- w.look() }()
		select {
		case latest := <-answered:
			if latest != nil {
				return latest
			}
		case <-bound:
			return nil // a look still blocked stays behind; the test fails now
		}
		select {
		case <-bound:
			return nil
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the pace of a look
		}
	}
}

// look fires every unfired timer and answers the newest expiry of the run after the seen ones.
func (w *expiryWatch) look() map[string]any {
	w.timer.fireUnfired()
	var expiries []map[string]any
	for _, event := range w.application.Events.Matching("name", "run.expire") {
		if event["run"].(map[string]any)["id"] == w.run.String() {
			expiries = append(expiries, event)
		}
	}
	if len(expiries) > w.seen {
		w.seen = len(expiries)
		return expiries[len(expiries)-1]
	}
	return nil
}

// expiryEventWait is how long awaitExpiry waits at now for an event of an expiry: two minutes, or
// what is left before the test's deadline less expiryReportMargin when it has one and that is
// less, so the wait fails with its report before go test's alarm panics. An expiry emits its
// event only once the run's end is written, and that write is unbounded by design (B66): record
// attempts of up to recordAttemptTimeout each, tried again with backoff while the server lives,
// then the drop of the run's refs; on a loaded database one event can take longer than the 30 s
// of the other awaits.
func expiryEventWait(deadline time.Time, bounded bool, now time.Time) time.Duration {
	wait := 2 * time.Minute
	if bounded {
		wait = max(0, min(wait, deadline.Sub(now)-expiryReportMargin))
	}
	return wait
}

// expiryReportMargin is what awaitExpiry leaves of the test's deadline for its failure report.
// Under just test (gotestsum reads go test's JSON) the line streams at once; without -v, go test
// prints a test's lines only once it completes, so its cleanups must also end within the margin.
const expiryReportMargin = 5 * time.Second

// Each event's wait is cut to what is left before the test's deadline, less the report's margin,
// computed at that event.
func TestAnExpirysEventWaitEndsWithTheTestsDeadline(t *testing.T) {
	t.Parallel()
	now := time.Now()
	require.Equal(t, 2*time.Minute, expiryEventWait(time.Time{}, false, now), "no deadline")
	require.Equal(t, 2*time.Minute, expiryEventWait(now.Add(10*time.Minute), true, now))
	require.Equal(t, 5*time.Second, expiryEventWait(now.Add(10*time.Second), true, now), "near the deadline")
	require.Equal(t, time.Second, expiryEventWait(now.Add(12*time.Second), true, now.Add(6*time.Second)), "a later event, less left")
	require.Zero(t, expiryEventWait(now.Add(3*time.Second), true, now), "less left than the margin")
}

// awaitArmed waits for the next deadline the clock arms.
func awaitArmed(t *testing.T, timer *clock) time.Duration {
	t.Helper()
	select {
	case delay := <-timer.armed:
		return delay
	case <-time.After(30 * time.Second):
		t.Fatal("no deadline was armed")
		return 0
	}
}

// A run with ref whose intake keeps failing past the bound ends as not taken, cancelled "its
// commit could not be taken", also when a collection's window once moved its deadline (a
// maintenance end the record holds across a restart): not errored as a run that only the
// window kept from its push (B66, B117).
func TestAnExhaustedRunWithRefUnderARecordedWindowIsNotTaken(t *testing.T) {
	t.Parallel()
	rig := newExpiryRig(t, true)
	require.NoError(t, rig.application.Runs.RecordMaintenance(t.Context(), rig.run, time.Now()))
	timer := newClock(t)
	var offset atomic.Int64
	rig.restart(t, func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }, timer.AfterFunc)
	awaitArmed(t, timer)

	offset.Store(int64(10*time.Minute + time.Hour + time.Minute)) // past the deadline's hour
	timer.fireUnfired()
	ended := rig.application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": rig.run.String(), "run.expire": model.SummaryNotTaken})
	require.Equal(t, true, ended["run"].(map[string]any)["expire_exhausted"])
	run, err := rig.application.Runs.ByID(t.Context(), rig.run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, run.State)
	require.Equal(t, model.SummaryNotTaken, run.Summary)
}

// An expiry that fires at once and arms its retry before the scheduling that armed it stored its
// timer's handle keeps the retry's handle: the server's stop stops the retry's timer.
func TestARetryArmedBeforeItsExpirysHandleWasStoredIsStopped(t *testing.T) {
	t.Parallel()
	rig := newExpiryRig(t, false)
	retried := make(chan struct{})
	var calls atomic.Int32
	var retryStopped atomic.Bool
	afterFunc := func(_ time.Duration, work func()) func() bool {
		switch calls.Add(1) {
		case 1: // the start's deadline: it fires at once, before its handle is stored
			work()
			select {
			case <-retried:
			case <-time.After(30 * time.Second):
			}
			return func() bool { return false }
		case 2: // the retry its failed takeover arms
			close(retried)
			return func() bool { retryStopped.Store(true); return true }
		default:
			return func() bool { return false }
		}
	}
	_, stop := rig.restart(t, nil, afterFunc)
	rig.application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": rig.run.String(), "run.expire": triedAgain})
	select {
	case <-retried:
	case <-time.After(30 * time.Second):
		t.Fatal("the failed takeover armed no retry")
	}

	stop()
	require.True(t, retryStopped.Load(), "the stop stopped the retry's timer, not only the fired one's")
}

// After an outage longer than the bound, a deadline long past is no exhausted one: the bound
// counts from this server's start, so the first failure of its takeover is tried again (B66).
func TestTheRetryBoundCountsFromTheServersStartAfterALongOutage(t *testing.T) {
	t.Parallel()
	rig := newExpiryRig(t, false)
	timer := newClock(t)
	later := 2 * time.Hour // the outage: the run's deadline lies 1 h 50 min in the past
	rig.restart(t, func() time.Time { return time.Now().Add(later) }, timer.AfterFunc)
	require.Zero(t, awaitArmed(t, timer), "a deadline in the past fires at once")

	timer.fireUnfired()
	rig.application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": rig.run.String(), "run.expire": triedAgain})
	run, err := rig.application.Runs.ByID(t.Context(), rig.run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, run.State)
}

// A takeover that the server's stop ends is no failure of the run's intake: nothing is counted,
// nothing tried again, nothing ended; the next start reconciles the run (B81).
func TestATakeoverTheStopEndsIsNoFailure(t *testing.T) {
	t.Parallel()
	rig := newExpiryRig(t, false)
	timer := newClock(t)
	registry, stop := rig.restart(t, nil, timer.AfterFunc)
	awaitArmed(t, timer)
	rig.fail.Store(false)
	rig.stuck.Store(true)

	timer.fireUnfired()
	select {
	case <-rig.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("the takeover read no snapshot")
	}
	stop()
	rig.application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": rig.run.String(), "run.expire": "ended by a pause or the server's stop"})
	require.Zero(t, counted(t, registry, "runs_expiry_retries_total"), "no retry counted")
	run, err := rig.application.Runs.ByID(t.Context(), rig.run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, run.State)
}

// A run with ref whose intake at its deadline finds no free count ends as not taken, cancelled
// "its commit could not be taken", also when a collection's window once moved its deadline: not
// errored as a run that only the window kept from its push (B66, B92, B117).
func TestARunWithRefWithoutAFreeCountUnderARecordedWindowIsNotTaken(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
	defer close(trees.release)
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
		Idle: true, RecoveryTimeout: 5 * time.Second, CountTimeout: heldCountTimeout,
	}))
	projectID, commit := project(t, application)
	for index := range service.CountsAtOnce { // every count held by other trees
		tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, newCommit(t, application, projectID, strconv.Itoa(index)))
		require.NoError(t, err)
		go func() { _, _ = application.Runs.CountTree(t.Context(), projectID, tree) }()
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond, "every count held")
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	// Its deadline lies in the past, a window's end recorded before it: the restart's own intake
	// gives up at once and leaves the run to the deadline's.
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET created_at = now() - interval '1 hour' WHERE id = $1", requested.ID)
	require.NoError(t, err)
	require.NoError(t, application.Runs.RecordMaintenance(t.Context(), requested.ID, time.Now().Add(-55*time.Minute)))
	rig := &expiryRig{application: application, run: requested.ID}
	timer := newClock(t)
	rig.restart(t, nil, timer.AfterFunc)
	awaitArmed(t, timer)

	timer.fireUnfired()
	awaitExpiry(t, timer, application, requested.ID, model.SummaryNotTaken)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, run.State)
	require.Equal(t, model.SummaryNotTaken, run.Summary)
}

// expiryFailure records awaitExpiry's failure instead of failing the test, and gives it a
// deadline of its own.
type expiryFailure struct {
	*testing.T
	deadline time.Time
	failed   chan string
}

func (f *expiryFailure) Deadline() (time.Time, bool) { return f.deadline, true }

func (f *expiryFailure) Fatalf(format string, arguments ...any) {
	f.failed <- fmt.Sprintf(format, arguments...)
	runtime.Goexit()
}

// A look whose fired work blocks, as a deadlocked dispatcher's would, still ends awaitExpiry at its
// bound with the report, not at go test's alarm (review of #120).
func TestAwaitExpiryEndsAtItsBoundWhenALookBlocks(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AfterFunc: timer.AfterFunc})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	blocked := make(chan struct{})
	t.Cleanup(func() { close(blocked) }) // after the test, so the blocked look ends before the leak check
	timer.AfterFunc(0, func() { <-blocked })

	recorder := &expiryFailure{T: t, deadline: time.Now().Add(expiryReportMargin + time.Second), failed: make(chan string, 1)}
	go func() { awaitExpiry(recorder, timer, application, requested.ID, model.SummaryNoPush) }()
	select {
	case failed := <-recorder.failed:
		require.Contains(t, failed, "no further expiry of run "+requested.ID.String())
		require.Contains(t, failed, "the events since the wait began")
	case <-time.After(30 * time.Second):
		t.Fatal("awaitExpiry did not end at its bound while a look blocked")
	}
}

// awaitExpiry fires a deadline armed only after the test fired what was armed, as on a loaded host
// whose dispatcher read the new run only at the retry of a failed read: here every arm of the
// dispatcher reaches the clock only once the test fired the clock.
func TestAwaitExpiryFiresADeadlineArmedAfterTheTestFired(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	fired := make(chan struct{})
	late := func(delay time.Duration, work func()) func() bool {
		// A timer stopped before it reached the clock never fires, as a real one stopped early.
		var mutex sync.Mutex
		var stop func() bool
		stopped := false
		go func() {
			<-fired
			mutex.Lock()
			defer mutex.Unlock()
			if !stopped {
				stop = timer.AfterFunc(delay, work)
			}
		}()
		return func() bool {
			mutex.Lock()
			defer mutex.Unlock()
			if stop != nil {
				return stop()
			}
			if stopped {
				return false // a real timer's second stop
			}
			stopped = true
			return true
		}
	}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AfterFunc: late})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)

	timer.fireAll() // nothing armed yet
	close(fired)
	awaitExpiry(t, timer, application, requested.ID, model.SummaryNoPush)
}

// awaitExpiry fires a retried takeover's next try even when another timer of the clock was armed
// after it, as a failed read's retry is on a loaded host: here every arm of the dispatcher is
// followed by one such timer, which does nothing.
func TestAwaitExpiryFiresTheRetryWhateverWasArmedAfterIt(t *testing.T) {
	t.Parallel()
	fail := &atomic.Bool{}
	timer := newClock(t)
	followed := func(delay time.Duration, work func()) func() bool {
		stop := timer.AfterFunc(delay, work)
		timer.AfterFunc(time.Second, func() {})
		return stop
	}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AfterFunc:    followed,
		IntakeRemote: func(remote *git.Repositories) service.Remote { return troubledRemote{Repositories: remote, fail: fail} },
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	awaitArmed(t, timer)
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken
	fail.Store(true)                                           // the deadline's takeover fails once

	timer.fireAll()
	awaitExpiry(t, timer, application, requested.ID, "its push had arrived; queued")
}
