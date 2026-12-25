package service_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The tests of this file hold B66's rule of a run's waiting deadline: one scheduling owns it, a
// callback that is not the owner's does nothing, and the owner alone arms the same deadline again.

// deadlineTimers hands the waiting deadlines, an hour away in these tests, to the test. The short
// timers, the next try of a takeover and of a failed read, run on the real clock, or go to the test
// too while hold is set.
type deadlineTimers struct {
	waiting, retries chan func()
	hold             atomic.Bool
}

func newDeadlineTimers() *deadlineTimers {
	return &deadlineTimers{waiting: make(chan func(), 16), retries: make(chan func(), 16)}
}

func (d *deadlineTimers) AfterFunc(delay time.Duration, work func()) func() bool {
	switch {
	case delay > 30*time.Minute:
		d.waiting <- work
	case d.hold.Load():
		d.retries <- work
	default:
		return time.AfterFunc(delay, work).Stop
	}
	return func() bool { return false }
}

// handled tells of every batch of changed runs once the dispatcher acted on it.
type handled chan []model.Run

func (h handled) Observe(_ context.Context, runs []model.Run) { h <- runs }
func (h handled) Resync(context.Context)                      {}

// holdOnce is a seam that holds its first caller after set: it says so on reached and lets it go on
// at release.
type holdOnce struct {
	set              atomic.Bool
	reached, release chan struct{}
	once             sync.Once
}

func newHoldOnce(t *testing.T) *holdOnce {
	hold := &holdOnce{reached: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(hold.goOn) // before the dispatcher's stop, which waits for the callback
	return hold
}

func (hold *holdOnce) wait() {
	if hold.set.CompareAndSwap(true, false) {
		close(hold.reached)
		<-hold.release
	}
}

func (hold *holdOnce) goOn() { hold.once.Do(func() { close(hold.release) }) }

// heldRemote is troubledRemote whose snapshot read waits at hold first.
type heldRemote struct {
	troubledRemote
	hold *holdOnce
}

func (r heldRemote) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	r.hold.wait()
	return r.troubledRemote.Snapshot(ctx, project, run)
}

// waitingRun is a run that waits for its push, on an application without a dispatcher of its own.
func waitingRun(t *testing.T, remote func(remote *git.Repositories) service.Remote) (*testapplication.Application, uuid.UUID, *api.RequestedRunItem) {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, IntakeRemote: remote})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	return application, projectID, requested
}

func expired(run uuid.UUID, how string) map[string]string {
	return map[string]string{"name": "run.expire", "run.id": run.String(), "run.expire": how}
}

// requireTakenAtSecondTry waits until the deadline's second try queued the run.
func requireTakenAtSecondTry(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	taken := application.Events.AwaitFields(t, expired(run, "its push had arrived; queued"))
	require.EqualValues(t, 2, taken["run"].(map[string]any)["expire_attempt"])
}

// disowned and pausedMeanwhile are what the callback of an expiry says that is not the owner's: one
// that began as none, and one whose takeover a pause ended.
const (
	disowned        = "its deadline is over or another expiry's"
	pausedMeanwhile = "ended by a pause or the server's stop"
)

// requireNothingDecided waits for the end of a callback the test let go, told by how, and holds
// that it decided nothing.
func requireNothingDecided(t *testing.T, application *testapplication.Application, run uuid.UUID, how string) {
	t.Helper()
	event := application.Events.AwaitFields(t, expired(run, how))
	if how == disowned {
		require.NotContains(t, event["run"], "reconcile_error", "it began no intake")
	}
	current, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, current.State)
}

// awaitResynchronised waits until the dispatcher's count-th resynchronisation succeeded whole: no
// read, no fence of it and no other try is left to meet what the test holds or refuses next.
func awaitResynchronised(t *testing.T, application *testapplication.Application, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		succeeded := 0
		for _, event := range application.Events.Matching("name", "run.resync") {
			if event["outcome"] == "success" && event["resync"] == nil { // which holds what it could not do
				succeeded++
			}
		}
		return succeeded >= count
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "resynchronisation %d", count)
}

const failedForAMoment = "its intake failed for a moment; tried again"

// A change of the run that arrives while its takeover runs leaves the deadline to that takeover,
// whose next try keeps its backoff and count.
func TestAChangeDuringATakeoverDoesNotDropItsNextTry(t *testing.T) {
	t.Parallel()
	fail, held := &atomic.Bool{}, newHoldOnce(t)
	application, projectID, requested := waitingRun(t, func(remote *git.Repositories) service.Remote {
		return heldRemote{troubledRemote: troubledRemote{Repositories: remote, fail: fail}, hold: held}
	})
	timers, changes, acted := newDeadlineTimers(), make(chan livewire.Change), make(handled, 16)
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: application.Runs, feed: scriptedFeed{changes: changes}, afterFunc: timers.AfterFunc, observers: []service.RunObserver{acted},
	})
	runDispatcher(t, dispatcher)
	t.Cleanup(held.goOn)
	deadline := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline")
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken: the deadline takes it

	fail.Store(true)
	held.set.Store(true)
	deadline()
	testapplication.Receive(t, held.reached, testapplication.AwaitDeadline, "the takeover")
	testapplication.Send(t, changes, changed(requested.ID), testapplication.AwaitDeadline, "changes")
	for len(testapplication.Receive(t, acted, testapplication.AwaitDeadline, "the change")) == 0 { // a read that failed is tried again
	}
	held.goOn()

	application.Events.AwaitFields(t, expired(requested.ID, failedForAMoment))
	requireTakenAtSecondTry(t, application, requested.ID)
}

// A timer that had fired before its expiry was replaced decides nothing when its work runs: the
// run waits out the backoff of the try that replaced it.
func TestASupersededExpiryDoesNothing(t *testing.T) {
	t.Parallel()
	fail := &atomic.Bool{}
	application, projectID, requested := waitingRun(t, func(remote *git.Repositories) service.Remote {
		return troubledRemote{Repositories: remote, fail: fail}
	})
	timers := newDeadlineTimers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, afterFunc: timers.AfterFunc})
	runDispatcher(t, dispatcher)
	deadline := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline")
	pushDirectly(t, application, projectID, requested.RefName)
	awaitResynchronised(t, application, 1)
	fail.Store(true)
	timers.hold.Store(true)
	deadline()
	retry := testapplication.Receive(t, timers.retries, testapplication.AwaitDeadline, "the next try")

	deadline()
	requireNothingDecided(t, application, requested.ID, disowned)

	retry()
	requireTakenAtSecondTry(t, application, requested.ID)
}

// interruptedLeadership is a leadership whose fence can be held before it is taken, and that leads
// from lead to lose.
type interruptedLeadership struct {
	held   *holdOnce
	mutex  sync.Mutex
	period context.Context //nolint:containedctx // the leading period is what the type models
	end    context.CancelFunc
}

func (l *interruptedLeadership) lead() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.period, l.end = context.WithCancel(context.Background())
}

// lose ends the period: until lead, every fence is one that ended.
func (l *interruptedLeadership) lose() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.end()
}

func (l *interruptedLeadership) Await(ctx context.Context) error { return ctx.Err() }

func (l *interruptedLeadership) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	l.held.wait()
	l.mutex.Lock()
	defer l.mutex.Unlock()
	fenced, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.period, cancel)
	return fenced, func() {
		stop()
		cancel()
	}
}

// An expiry's callback that stood still over a loss and a resume of the leadership decides nothing:
// the resume armed the deadline anew, and that expiry's next try is waited for (B81).
func TestAnExpiryFromBeforeALossDoesNothingAfterTheResume(t *testing.T) {
	t.Parallel()
	fail, held := &atomic.Bool{}, newHoldOnce(t)
	application, projectID, requested := waitingRun(t, func(remote *git.Repositories) service.Remote {
		return troubledRemote{Repositories: remote, fail: fail}
	})
	leader := &interruptedLeadership{held: held}
	leader.lead()
	timers := newDeadlineTimers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: silentFeed{}, afterFunc: timers.AfterFunc, leadership: leader})
	runDispatcher(t, dispatcher)
	t.Cleanup(held.goOn)
	require.NoError(t, dispatcher.Resume(t.Context()))
	former := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline")
	awaitResynchronised(t, application, 1)
	pushDirectly(t, application, projectID, requested.RefName)
	held.set.Store(true)
	former()
	testapplication.Receive(t, held.reached, testapplication.AwaitDeadline, "the callback")

	leader.lose()
	dispatcher.Pause()
	leader.lead()
	fail.Store(true) // the resume's own taking fails, so the run keeps waiting for its deadline
	require.NoError(t, dispatcher.Resume(t.Context()))
	deadline := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline after the resume")
	awaitResynchronised(t, application, 2)
	fail.Store(true)
	timers.hold.Store(true)
	deadline()
	retry := testapplication.Receive(t, timers.retries, testapplication.AwaitDeadline, "the next try")

	held.goOn()
	requireNothingDecided(t, application, requested.ID, disowned)

	retry()
	requireTakenAtSecondTry(t, application, requested.ID)
}

// A short window of maintenance moves the run's recorded end and leaves its deadline where it is.
// An expiry whose first read failed learns of it only as it ends the run, and arms that same
// deadline again (B117); when that read fails too, its next try does.
func TestAnExpiryThatMeetsAWindowItDidNotReadArmsTheDeadlineAgain(t *testing.T) {
	t.Parallel()
	for name, unread := range map[string]bool{"the run is read": false, "the run is not read": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application, _, requested := waitingRun(t, nil)
			refusing := application.NewRefusingRuns(t)
			timers := newDeadlineTimers()
			dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, feed: scriptedFeed{}, afterFunc: timers.AfterFunc})
			runDispatcher(t, dispatcher)
			deadline := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline")
			awaitResynchronised(t, application, 1)
			until := time.Now().Add(time.Minute)
			require.NoError(t, application.Runs.RecordMaintenance(t.Context(), requested.ID, until))

			refusing.Refuse.Store(true) // the expiry's first read
			deadline()
			testapplication.Receive(t, refusing.Refused, testapplication.AwaitDeadline, "the refused read")
			if unread {
				refusing.Pass.Store(1) // the run's end, which meets the window, and not the read after it
			} else {
				refusing.Refuse.Store(false)
			}
			application.Events.AwaitFields(t, expired(requested.ID, "a collection's window moved its deadline"))
			refusing.Refuse.Store(false)
			if !unread {
				testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline again")()
			}

			require.Eventually(t, func() bool {
				ended, err := application.Runs.ByID(t.Context(), requested.ID)
				return err == nil && ended.State == model.RunStateFinished
			}, testapplication.AwaitDeadline, 20*time.Millisecond, "the run ends under maintenance")
		})
	}
}

// An end the record refuses is written again only while its expiry owns the deadline: a pause
// between two attempts leaves the run to the deadline the resume armed.
func TestAnEndTriedAgainAfterAPauseLeavesTheRunToTheResume(t *testing.T) {
	t.Parallel()
	taking := newHoldOnce(t)
	application, _, requested := waitingRun(t, func(remote *git.Repositories) service.Remote {
		return heldRemote{troubledRemote: troubledRemote{Repositories: remote, fail: &atomic.Bool{}}, hold: taking}
	})
	refusing := application.NewRefusingRuns(t)
	leader := &interruptedLeadership{held: newHoldOnce(t)}
	leader.lead()
	timers := newDeadlineTimers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, feed: silentFeed{}, afterFunc: timers.AfterFunc, leadership: leader})
	runDispatcher(t, dispatcher)
	t.Cleanup(taking.goOn)
	require.NoError(t, dispatcher.Resume(t.Context()))
	deadline := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline")
	awaitResynchronised(t, application, 1)
	taking.set.Store(true)
	deadline()
	testapplication.Receive(t, taking.reached, testapplication.AwaitDeadline, "the takeover")
	refusing.Refuse.Store(true) // the takeover finds no push, so what is refused is the run's end
	taking.goOn()
	testapplication.Receive(t, refusing.Refused, testapplication.AwaitDeadline, "the refused end")

	leader.lose()
	dispatcher.Pause()
	leader.lead()
	refusing.Refuse.Store(false)
	require.NoError(t, dispatcher.Resume(t.Context()))
	deadline = testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline after the resume")
	requireNothingDecided(t, application, requested.ID, disowned)

	deadline()
	application.Events.AwaitFields(t, expired(requested.ID, model.SummaryNoPush))
}

// overdueTrees is a repository whose first count answers only once the test lets it, after its
// caller's time ran out, which ended tells.
type overdueTrees struct {
	*git.Repositories
	first          atomic.Bool
	ended, release chan struct{}
}

func (o *overdueTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if !o.first.CompareAndSwap(false, true) {
		return o.Repositories.Walk(ctx, project, revision, bounds)
	}
	<-ctx.Done()
	close(o.ended)
	<-o.release
	return model.TreeTotals{}, ctx.Err()
}

// A takeover whose count ran out of time refuses the run by writes that outlast its own window, and
// so a loss of the leadership too: it makes none once the resume armed the deadline anew, and
// leaves the push to that deadline (B81, B92).
func TestACountOutOfTimeRefusesNothingAfterTheResume(t *testing.T) {
	t.Parallel()
	trees := &overdueTrees{ended: make(chan struct{}), release: make(chan struct{})}
	letGo := sync.OnceFunc(func() { close(trees.release) })
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, RecoveryTimeout: 5 * time.Second, CountTimeout: heldCountTimeout,
		Trees: func(remote *git.Repositories) service.Trees {
			trees.Repositories = remote
			return trees
		},
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	leader := &interruptedLeadership{held: newHoldOnce(t)}
	leader.lead()
	timers := newDeadlineTimers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: silentFeed{}, afterFunc: timers.AfterFunc, leadership: leader})
	runDispatcher(t, dispatcher)
	t.Cleanup(letGo)
	require.NoError(t, dispatcher.Resume(t.Context()))
	deadline := testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline")
	awaitResynchronised(t, application, 1)
	pushDirectly(t, application, projectID, requested.RefName)
	deadline()
	testapplication.Receive(t, trees.ended, testapplication.AwaitDeadline, "the end of the takeover's window")

	leader.lose()
	dispatcher.Pause()
	leader.lead()
	require.NoError(t, dispatcher.Resume(t.Context()))
	testapplication.Receive(t, timers.waiting, testapplication.AwaitDeadline, "the deadline after the resume")
	awaitResynchronised(t, application, 2)
	letGo()

	requireNothingDecided(t, application, requested.ID, pausedMeanwhile)
	_, err = application.Execution.Remote.Snapshot(t.Context(), projectID, requested.ID)
	require.NoError(t, err, "the push stays for the deadline")
}

// An intake that lost its claim on the run before it was admitted takes nothing.
func TestAnIntakeWithoutItsClaimTakesNothing(t *testing.T) {
	t.Parallel()
	application, projectID, requested := waitingRun(t, nil)
	pushDirectly(t, application, projectID, requested.RefName)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)

	decided, err := application.Execution.Intake.ReconcileWhile(t.Context(), *run, func() bool { return false })
	require.ErrorIs(t, err, service.ErrDeadlineLost)
	require.False(t, decided.Decided())

	decided, err = application.Execution.Intake.ReconcileWhile(t.Context(), *run, func() bool { return true })
	require.NoError(t, err)
	require.True(t, decided.Queued())
}
