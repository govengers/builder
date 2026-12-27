package service_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/govengers/livewire/client"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// originGate is a code host's door: it holds or refuses what the relay asks.
type originGate struct {
	mutex  sync.Mutex
	held   chan struct{} // non-nil: requests wait for it
	status int           // non-zero: requests are answered with it
	gone   bool          // requests get no answer: their connection closes
}

func (g *originGate) wrap(backend http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		g.mutex.Lock()
		held := g.held
		g.mutex.Unlock()
		if held != nil {
			select {
			case <-held:
			case <-request.Context().Done():
				return
			}
		}
		g.mutex.Lock()
		status, gone := g.status, g.gone
		g.mutex.Unlock()
		if gone {
			panic(http.ErrAbortHandler)
		}
		if status != 0 {
			http.Error(writer, "the origin's own words, at https://code.example.com", status)
			return
		}
		backend.ServeHTTP(writer, request)
	})
}

// drop makes the origin unreachable and keeps its port: closed, a test running beside would get
// the port for its own code host, which this one's client trusts and fetches from.
func (g *originGate) drop() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.gone = true
}

func (g *originGate) hold() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	if g.held == nil {
		g.held = make(chan struct{})
	}
}

func (g *originGate) open() {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	if g.held != nil {
		close(g.held)
		g.held = nil
	}
}

func (g *originGate) refuse(status int) {
	g.mutex.Lock()
	defer g.mutex.Unlock()
	g.status = status
}

// mirrored is a server with one project whose origin is a code host, its mirror still empty.
type mirrored struct {
	t           *testing.T
	application *testapplication.Application
	host        *codeHost
	gate        *originGate
	project     uuid.UUID
}

func newMirrored(t *testing.T, options testapplication.ExecutionOptions) *mirrored {
	t.Helper()
	return newMirroredOn(t, options, func(options testapplication.ExecutionOptions) *testapplication.Application {
		return testapplication.NewWithExecution(t, postgres, options)
	})
}

func newMirroredOn(t *testing.T, options testapplication.ExecutionOptions, serve func(testapplication.ExecutionOptions) *testapplication.Application) *mirrored {
	t.Helper()
	gate := &originGate{}
	host := newCodeHostBehind(t, gate.wrap)
	t.Cleanup(gate.open) // before the server's close, which waits for held requests
	if options.Origin == nil {
		options.Origin = &testapplication.OriginOptions{}
	}
	options.Origin.Upstream = host.server.Client()
	application := serve(options)
	fixture := &mirrored{t: t, application: application, host: host, gate: gate}
	fixture.project, _ = project(t, application)
	_, err := application.Pool.Exec(t.Context(), "UPDATE projects SET origin_url = $2, default_branch = 'main' WHERE id = $1",
		fixture.project, host.server.URL+"/.git")
	require.NoError(t, err)
	host.commit("README", "first\n")
	return fixture
}

// unpublished is a commit of the host that no branch holds yet; publish puts main on it.
func (f *mirrored) unpublished() string {
	f.t.Helper()
	return f.host.git("commit-tree", f.host.git("rev-parse", "HEAD^{tree}"), "-p", "HEAD", "-m", uuid.NewString())
}

func (f *mirrored) publish(commit string) {
	f.t.Helper()
	f.host.git("update-ref", "refs/heads/main", commit)
}

func (f *mirrored) run(id uuid.UUID) model.Run {
	f.t.Helper()
	run, err := f.application.Runs.ByID(f.t.Context(), id)
	require.NoError(f.t, err)
	return *run
}

// decided waits until the run waits no more.
func (f *mirrored) decided(id uuid.UUID) model.Run {
	f.t.Helper()
	if !assert.Eventually(f.t, func() bool { return f.run(id).State != model.RunStateWaiting },
		testapplication.AwaitDeadline, 10*time.Millisecond, "the run leaves waiting") {
		// what the fetches and intakes said: a failed fetch is tried again only after a minute
		for _, event := range f.application.Events.All() {
			if event["name"] == "origin.fetch" || event["name"] == "run.intake" {
				f.t.Log(event)
			}
		}
		f.t.FailNow()
	}
	return f.run(id)
}

// taken waits until the run has its commit: its tree is that commit's.
func (f *mirrored) taken(id uuid.UUID, commit string) {
	f.t.Helper()
	run := f.decided(id)
	require.Equal(f.t, f.host.git("rev-parse", commit+"^{tree}"), run.Tree, "state %s: %s", run.State, run.Summary)
}

// refused waits until the run ended errored with the summary.
func (f *mirrored) refused(id uuid.UUID, summary string) {
	f.t.Helper()
	run := f.decided(id)
	require.Equal(f.t, model.RunStateFinished, run.State)
	require.Equal(f.t, model.VerdictErrored, run.Verdict)
	require.Equal(f.t, summary, run.Summary)
}

// waits waits until the run's intake was answered "waits for the origin" count times.
func (f *mirrored) waits(id uuid.UUID, count int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		events := 0
		for _, event := range f.application.Events.Matching("run.intake", "waits for the origin") {
			if run, found := event["run"].(map[string]any); found && run["id"] == id.String() {
				events++
			}
		}
		return events >= count
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the run waits")
	require.Equal(f.t, model.RunStateWaiting, f.run(id).State)
}

func (f *mirrored) fetches() int {
	return len(f.application.Events.Matching("project.id", f.project.String()))
}

func (f *mirrored) noWait(id uuid.UUID) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		_, waiting := f.application.Execution.Origins.Waits(id)
		return !waiting
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the wait is gone")
}

func absent() string { return model.ErrCommitNotFound.Error() }

func unknownCommit() string { return strings.ReplaceAll(uuid.NewString(), "-", "") + "01234567" }

func TestARefPushedToTheOriginWithoutADeliveryIsFetchedAndTaken(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	commit := fixture.host.commit("NEXT", "next\n")

	id := requestRefRun(t, fixture.application, commit)

	fixture.taken(id, commit)
	fixture.noWait(id)
}

func TestAFetchBegunBeforeTheRequestDoesNotMakeItsCommitAbsent(t *testing.T) {
	t.Parallel()
	var once sync.Once
	gate := make(chan *originGate, 1)
	// the first fetch's end closes the door before the next one starts
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Ended: func(uuid.UUID, service.OriginFetch) {
			select {
			case door := <-gate:
				once.Do(door.hold)
			default:
			}
		},
	}})
	commit := fixture.unpublished()
	fixture.gate.hold()
	fixture.application.Execution.Origins.Request(fixture.project)
	id := requestRefRun(t, fixture.application, commit)
	fixture.waits(id, 1)

	gate <- fixture.gate
	fixture.gate.open()
	fixture.waits(id, 2) // the first fetch ended without the commit

	fixture.publish(commit)
	fixture.gate.open()
	fixture.taken(id, commit)
}

// awaiting steps between an intake and the origin service around its Await.
type awaiting struct {
	service.CommitOrigins
	before func(run uuid.UUID)
	after  func(run uuid.UUID, answer service.OriginAnswer)
}

func (a *awaiting) Await(run uuid.UUID, generation int64, ticket service.OriginTicket) service.OriginAnswer {
	if a.before != nil {
		a.before(run)
	}
	answer := a.CommitOrigins.Await(run, generation, ticket)
	if a.after != nil {
		a.after(run, answer)
	}
	return answer
}

func TestAFetchThatEndsBetweenTheLookAndTheDecisionIsLookedAtAgain(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	commit := fixture.unpublished()
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, commit)
	fixture.waits(id, 1)
	var once sync.Once
	steps.before = func(run uuid.UUID) {
		once.Do(func() { // the fetch that brings the commit ends now, after the look
			look := steps.Register(fixture.project, run)
			fixture.publish(commit)
			fixture.gate.open()
			require.Eventually(t, func() bool { return steps.Register(fixture.project, run) != look }, testapplication.AwaitDeadline, 10*time.Millisecond)
		})
	}

	_, err := fixture.application.Execution.Intake.Reconcile(t.Context(), fixture.run(id))

	require.NotErrorIs(t, err, model.ErrCommitNotFound)
	fixture.taken(id, commit)
}

func TestAFetchThatEndsWhileTheIntakeIsUnderWayIsNotLost(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	commit := fixture.unpublished()
	fixture.gate.hold()
	var once sync.Once
	steps.after = func(run uuid.UUID, _ service.OriginAnswer) {
		once.Do(func() { // decided to wait; the fetch ends and wakes before the intake lets go
			fixture.publish(commit)
			fixture.gate.open()
			// the wake waits for this intake, or found it under way and gave up
			require.Eventually(t, func() bool {
				return fixture.application.Execution.Intake.ParkedAfterPush(run) > 0 || len(fixture.application.Events.Matching("run.intake", "under way")) > 0
			}, testapplication.AwaitDeadline, 10*time.Millisecond)
		})
	}

	id := requestRefRun(t, fixture.application, commit)

	fixture.taken(id, commit)
}

// The fetch's wake may reach the dispatcher after its intake gave its answer and before it gave
// the run's retry back: the wake is not lost.
func TestAWakeWhileTheIntakeIsNotYetGivenBackIsTakenAfterIt(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	commit := fixture.unpublished()
	fixture.gate.hold()
	var looked, ended sync.Once
	release := make(chan struct{})
	open := sync.OnceFunc(func() { close(release) })
	t.Cleanup(open) // before the server's close, which waits for the held intake
	fixture.application.Events.OnEmit(func(fields map[string]any) {
		if fields["name"] == "run.intake" {
			ended.Do(func() { <-release })
		}
	})
	steps.after = func(run uuid.UUID, _ service.OriginAnswer) {
		looked.Do(func() { // decided to wait; the fetch ends and wakes before the intake lets go
			fixture.publish(commit)
			fixture.gate.open()
			require.Eventually(t, func() bool { return fixture.application.Execution.Intake.ParkedAfterPush(run) > 0 },
				testapplication.AwaitDeadline, 10*time.Millisecond)
		})
	}

	id := requestRefRun(t, fixture.application, commit)

	require.Eventually(t, func() bool { return fixture.application.Execution.Dispatcher.IntakeAskedAgain(id) },
		testapplication.AwaitDeadline, 10*time.Millisecond, "the wake finds the intake not given back")
	open()
	fixture.taken(id, commit)
}

func TestACommitTheProtectedStepBroughtIsTakenThoughTheOtherFailed(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{MaximumBranches: 1}})
	fixture.host.git("branch", "one")
	fixture.host.git("branch", "two")
	commit := fixture.host.commit("NEXT", "next\n")

	id := requestRefRun(t, fixture.application, commit)

	fixture.taken(id, commit)
}

func TestAFailedFetchIsTriedAgainWhileARunWaits(t *testing.T) {
	t.Parallel()
	var fixture *mirrored
	var mutex sync.Mutex
	failed, stale := 0, false
	ready := make(chan struct{})
	fixture = newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		RetryLadder: []time.Duration{time.Millisecond}, // one rung: past it without the runs that wait
		Ended: func(project uuid.UUID, fetch service.OriginFetch) {
			<-ready
			mutex.Lock()
			defer mutex.Unlock()
			if project != fixture.project || !fetch.Failed() {
				return
			}
			failed++
			stale = !fixture.application.Execution.Origins.StaleSince(project, service.MirrorStepProtected).IsZero()
			if failed == 4 {
				fixture.gate.refuse(0)
			}
		},
	}})
	close(ready)
	commit := fixture.host.commit("NEXT", "next\n")
	fixture.gate.refuse(http.StatusInternalServerError)

	id := requestRefRun(t, fixture.application, commit)

	fixture.taken(id, commit)
	mutex.Lock()
	defer mutex.Unlock()
	require.Equal(t, 4, failed)
	require.True(t, stale, "the retries leave the mirror stale")
}

func TestADeadlineSaysWhyTheCommitNeverCame(t *testing.T) {
	t.Parallel()
	for name, ways := range map[string]struct {
		prepare  func(fixture *mirrored)
		interval time.Duration
		reason   string
	}{
		"a failed fetch": {
			prepare: func(fixture *mirrored) { fixture.gate.refuse(http.StatusInternalServerError) },
			reason:  "the origin could not be fetched: HTTP 500",
		},
		"a fetch under way": {
			prepare: func(fixture *mirrored) { fixture.gate.hold() },
			reason:  "the fetch of the origin is still running",
		},
		"no fetch yet": { // the interval holds the next start back
			interval: time.Hour,
			prepare: func(fixture *mirrored) {
				fixture.application.Execution.Origins.Request(fixture.project)
				fixture.application.Events.AwaitFields(t, map[string]string{"project.id": fixture.project.String()})
			},
			reason: "the fetch of the origin has not started",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			timer := newClock(t)
			fixture := newMirrored(t, testapplication.ExecutionOptions{
				AfterFunc: timer.AfterFunc, Origin: &testapplication.OriginOptions{Interval: ways.interval, RetryLadder: []time.Duration{time.Hour}},
			})
			ways.prepare(fixture)
			commit := unknownCommit()
			id := requestRefRun(t, fixture.application, commit)
			fixture.waits(id, 1)
			if name == "a failed fetch" {
				require.Eventually(t, func() bool {
					wait, _ := fixture.application.Execution.Origins.Waits(id)
					return wait.Failure != ""
				}, testapplication.AwaitDeadline, 10*time.Millisecond)
			}

			timer.fireAll()

			fixture.refused(id, absent()+": "+ways.reason)
			run := fixture.run(id)
			require.Equal(t, commit, run.Commit)
			require.NotContains(t, run.Summary, "://")
			fixture.noWait(id)
		})
	}
}

func TestADeadlineAWindowMovedStillNamesTheMissingCommit(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	fixture := newMirrored(t, testapplication.ExecutionOptions{AfterFunc: timer.AfterFunc, WaitingDeadline: time.Minute})
	fixture.gate.hold()
	require.NoError(t, fixture.application.Execution.Remote.Ensure(t.Context(), fixture.project))
	_, finish := openWindow(t, fixture.application, fixture.project)
	id := requestRefRun(t, fixture.application, unknownCommit())
	require.Eventually(t, func() bool { return fixture.run(id).MaintenanceUntil != nil }, testapplication.AwaitDeadline, 10*time.Millisecond)
	finish()
	fixture.waits(id, 1)

	timer.fireAll()

	fixture.refused(id, absent()+": the fetch of the origin is still running")
}

func TestAHundredRunsOfCommitsThatDoNotExistCostTwoFetches(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	fixture.gate.hold()
	var runs []uuid.UUID
	for range 100 {
		runs = append(runs, requestRefRun(t, fixture.application, unknownCommit()))
	}
	for _, id := range runs {
		fixture.waits(id, 1)
	}

	fixture.gate.open()

	for _, id := range runs {
		fixture.refused(id, absent())
		fixture.noWait(id)
	}
	require.LessOrEqual(t, fixture.fetches(), 2)
}

func TestARepeatedIntakeOfAWaitingRunRequestsNoFurtherFetch(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, unknownCommit())
	fixture.waits(id, 1)

	for range 3 {
		_, err := fixture.application.Execution.Intake.Reconcile(t.Context(), fixture.run(id))
		require.ErrorIs(t, err, service.ErrAwaitsOrigin)
	}
	fixture.gate.open()

	fixture.refused(id, absent())
	require.Equal(t, 1, fixture.fetches())
}

func TestARefOfAServerThatCannotMirrorIsRefusedAtOnce(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Unavailable: errors.New("git is too old"),
	}})

	id := requestRefRun(t, fixture.application, unknownCommit())

	fixture.refused(id, absent())
	require.Zero(t, fixture.fetches())
}

func TestARunEndsWhenItsProjectLosesItsMirrorWhileItWaits(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, unknownCommit())
	fixture.waits(id, 1)

	_, err := fixture.application.Pool.Exec(t.Context(), "UPDATE projects SET default_branch = NULL WHERE id = $1", fixture.project)
	require.NoError(t, err)
	fixture.gate.open()

	fixture.refused(id, absent())
	fixture.noWait(id)
}

func TestACancelledRunWaitsNoMore(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	fixture.gate.hold()
	commit := fixture.unpublished()
	id := requestRefRun(t, fixture.application, commit)
	fixture.waits(id, 1)

	_, err := fixture.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)

	fixture.noWait(id)
	fixture.publish(commit)
	fixture.gate.open()
	fixture.application.Events.AwaitFields(t, map[string]string{"name": "origin.fetch", "project.id": fixture.project.String()})
	require.Equal(t, model.RunStateCancelled, fixture.run(id).State)
}

// A server that paused, and one started anew, take a waiting run's intake again: the run is
// decided by the leading period's fetches.
func TestAWaitingRunIsDecidedAfterAPause(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	fixture := newMirroredOn(t, testapplication.ExecutionOptions{}, func(options testapplication.ExecutionOptions) *testapplication.Application {
		return testapplication.NewLeading(t, testapplication.LeadingOptions{URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: options})
	})
	commit := fixture.unpublished()
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, commit)
	fixture.waits(id, 1)

	terminateLockSession(t, observer, fixture.application.Leader)
	awaitLeaderState(t, fixture.application.Leader, leadership.StatePaused)
	fixture.publish(commit)
	fixture.gate.open()
	resumes <- struct{}{}
	awaitLeaderState(t, fixture.application.Leader, leadership.StateLeading)

	fixture.taken(id, commit)
}

func TestAWaitingRunIsDecidedAfterARestart(t *testing.T) {
	t.Parallel()
	url, data, installation := maintained.Database(t), t.TempDir(), uuid.New()
	serve := func(options testapplication.ExecutionOptions) *testapplication.Application {
		options.DataDirectory = data
		return testapplication.NewLeading(t, testapplication.LeadingOptions{URL: url, Events: &testapplication.Events{}, Installation: installation, Execution: options})
	}
	var options testapplication.ExecutionOptions
	first := newMirroredOn(t, testapplication.ExecutionOptions{}, func(made testapplication.ExecutionOptions) *testapplication.Application {
		options = made
		return serve(made)
	})
	commit := first.unpublished()
	first.gate.hold()
	id := requestRefRun(t, first.application, commit)
	first.waits(id, 1)
	first.application.Stop()
	first.publish(commit)
	first.gate.open()

	first.application = serve(options) // no waits: the reconciliation registers them anew

	first.taken(id, commit)
}

func TestAWaitingRunSaysWhatItWaitsForAndWhy(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{RetryLadder: []time.Duration{time.Hour}}})
	fixture.gate.refuse(http.StatusInternalServerError)
	commit := fixture.host.commit("NEXT", "next\n")
	client := fixture.application.Client(t, testapplication.AdminKey)
	id := requestRefRun(t, fixture.application, commit)

	require.Eventually(t, func() bool {
		run, err := client.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: id})
		return err == nil && run.WaitingFor != nil && *run.WaitingFor == api.WaitingForCommit &&
			run.WaitingFailure != nil && *run.WaitingFailure == "HTTP 500"
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the read names the commit and the failed fetch")
	pushed, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.Equal(t, api.WaitingForPush, *pushed.Run.WaitingFor)

	fixture.gate.refuse(0)
	fixture.application.Execution.Origins.Request(fixture.project)
	fixture.taken(id, commit)
	run, err := client.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: id})
	require.NoError(t, err)
	require.Nil(t, run.WaitingFor)
	require.Nil(t, run.WaitingFailure)
}

// The retries of a waiting run climb no rung of the ladder (B112, B113): once the run has ended,
// the ladder goes on where it was, and the mirror is not stale early.
func TestTheRetriesOfAWaitingRunLeaveTheLadderWhereItWas(t *testing.T) {
	t.Parallel()
	// The run has to end before the second rung is due, which on a loaded machine takes seconds.
	const second = 10 * time.Second
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		RetryLadder: []time.Duration{10 * time.Millisecond, second, time.Hour},
	}})
	stale := func() bool {
		return !fixture.application.Execution.Origins.StaleSince(fixture.project, service.MirrorStepProtected).IsZero()
	}
	fetched := func(count int) {
		require.Eventually(t, func() bool { return fixture.fetches() >= count }, testapplication.AwaitDeadline, time.Millisecond, "%d fetches", count)
	}
	fixture.gate.refuse(http.StatusServiceUnavailable)
	id := requestRefRun(t, fixture.application, unknownCommit())
	fetched(4) // more than the ladder has rungs, all within its second one

	cancelled := time.Now()
	_, err := fixture.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	fixture.noWait(id)

	// The retry armed for the run ends, then the ladder's second rung. It is known by the pause
	// before it, since the retries of a waiting run come every 10 ms; how many fetches ran by the
	// time this looks says nothing.
	require.Eventually(t, func() bool {
		ends := fixture.application.Events.MatchingTimed("project.id", fixture.project.String())
		for i := 1; i < len(ends); i++ {
			if ends[i].At.After(cancelled) && ends[i].At.Sub(ends[i-1].At) > second/2 {
				return true
			}
		}
		return false
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the ladder's second rung")
	require.False(t, stale(), "the ladder's last rung is still due")
}

// A wait that was satisfied is looked at again when another fetch ended since the look, which may
// have brought the commit.
func TestAFetchThatEndsAfterTheSatisfyingOneIsLookedAtAgain(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	commit := fixture.unpublished()
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, commit)
	fixture.waits(id, 1)
	checking, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	steps.before = func(uuid.UUID) { // the intake the first fetch's end took: its look says satisfied
		once.Do(func() { close(checking); <-release })
	}
	fixture.gate.open()
	testapplication.Receive(t, checking, testapplication.AwaitDeadline, "absent after the first fetch")
	look := steps.Register(fixture.project, id)
	fixture.publish(commit)
	fixture.application.Execution.Origins.Request(fixture.project)
	require.Eventually(t, func() bool { return steps.Register(fixture.project, id) != look }, testapplication.AwaitDeadline, time.Millisecond)
	close(release)

	fixture.taken(id, commit)
}

// A commit another run's fetch brings between the look and the wait's registration wakes nobody:
// the look after the registration finds it.
func TestACommitFetchedBeforeTheWaitIsThereIsTaken(t *testing.T) {
	t.Parallel()
	steps := &registering{awaiting: &awaiting{}}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Interval: time.Hour, // one fetch: nothing wakes the run later
		Wrap:     func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	commit := fixture.host.commit("target", "test")
	before, release := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	steps.registering = func() {
		if held.CompareAndSwap(false, true) {
			close(before)
			<-release
		}
	}
	id := requestRefRun(t, fixture.application, commit)
	testapplication.Receive(t, before, testapplication.AwaitDeadline, "before the registration")
	other := requestRefRun(t, fixture.application, commit)
	fixture.taken(other, commit)
	fixture.noWait(other)
	close(release)

	fixture.taken(id, commit)
}

func TestARunCancelledBeforeItsWaitIsThereKeepsNone(t *testing.T) {
	t.Parallel()
	steps := &forgetting{awaiting: &awaiting{}, forgotten: make(chan uuid.UUID, 8)}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	fixture.gate.hold() // no fetch ends, whose wake would drop the wait
	before, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	steps.before = func(uuid.UUID) { once.Do(func() { close(before); <-release }) }
	id := requestRefRun(t, fixture.application, unknownCommit())
	testapplication.Receive(t, before, testapplication.AwaitDeadline, "before the registration")
	_, err := fixture.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	require.Equal(t, id, testapplication.Receive(t, steps.forgotten, testapplication.AwaitDeadline, "the cancellation was dispatched"))
	close(release)

	fixture.intakeEnded(id)
	_, waiting := fixture.application.Execution.Origins.Waits(id)
	require.False(t, waiting, "a run that left waiting keeps no wait")
}

// intakeEnded waits for the event of an intake of the run.
func (f *mirrored) intakeEnded(id uuid.UUID) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		for _, event := range f.application.Events.Matching("name", "run.intake") {
			if run, found := event["run"].(map[string]any); found && run["id"] == id.String() {
				return true
			}
		}
		return false
	}, testapplication.AwaitDeadline, time.Millisecond, "the intake ended")
}

// forgetting reports every wait dropped.
type forgetting struct {
	*awaiting
	forgotten chan uuid.UUID
}

func (f *forgetting) Forget(run uuid.UUID) {
	f.CommitOrigins.Forget(run)
	select {
	case f.forgotten <- run:
	default:
	}
}

func TestAChangedOriginIsFetchedBeforeACommitIsCalledAbsent(t *testing.T) {
	t.Parallel()
	ended, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Ended: func(_ uuid.UUID, fetch service.OriginFetch) {
			if fetch.Succeeded() {
				once.Do(func() { close(ended); <-resume })
			}
		},
	}})
	moved := newCodeHost(t)
	commit := moved.commit("new", "test")
	id := requestRefRun(t, fixture.application, commit)
	testapplication.Receive(t, ended, testapplication.AwaitDeadline, "the fetch of the former origin")
	_, err := fixture.application.Pool.Exec(t.Context(),
		"UPDATE projects SET origin_url = $2, origin_generation = origin_generation + 1, origin_url_generation = origin_url_generation + 1 WHERE id = $1",
		fixture.project, moved.server.URL+"/.git")
	require.NoError(t, err)
	close(resume)

	require.Equal(t, moved.git("rev-parse", "HEAD^{tree}"), fixture.decided(id).Tree, fixture.run(id).Summary)
}

func TestAResyncWakesTheRunsOfAProjectThatLostItsMirror(t *testing.T) {
	t.Parallel()
	mirroredProject, lost, run := uuid.New(), uuid.New(), uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirroredProject: 1}}
	woken := make(chan []uuid.UUID, 8)
	origins, ended := newFollowingOrigins(t, projects, &projectsFeed{}, func(options *service.OriginServiceOptions) {
		options.Woken = func(runs []uuid.UUID) { woken <- runs }
	})
	awaitFetch(t, ended)
	origins.Await(run, 1, origins.Register(lost, run))
	require.Contains(t, testapplication.Receive(t, woken, testapplication.AwaitDeadline, "its fetch ended"), run)

	origins.CompareOnResync(t.Context())

	require.Contains(t, testapplication.Receive(t, woken, testapplication.AwaitDeadline, "the resync"), run)
}

// A fetch without room is a failed start: the next one waits the interval (B112).
func TestWaitsWithoutRoomStartOneFetchPerInterval(t *testing.T) {
	t.Parallel()
	harness := newOriginHarnessWith(t, time.Minute, 2, func(*service.OriginServiceOptions) {})
	waitForLeading(t, harness)
	harness.free.Store(0)
	project := uuid.New()

	for range 20 {
		run := uuid.New()
		harness.service.Await(run, 1, harness.service.Register(project, run))
	}

	require.Len(t, harness.events.Matching("project.id", project.String()), 1)
}

// The wait of a satisfied run stays until the run has left waiting: a failed write of its end does
// not fetch again.
func TestARefusalThatFailedIsTriedAgainWithoutAFetch(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	_, err := fixture.application.Pool.Exec(t.Context(), `CREATE SEQUENCE refusals;
		CREATE FUNCTION refuse_once() RETURNS TRIGGER LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.state = 'finished' AND nextval('refusals') = 1 THEN RAISE EXCEPTION 'transient'; END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER refuse_once BEFORE UPDATE ON runs FOR EACH ROW EXECUTE FUNCTION refuse_once();`)
	require.NoError(t, err)

	id := requestRefRun(t, fixture.application, unknownCommit())

	fixture.refused(id, absent())
	require.Equal(t, 1, fixture.fetches())
}

// Why the commit is not there is the server's memory: a change of it is pushed to who reads the
// run live.
func TestAFailedFetchIsPushedToTheRunsReaders(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, unknownCommit())
	fixture.waits(id, 1)
	pushes, err := fixture.application.Client(t, testapplication.AdminKey).SubscribeRunsItem(t.Context(), apiclient.RunsItemParameters{ID: id})
	require.NoError(t, err)
	require.Nil(t, testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the snapshot").Data.WaitingFailure)

	fixture.gate.refuse(http.StatusServiceUnavailable)
	fixture.gate.open()

	push := testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the failure")
	require.NoError(t, push.Err)
	require.NotNil(t, push.Data.WaitingFailure)
	require.Equal(t, "HTTP 503", *push.Data.WaitingFailure)
}

// registering acts before and after a run's wait is registered, both before its intake looks for
// the commit; its first Forget is held back once registered is set, as for a cancellation not
// dispatched yet.
type registering struct {
	*awaiting
	registering, registered func()
	forgotten               chan uuid.UUID // told every Forget passed on, when set
	once, held              sync.Once
}

func (r *registering) Register(project, run uuid.UUID) service.OriginTicket {
	if r.registering != nil {
		r.registering()
	}
	ticket := r.CommitOrigins.Register(project, run)
	if r.registered != nil {
		r.once.Do(r.registered)
	}
	return ticket
}

func (r *registering) Forget(run uuid.UUID) {
	held := false
	if r.registered != nil {
		r.held.Do(func() { held = true })
	}
	if !held {
		r.CommitOrigins.Forget(run)
		select {
		case r.forgotten <- run:
		default:
		}
	}
}

func TestNothingIsRequestedForARunCancelledWhileItsCommitWasLookedFor(t *testing.T) {
	t.Parallel()
	steps := &registering{awaiting: &awaiting{}}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	var asked atomic.Int32
	steps.before = func(uuid.UUID) { asked.Add(1) }
	registered, release := make(chan struct{}), make(chan struct{})
	steps.registered = func() { close(registered); <-release }
	id := requestRefRun(t, fixture.application, unknownCommit())
	testapplication.Receive(t, registered, testapplication.AwaitDeadline, "registered")
	_, err := fixture.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	close(release)

	fixture.intakeEnded(id)
	require.Zero(t, asked.Load(), "no fetch is asked for")
	fixture.noWait(id)
}

// What a waiting run answers about the origin names neither its address nor its URL (B113); the
// server's own events may.
func TestAnUnreachableOriginIsNamedWithoutItsAddress(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	fixture.gate.drop()
	id := requestRefRun(t, fixture.application, unknownCommit())

	require.Eventually(t, func() bool {
		wait, _ := fixture.application.Execution.Origins.Waits(id)
		return wait.Failure != ""
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the fetch failed")

	run, err := fixture.application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: id})
	require.NoError(t, err)
	require.Equal(t, "no connection to the origin", *run.WaitingFailure)
}

// A user name or a password in an origin's address is refused at registration and at a change, so
// no URL the server's events carry ever holds one.
func TestAnOriginAddressWithACredentialIsNeverStoredNorRecorded(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	admin := fixture.application.Client(t, testapplication.AdminKey)
	for _, address := range []string{
		"https://user-marker:password-marker@example.com/b.git", "https://user-marker@example.com/b.git",
		"https://:password-marker@example.com/b.git", "https://user-marker:password-marker%zz@example.com/b.git",
	} {
		_, createError := admin.CreateProject(t.Context(), api.CreateProjectRequest{
			Name: "credentialed", Image: "sandbox:1", OriginURL: &address, DefaultBranch: new("main"),
		}, nil)
		_, changeError := admin.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"},
			api.UpdateProjectRequest{OriginURL: &address}, nil)

		for _, err := range []error{createError, changeError} {
			var refusal *client.Error
			require.ErrorAs(t, err, &refusal, address)
			require.Equal(t, http.StatusBadRequest, refusal.Status, address)
			require.NotContains(t, fmt.Sprintf("%v %v", refusal, refusal.Fields), "-marker")
		}
	}
	var stored int
	require.NoError(t, fixture.application.Pool.QueryRow(t.Context(),
		"SELECT count(*) FROM projects WHERE origin_url LIKE '%-marker%'").Scan(&stored))
	require.Zero(t, stored)
	require.NotContains(t, fixture.application.Events.Report(time.Time{}), "-marker")
}

// A publication counts before its fetch has ended: a commit it brought is not called absent.
func TestACommitPublishedByAFetchNotYetEndedIsLookedForAgain(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	published, finish := make(chan struct{}), make(chan struct{})
	var successes atomic.Int32
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
		Ended: func(_ uuid.UUID, fetch service.OriginFetch) {
			if fetch.Succeeded() && successes.Add(1) == 2 {
				close(published)
				<-finish
			}
		},
	}})
	defer close(finish)
	commit := fixture.unpublished()
	id, release := fixture.heldAfterTheFirstFetch(steps, commit)
	fixture.publish(commit)
	fixture.application.Execution.Origins.Request(fixture.project)
	testapplication.Receive(t, published, testapplication.AwaitDeadline, "the second fetch published")
	close(release)

	fixture.taken(id, commit)
}

// heldAfterTheFirstFetch requests a run of commit and holds the intake that the first fetch's end
// took, after its look and before it puts the miss to the wait; closing release lets it go on.
func (f *mirrored) heldAfterTheFirstFetch(steps *awaiting, commit string) (id uuid.UUID, release chan struct{}) {
	f.t.Helper()
	f.gate.hold()
	id = requestRefRun(f.t, f.application, commit)
	f.waits(id, 1)
	checking := make(chan struct{})
	release = make(chan struct{})
	var once sync.Once
	steps.before = func(uuid.UUID) {
		once.Do(func() { close(checking); <-release })
	}
	f.gate.open()
	testapplication.Receive(f.t, checking, testapplication.AwaitDeadline, "absent after the first fetch")
	return id, release
}

func TestAnOriginChangedWhileAnAbsentCommitIsDecidedIsFetchedFirst(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	moved := newCodeHost(t)
	commit := moved.commit("new", "test")
	id, release := fixture.heldAfterTheFirstFetch(steps, commit)
	_, err := fixture.application.Pool.Exec(t.Context(),
		"UPDATE projects SET origin_url = $2, origin_generation = origin_generation + 1, origin_url_generation = origin_url_generation + 1 WHERE id = $1",
		fixture.project, moved.server.URL+"/.git")
	require.NoError(t, err)
	fixture.application.Execution.Origins.CompareOnResync(t.Context()) // the service saw the change
	close(release)

	require.Equal(t, moved.git("rev-parse", "HEAD^{tree}"), fixture.decided(id).Tree, fixture.run(id).Summary)
}

// A run that ended unseen, while the change feed was disconnected, drops its wait at the resync:
// its retries would go on forever where every fetch fails alike.
func TestAResyncDropsTheWaitOfARunThatEndedUnseen(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	// No change of the run is ever told and no intake of it looks for a commit, so nothing but the
	// resynchronisation can drop the wait it is given here.
	_, err := fixture.application.Pool.Exec(t.Context(), "ALTER TABLE runs DISABLE TRIGGER livewire_notify")
	require.NoError(t, err)
	admin := fixture.application.Client(t, testapplication.AdminKey)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	_, err = admin.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: requested.ID}, nil)
	require.NoError(t, err)
	fixture.application.Execution.Origins.Register(fixture.project, requested.ID)
	_, waiting := fixture.application.Execution.Origins.Waits(requested.ID)
	require.True(t, waiting, "the end went unseen")

	fixture.application.Execution.Dispatcher.Resync()

	fixture.noWait(requested.ID)
}

// Whether a failed fetch climbs the ladder is decided when it is admitted: one a run asked for
// does not, though the run left while it ran.
func TestARetryOfARunCancelledWhileItRanClimbsNothing(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		RetryLadder: []time.Duration{time.Hour},
	}})
	origins := fixture.application.Execution.Origins
	idle := func(fetches int) {
		require.Eventually(t, func() bool { return fixture.fetches() == fetches && !origins.Running(fixture.project) },
			testapplication.AwaitDeadline, time.Millisecond, "%d fetches ended", fetches)
	}
	fixture.gate.refuse(http.StatusServiceUnavailable)
	origins.Request(fixture.project)
	idle(1)
	fixture.gate.hold()
	id := requestRefRun(t, fixture.application, unknownCommit())
	fixture.waits(id, 1)
	require.Eventually(t, func() bool { return origins.Running(fixture.project) }, testapplication.AwaitDeadline, time.Millisecond)
	_, err := fixture.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	fixture.noWait(id)
	fixture.gate.open()
	idle(2)

	require.True(t, origins.StaleSince(fixture.project, service.MirrorStepProtected).IsZero(), "the next rung is an hour away")
}

// A reason counts as told once the run's row was written; the row is written once for each reason.
func TestAReasonWhoseWriteFailedIsToldAtTheNextFetch(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		RetryLadder: []time.Duration{time.Hour},
	}})
	_, err := fixture.application.Pool.Exec(t.Context(), `CREATE SEQUENCE writes;
		CREATE FUNCTION count_writes() RETURNS TRIGGER LANGUAGE plpgsql AS $$
		BEGIN
			IF OLD.state = 'waiting' AND NEW.state = 'waiting' AND nextval('writes') = 1 THEN RAISE EXCEPTION 'transient'; END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER count_writes BEFORE UPDATE ON runs FOR EACH ROW EXECUTE FUNCTION count_writes();`)
	require.NoError(t, err)
	fixture.gate.refuse(http.StatusServiceUnavailable)
	id := requestRefRun(t, fixture.application, unknownCommit())
	fixture.waits(id, 2) // its write failed
	pushes, err := fixture.application.Client(t, testapplication.AdminKey).SubscribeRunsItem(t.Context(), apiclient.RunsItemParameters{ID: id})
	require.NoError(t, err)
	testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the snapshot")

	fixture.application.Execution.Origins.Request(fixture.project)

	fixture.waits(id, 3)
	fixture.application.Execution.Origins.Request(fixture.project)
	fixture.waits(id, 4)
	var writes int
	require.NoError(t, fixture.application.Pool.QueryRow(t.Context(), "SELECT last_value FROM writes").Scan(&writes))
	require.Equal(t, 2, writes, "one that failed, one that told")
}

// The interval between two fetches counts from their admission, after the disk's reservation.
func TestTheIntervalCountsFromAfterTheDisksReservation(t *testing.T) {
	t.Parallel()
	harness := newOriginHarnessWith(t, time.Hour, 2, func(*service.OriginServiceOptions) {})
	waitForLeading(t, harness)
	var reserved time.Time
	harness.service.SetRoomFree(func() (int64, error) {
		reserved = time.Now()
		return 0, nil
	})
	project := uuid.New()

	harness.service.Request(project)

	require.True(t, harness.service.LastStart(project).After(reserved), "admitted before the reservation ended")
}

// The objects and refs of a publication are readable before it returns: no commit is called
// absent while one is under way.
func TestACommitOfAPublicationUnderWayIsNotCalledAbsent(t *testing.T) {
	t.Parallel()
	steps := &awaiting{}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	origins := fixture.application.Execution.Origins
	commit := fixture.unpublished()
	id, release := fixture.heldAfterTheFirstFetch(steps, commit)
	published, resume := make(chan struct{}), make(chan struct{})
	var resumed, once sync.Once
	goOn := func() { resumed.Do(func() { close(resume) }) }
	defer goOn()
	origins.OnPublication(func() { once.Do(func() { close(published); <-resume }) }, nil)
	fixture.publish(commit)
	origins.Request(fixture.project)
	testapplication.Receive(t, published, testapplication.AwaitDeadline, "the refs moved")
	close(release)
	fixture.waits(id, 2) // not refused while the publication is under way
	goOn()

	fixture.taken(id, commit)
}

// A publication whose import failed leaves no mark: a later absence is decided.
func TestAFailedImportLeavesNoPublicationUnderWay(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	var failed atomic.Bool
	fixture.application.Execution.Origins.OnPublication(nil, func() error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("the import failed")
		}
		return nil
	})
	id := requestRefRun(t, fixture.application, unknownCommit())
	fixture.waits(id, 2)
	require.True(t, failed.Load())

	fixture.application.Execution.Origins.Request(fixture.project)

	fixture.refused(id, absent())
}

type pinning struct {
	service.Pins
	before func()
	missed func() // when set, after a commit was not found
}

func (p *pinning) Pin(ctx context.Context, project, run uuid.UUID, commit string) error {
	if p.before != nil {
		p.before()
	}
	err := p.Pins.Pin(ctx, project, run, commit)
	if err != nil && p.missed != nil {
		p.missed()
	}
	return err
}

func TestAProjectThatGainsAMirrorWhileItsCommitIsLookedForFetchesIt(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	_, err := fixture.application.Pool.Exec(t.Context(), "UPDATE projects SET origin_url = NULL, default_branch = NULL WHERE id = $1", fixture.project)
	require.NoError(t, err)
	looking, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fixture.application.Runs.WrapPins(func(pins service.Pins) service.Pins {
		return &pinning{Pins: pins, before: func() { once.Do(func() { close(looking); <-release }) }}
	})
	commit := fixture.host.git("rev-parse", "HEAD")
	id := requestRefRun(t, fixture.application, commit)
	testapplication.Receive(t, looking, testapplication.AwaitDeadline, "the look")
	_, err = fixture.application.Pool.Exec(t.Context(),
		"UPDATE projects SET origin_url = $2, default_branch = 'main', origin_generation = origin_generation + 1, origin_url_generation = origin_url_generation + 1 WHERE id = $1",
		fixture.project, fixture.host.server.URL+"/.git")
	require.NoError(t, err)
	close(release)

	fixture.taken(id, commit)
}

// A run cancelled before its wait was registered, whose commit is there: queueing it conflicts,
// and no wait stays.
func TestARunThatConflictsKeepsNoWait(t *testing.T) {
	t.Parallel()
	steps := &registering{awaiting: &awaiting{}, forgotten: make(chan uuid.UUID, 8)}
	fixture := newMirrored(t, testapplication.ExecutionOptions{Origin: &testapplication.OriginOptions{
		Wrap: func(origins service.CommitOrigins) service.CommitOrigins { steps.CommitOrigins = origins; return steps },
	}})
	origins := fixture.application.Execution.Origins
	commit := fixture.host.git("rev-parse", "HEAD")
	origins.Request(fixture.project)
	require.Eventually(t, func() bool { return fixture.fetches() == 1 && !origins.Running(fixture.project) },
		testapplication.AwaitDeadline, 10*time.Millisecond, "the mirror has the commit")
	registered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	steps.registering = func() { once.Do(func() { close(registered); <-release }) }
	id := requestRefRun(t, fixture.application, commit)
	testapplication.Receive(t, registered, testapplication.AwaitDeadline, "before the registration")
	_, err := fixture.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	require.Equal(t, id, testapplication.Receive(t, steps.forgotten, testapplication.AwaitDeadline, "the cancellation was dispatched"))
	close(release)

	fixture.intakeEnded(id)
	require.NotContains(t, origins.Waiting(), id)
}

// A mirror that goes away between the look and the refusal may have brought the commit with a
// last fetch: the repository is looked into again.
func TestACommitFetchedBeforeItsMirrorWentAwayIsTaken(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	origins, remote := fixture.application.Execution.Origins, fixture.application.Execution.Remote
	commit := fixture.host.git("rev-parse", "HEAD")
	missed, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fixture.application.Runs.WrapPins(func(pins service.Pins) service.Pins {
		return &pinning{Pins: pins, missed: func() { once.Do(func() { close(missed); <-release }) }}
	})
	id := requestRefRun(t, fixture.application, commit)
	testapplication.Receive(t, missed, testapplication.AwaitDeadline, "the look missed it")
	origins.Request(fixture.project)
	require.Eventually(t, func() bool { return fixture.fetches() == 1 && !origins.Running(fixture.project) },
		testapplication.AwaitDeadline, 10*time.Millisecond, "the mirror has the commit")
	_, err := fixture.application.Pool.Exec(t.Context(),
		"UPDATE projects SET origin_url = NULL, default_branch = NULL, origin_generation = origin_generation + 1, origin_url_generation = origin_url_generation + 1 WHERE id = $1",
		fixture.project)
	require.NoError(t, err)
	origins.CompareOnResync(t.Context())
	tree, err := remote.TreeOf(t.Context(), fixture.project, commit)
	require.NoError(t, err)
	close(release)

	require.Equal(t, tree, fixture.decided(id).Tree, fixture.run(id).Summary)
}

// A mirror that changes during one look after the other does not keep an intake spinning: after
// the second change it is taken again with its backoff.
func TestAMirrorThatFlipsTwiceIsLookedIntoAgainWithBackoff(t *testing.T) {
	t.Parallel()
	fixture := newMirrored(t, testapplication.ExecutionOptions{})
	change := func(statement string) {
		_, err := fixture.application.Pool.Exec(testapplication.Bounded(t), statement+", origin_generation = origin_generation + 1, origin_url_generation = origin_url_generation + 1")
		assert.NoError(t, err)
	}
	var misses atomic.Int32
	fixture.application.Runs.WrapPins(func(pins service.Pins) service.Pins {
		return &pinning{Pins: pins, missed: func() {
			switch misses.Add(1) {
			case 1:
				change("UPDATE projects SET origin_url = NULL, default_branch = NULL")
			case 2:
				change("UPDATE projects SET origin_url = '" + fixture.host.server.URL + "/.git', default_branch = 'main'")
			}
		}}
	})

	id := requestRefRun(t, fixture.application, unknownCommit())

	fixture.refused(id, absent())
	require.Eventually(t, func() bool {
		for _, event := range fixture.application.Events.Matching("name", "run.intake") {
			run, found := event["run"].(map[string]any)
			if found && run["id"] == id.String() && run["intake_attempts"] != nil {
				return true
			}
		}
		return false
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the intake was taken again after a pause")
}
