package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/units"
)

// moduleTree is a tree of one module example.com/shop with a package at its root and one in a;
// extra names one more directory with a package, empty leaves only go.mod.
type moduleTree struct {
	extra string
	empty bool
}

func (moduleTree) Root() string { return "root" }

func (m moduleTree) Entries(_ context.Context, visit func(units.Entry) error) error {
	entries := []units.Entry{
		{Path: "go.mod", Mode: units.ModeFile, ID: strings.Repeat("1", 40)},
		{Path: "main.go", Mode: units.ModeFile, ID: strings.Repeat("2", 40)},
		{Path: "a", Mode: units.ModeDirectory, ID: strings.Repeat("3", 40)},
		{Path: "a/a.go", Mode: units.ModeFile, ID: strings.Repeat("4", 40)},
	}
	if m.empty {
		entries = entries[:1]
	}
	if m.extra != "" {
		entries = append(entries,
			units.Entry{Path: m.extra, Mode: units.ModeDirectory, ID: strings.Repeat("5", 40)},
			units.Entry{Path: m.extra + "/x.go", Mode: units.ModeFile, ID: strings.Repeat("6", 40)})
	}
	for _, entry := range entries {
		if err := visit(entry); err != nil {
			return err
		}
	}
	return nil
}

func (moduleTree) Blobs(_ context.Context, ids []string, _ int, visit func(string, []byte, bool) error) error {
	for _, id := range ids {
		if err := visit(id, []byte("module example.com/shop\n"), true); err != nil {
			return err
		}
	}
	return nil
}

// builtRun is a units run whose build left two units, with what a test drives it by.
type builtRun struct {
	t           *testing.T
	application *testapplication.Application
	runs        *repository.RunRepository
	units       *repository.RunUnitRepository
	planner     *service.UnitPlanner
	id          uuid.UUID
	project     uuid.UUID
	agent       uuid.UUID
	session     uuid.UUID
	commit      string
	handed      []model.Assignment
}

// treePlanner is the planning over the application's record, of runs whose checkout is tree.
func treePlanner(
	t *testing.T, application *testapplication.Application, tree moduleTree,
) (*repository.RunRepository, *repository.RunUnitRepository, *service.UnitPlanner) {
	t.Helper()
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	stored, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	planner, err := service.NewUnitPlanner(&service.UnitPlannerOptions{
		RunRepository: runs, RunUnitRepository: stored, Layouts: units.NewLayouts(1),
		Trees: func(uuid.UUID, string) units.Tree { return tree },
	})
	require.NoError(t, err)
	return runs, stored, planner
}

// newQueuedRun is a units run of tree, queued as the planning queues one.
func newQueuedRun(t *testing.T, tree moduleTree) *builtRun {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	runs, stored, planner := treePlanner(t, application, tree)
	fixture := &builtRun{t: t, application: application, runs: runs, units: stored, planner: planner, session: uuid.New()}
	fixture.agent, _ = application.IssueAgentKey(t, "agent-1")
	fixture.project, fixture.commit = project(t, application)
	commit := fixture.commit
	fixture.id = requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", fixture.id, unitsDeclaration)
	require.NoError(t, err)

	require.NoError(t, runs.InOneTransaction(t.Context(), "queueRun", func(ctx context.Context) error { return planner.RunQueued(ctx, *fixture.run()) }))
	return fixture
}

// twoBinaries are the results of a build of moduleTree's two packages, each with a test binary.
func twoBinaries(t *testing.T) []byte {
	t.Helper()
	first, second := 0, 1
	report, err := json.Marshal([]units.ReportEntry{
		{Directory: ".", ImportPath: "example.com/shop", State: units.StateCompiled, Tests: true, Binary: &first},
		{Directory: "a", ImportPath: "example.com/shop/a", State: units.StateCompiled, Tests: true, Binary: &second},
	})
	require.NoError(t, err)
	results, err := units.EncodeBuildResults(units.BuildResults{
		Report: report, Logs: []units.CompileLog{}, Binaries: []units.BuiltBinary{
			{Index: 0, SHA256: strings.Repeat("a", 64), Bytes: 1}, {Index: 1, SHA256: strings.Repeat("b", 64), Bytes: 1},
		},
	})
	require.NoError(t, err)
	return results
}

// newBuiltRun is a queued run whose build left two units.
func newBuiltRun(t *testing.T) *builtRun {
	t.Helper()
	fixture := newQueuedRun(t, moduleTree{})
	planner, runs, commit := fixture.planner, fixture.runs, fixture.commit
	build, err := planner.BuildOf(t.Context(), *fixture.run())
	require.NoError(t, err)
	require.Equal(t, []string{".", "a"}, build.Plan.Candidates)
	payload, err := json.Marshal(build)
	require.NoError(t, err)
	running, err := runs.Move(t.Context(), fixture.id, "assignRun", func(current model.Run) (model.Run, error) {
		return current.BuildAssigned(model.Take{Agent: fixture.agent, Session: fixture.session, Taken: time.Now(), WorkspaceCommit: commit}, payload)
	})
	require.NoError(t, err)
	results := twoBinaries(t)
	fixture.finish(running.Assignment.ID, results)
	return fixture
}

func (fixture *builtRun) run() *model.Run {
	fixture.t.Helper()
	run, err := fixture.runs.ByID(fixture.t.Context(), fixture.id)
	require.NoError(fixture.t, err)
	return run
}

// passed are the results of a unit whose tests passed, none for a build's finish.
func passed(t *testing.T) []byte {
	t.Helper()
	results, err := units.EncodeUnitRunResults(units.UnitRunResults{
		Evidence: units.Evidence{Outcome: units.OutcomeGreen}, Notice: units.NotCachedNotice,
	})
	require.NoError(t, err)
	return results
}

// finish ends an assignment green as its agent reports it.
func (fixture *builtRun) finish(assignment uuid.UUID, results []byte) {
	fixture.t.Helper()
	exit := 0
	_, err := fixture.runs.MoveAssignment(fixture.t.Context(), assignment, "finishAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(model.AgentVerdict{Agent: current.Agent, Fence: current.Fence, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit}})
	}, func(ctx context.Context, ended model.Assignment) error {
		return fixture.planner.Decided(ctx, ended, results)
	})
	require.NoError(fixture.t, err)
}

// fail ends an assignment red as its agent reports it.
func (fixture *builtRun) fail(assignment uuid.UUID) {
	fixture.t.Helper()
	exit := 1
	_, err := fixture.runs.MoveAssignment(fixture.t.Context(), assignment, "finishAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(model.AgentVerdict{Agent: current.Agent, Fence: current.Fence, Outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: &exit}})
	}, func(ctx context.Context, ended model.Assignment) error {
		return fixture.planner.Decided(ctx, ended, nil)
	})
	require.NoError(fixture.t, err)
}

// lose gives an assignment up as its agent is lost.
func (fixture *builtRun) lose(assignment uuid.UUID) {
	fixture.t.Helper()
	fixture.giveUp(assignment, model.SummaryLostAgent)
}

// giveUp ends an assignment as the dispatch gives it up, for the reason summary names.
func (fixture *builtRun) giveUp(assignment uuid.UUID, summary string) {
	fixture.t.Helper()
	_, err := fixture.runs.MoveAssignment(fixture.t.Context(), assignment, "giveUpAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.GivenUpOn(model.GiveUp{Agent: current.Agent, Fence: current.Fence, Summary: summary})
	}, func(ctx context.Context, ended model.Assignment) error {
		return fixture.planner.Decided(ctx, ended, nil)
	})
	require.NoError(fixture.t, err)
}

// may is the run as one the asking agent may take units of.
func (fixture *builtRun) may() map[uuid.UUID]bool { return map[uuid.UUID]bool{fixture.id: true} }

// quota gives the run's project free slots.
func (fixture *builtRun) quota(free int) map[uuid.UUID]int {
	return map[uuid.UUID]int{fixture.run().ProjectID: free}
}

// next asks for up to free units, written as the dispatch writes them, and answers them.
func (fixture *builtRun) next(free int) []model.Assignment {
	fixture.t.Helper()
	before := len(fixture.handed)
	require.NoError(fixture.t, fixture.planner.Next(fixture.t.Context(), fixture.agent, fixture.may(), fixture.quota(free), func(ctx context.Context, next service.NewAssignment) (model.Assignment, error) {
		payload, err := json.Marshal(next.Payload)
		if err != nil {
			return model.Assignment{}, err
		}
		var written *model.Assignment
		if next.Retake == uuid.Nil {
			written, err = fixture.runs.CreateAssignment(ctx, model.Assignment{
				ID: uuid.New(), Run: next.Run, Kind: model.AssignmentKindUnit, Unit: next.Unit, Attempt: next.Attempt,
				Agent: fixture.agent, Session: fixture.session, Fence: 1, State: model.AssignmentStateAssigned, Payload: payload,
			})
		} else {
			written, err = fixture.runs.MoveAssignment(ctx, next.Retake, "takeAssignmentAgain", func(current model.Assignment) (model.Assignment, error) {
				return current.TakenAgain(fixture.agent, fixture.session, payload)
			}, nil)
		}
		if err != nil {
			return model.Assignment{}, err
		}
		fixture.handed = append(fixture.handed, *written)
		return *written, nil
	}))
	return fixture.handed[before:]
}

// A units run goes from its build to its verdict: the build's report makes a row per package, the
// waiting ones are handed out as assignments, and the run ends with the last one's end.
func TestThePlannerTakesARunFromItsBuildToItsVerdict(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)

	first := fixture.next(1)
	require.Len(t, first, 1)
	second := fixture.next(4)
	require.Len(t, second, 1)
	require.Empty(t, fixture.next(4), "each unit once")

	fixture.finish(first[0].ID, passed(t))
	require.Equal(t, model.RunStateRunning, fixture.run().State)
	fixture.finish(second[0].ID, passed(t))

	ended := fixture.run()
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Equal(t, model.VerdictGreen, ended.Verdict)
	require.Equal(t, "2 units green", ended.Summary)
}

// A unit whose agent was lost waits again twice and keeps its assignment, taken again under a
// higher fence; the third loss decides it errored, and the run with it.
func TestThePlannerQueuesALostUnitAgainTwice(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	handed := fixture.next(2)
	require.Len(t, handed, 2)
	lost, other := handed[0], handed[1]

	for fence := int64(2); fence <= 3; fence++ {
		fixture.lose(lost.ID)
		again := fixture.next(2)
		require.Len(t, again, 1)
		require.Equal(t, lost.ID, again[0].ID)
		require.Equal(t, fence, again[0].Fence)
		require.Equal(t, model.AssignmentStateAssigned, again[0].State)
		require.Empty(t, again[0].Outcome.Verdict)
	}
	fixture.lose(lost.ID)
	require.Empty(t, fixture.next(2))
	fixture.finish(other.ID, passed(t))

	require.Equal(t, model.VerdictErrored, fixture.run().Verdict)
}

// A unit given up because its agent no longer takes the project is not queued again as a lost
// one is (B158): it is errored, and the run with it once the other units ended.
func TestAUnitRefusedForItsProjectEndsTheRunErrored(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	handed := fixture.next(2)
	require.Len(t, handed, 2)

	fixture.giveUp(handed[0].ID, model.SummaryForeignProject("builder"))
	require.Empty(t, fixture.next(2), "it does not wait again")
	fixture.finish(handed[1].ID, passed(t))

	ended := fixture.run()
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, "1 unit errored, 1 green", ended.Summary)
}

// A cancel takes the waiting units with the run at once, and a held one as it is given up.
func TestThePlannerCancelsAWaitingAndAHeldUnit(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	held := fixture.next(1)
	require.Len(t, held, 1)

	require.NoError(t, fixture.runs.InOneTransaction(t.Context(), "cancelRun", func(ctx context.Context) error {
		cancelled, err := fixture.runs.Move(ctx, fixture.id, "cancelRun", func(current model.Run) (model.Run, error) { return current.Aborted("no longer wanted") })
		if err != nil {
			return err
		}
		return fixture.planner.RunCancelled(ctx, *cancelled)
	}))
	fixture.lose(held[0].ID)

	attempts, err := fixture.units.OfRun(t.Context(), fixture.id)
	require.NoError(t, err)
	require.Len(t, attempts, 2)
	for _, attempt := range attempts {
		require.Equal(t, model.UnitCancelled, attempt.State)
	}
	require.Empty(t, fixture.next(4))
}

// No unit is handed out while its run is being cancelled: the hand-out waits for the cancel and
// then finds the run ended, so neither deadlocks the other (B143).
func TestNoUnitIsHandedOutDuringACancel(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	require.Len(t, fixture.next(1), 1)
	handed := make(chan error, 1)
	written := 0
	outside, errEarly := t.Context(), errors.New("too early")
	quota, may := fixture.quota(1), fixture.may()

	_, err := fixture.runs.MoveEndingUnits(t.Context(), fixture.id, "cancelRun",
		func(current model.Run) (model.Run, error) { return current.Aborted("no longer wanted") },
		func(ctx context.Context, cancelled model.Run) error {
			go func() {
				handed <- fixture.planner.Next(outside, // not ctx: that carries the cancel's transaction
					fixture.agent, may, quota, func(context.Context, service.NewAssignment) (model.Assignment, error) {
						written++
						return model.Assignment{}, errors.New("a unit of a cancelled run")
					})
			}()
			awaitLockWaiter(t, connect(t, fixture.application.Pool.Config().ConnString()))
			select {
			case err := <-handed:
				return fmt.Errorf("the hand-out did not wait for the cancel: %w", errors.Join(err, errEarly))
			default:
			}
			if err := fixture.planner.RunCancelled(ctx, cancelled); err != nil {
				return err
			}
			return fixture.runs.GiveUpUnits(ctx, cancelled.ID, "the run was cancelled", func(ctx context.Context, ended model.Assignment) error {
				return fixture.planner.Decided(ctx, ended, nil)
			})
		})

	require.NoError(t, err)
	require.NoError(t, <-handed)
	require.Zero(t, written)
}

// The first red unit is recorded at once and only once, while the others still run (B124).
func TestTheFirstRedUnitIsRecordedWhileTheRunGoesOn(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	handed := fixture.next(2)
	require.Len(t, handed, 2)

	fixture.fail(handed[1].ID)
	first, recorded, err := fixture.runs.FirstFailure(t.Context(), fixture.id)
	require.NoError(t, err)
	require.True(t, recorded)
	require.Equal(t, handed[1].Unit, first.Unit)
	require.Equal(t, model.RunStateRunning, fixture.run().State)

	fixture.fail(handed[0].ID)
	kept, _, err := fixture.runs.FirstFailure(t.Context(), fixture.id)
	require.NoError(t, err)
	require.Equal(t, first, kept)
	require.Equal(t, model.VerdictRed, fixture.run().Verdict)
}

// The build is of the plan checked at the queue: another plan ends the run without one.
func TestARunWhosePlanChangedSinceItsQueueIsNotBuilt(t *testing.T) {
	t.Parallel()
	fixture := newQueuedRun(t, moduleTree{})
	queued := *fixture.run()
	queued.Recipe.Units.Tags = []string{"other"}

	_, err := fixture.planner.BuildOf(t.Context(), queued)

	require.ErrorIs(t, err, service.ErrRunEnded)
	require.Equal(t, model.SummaryPlanChanged, fixture.run().Summary)
}

// A pattern that names no package ends the run red at its queue; a package no plan can name is
// decided red beside the ones that are built.
func TestTheQueueJudgesPatternsAndNames(t *testing.T) {
	t.Parallel()
	odd := newQueuedRun(t, moduleTree{extra: `q"uoted`})
	attempts, err := odd.units.OfRun(t.Context(), odd.id)
	require.NoError(t, err)
	require.Len(t, attempts, 1)
	require.Equal(t, model.UnitInvalidName, attempts[0].Decision.Notice)
	require.Equal(t, model.RunStateQueued, odd.run().State)
	build, err := odd.planner.BuildOf(t.Context(), *odd.run())
	require.NoError(t, err)
	require.Equal(t, []string{".", "a"}, build.Plan.Candidates)

	empty := newQueuedRun(t, moduleTree{empty: true})
	require.Equal(t, model.RunStateFinished, empty.run().State)
	require.Equal(t, model.VerdictRed, empty.run().Verdict)
}

// A build that ran into the recipe's timeout ends its run red, timed out, as a command does (B63,
// B120).
func TestABuildOverItsTimeLimitEndsTheRunRed(t *testing.T) {
	t.Parallel()
	fixture := newQueuedRun(t, moduleTree{})
	build, err := fixture.planner.BuildOf(t.Context(), *fixture.run())
	require.NoError(t, err)
	payload, err := json.Marshal(build)
	require.NoError(t, err)
	running, err := fixture.runs.Move(t.Context(), fixture.id, "assignRun", func(current model.Run) (model.Run, error) {
		return current.BuildAssigned(model.Take{Agent: fixture.agent, Session: fixture.session, Taken: time.Now(), WorkspaceCommit: fixture.commit}, payload)
	})
	require.NoError(t, err)

	_, err = fixture.runs.MoveAssignment(t.Context(), running.Assignment.ID, "finishAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(model.AgentVerdict{Agent: current.Agent, Fence: current.Fence, Outcome: model.TimedOut(time.Minute)})
	}, func(ctx context.Context, ended model.Assignment) error {
		return fixture.planner.Decided(ctx, ended, nil)
	})
	require.NoError(t, err)

	run := fixture.run()
	require.Equal(t, model.VerdictRed, run.Verdict)
	require.True(t, run.TimedOut)
	require.Equal(t, "timed out after 60 s", run.Summary)
}

// A build is read only under the plan it was sent with: another one ends the run errored (B120).
func TestABuildReadUnderAnotherPlanEndsTheRun(t *testing.T) {
	t.Parallel()
	fixture := newQueuedRun(t, moduleTree{})
	build, err := fixture.planner.BuildOf(t.Context(), *fixture.run())
	require.NoError(t, err)
	payload, err := json.Marshal(build)
	require.NoError(t, err)
	running, err := fixture.runs.Move(t.Context(), fixture.id, "assignRun", func(current model.Run) (model.Run, error) {
		return current.BuildAssigned(model.Take{Agent: fixture.agent, Session: fixture.session, Taken: time.Now(), WorkspaceCommit: fixture.commit}, payload)
	})
	require.NoError(t, err)
	_, err = fixture.application.Pool.Exec(t.Context(), `UPDATE runs SET plan_sha256 = '\x00' WHERE id = $1`, fixture.id)
	require.NoError(t, err)
	results, err := units.EncodeBuildResults(units.BuildResults{Report: json.RawMessage("[]"), Binaries: []units.BuiltBinary{}, Logs: []units.CompileLog{}})
	require.NoError(t, err)

	fixture.finish(running.Assignment.ID, results)

	run := fixture.run()
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Equal(t, model.SummaryPlanChanged, run.Summary)
}

// A run no agent came for is ended "no agent" if units of it wait and the record holds none
// assigned; else it stays as it is (B143).
func TestARunNoAgentCameForEndsOnlyWithUnitsWaiting(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	require.Len(t, fixture.next(2), 2)

	require.NoError(t, fixture.planner.Unserved(t.Context(), fixture.id, func(model.Run) (string, bool) { return model.SummaryNoAgent, true }))
	require.Equal(t, model.RunStateRunning, fixture.run().State, "nothing waits")

	fixture.lose(fixture.handed[0].ID)
	require.NoError(t, fixture.planner.Unserved(t.Context(), fixture.id, func(model.Run) (string, bool) { return model.SummaryNoAgent, true }))
	require.Equal(t, model.RunStateRunning, fixture.run().State, "another unit is held")

	fixture.lose(fixture.handed[1].ID)
	require.NoError(t, fixture.planner.Unserved(t.Context(), fixture.id, func(read model.Run) (string, bool) {
		return model.SummaryNoAgent, assert.Equal(t, fixture.id, read.ID, "the run as the transaction read it")
	}))

	ended := fixture.run()
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryNoAgent, ended.Summary)
	require.Empty(t, fixture.next(2), "its waiting units are cancelled")
}

// Codex delta 2, probe 8: a project whose free slots are used up has none of its runs locked, so
// another transaction that holds one stops no other project's hand-out.
func TestARunOfAProjectWithoutAFreeSlotIsNotLocked(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	run := fixture.run()
	holder, err := fixture.application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = holder.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run.ID)
	require.NoError(t, err)
	bounded, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err = fixture.planner.Next(bounded, fixture.agent, map[uuid.UUID]bool{run.ID: true}, map[uuid.UUID]int{run.ProjectID: 0, uuid.New(): 1},
		func(context.Context, service.NewAssignment) (model.Assignment, error) {
			return model.Assignment{}, errors.New("nothing to hold")
		})

	require.NoError(t, err)
}

// copyRun writes a second running units run like the fixture's, queued later, with the same
// waiting units.
func (fixture *builtRun) copyRun(after time.Duration) uuid.UUID {
	fixture.t.Helper()
	id := uuid.Must(uuid.NewV7())
	_, err := fixture.application.Pool.Exec(fixture.t.Context(), `
		INSERT INTO runs SELECT (jsonb_populate_record(run, jsonb_build_object(
			'id', $2::uuid, 'push_token_hash', NULL, 'request_id', NULL, 'queued_at', run.queued_at + $3::interval))).*
		FROM runs AS run WHERE run.id = $1`, fixture.id, id, after)
	require.NoError(fixture.t, err)
	_, err = fixture.application.Pool.Exec(fixture.t.Context(), `
		INSERT INTO run_units SELECT (jsonb_populate_record(original, jsonb_build_object('run_id', $2::uuid))).*
		FROM run_units AS original WHERE original.run_id = $1`, fixture.id, id)
	require.NoError(fixture.t, err)
	return id
}

// A hand-out locks no more runs than it has slots, however many wait (B139).
func TestAHandOutLocksNoMoreRunsThanSlots(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	second, third := fixture.copyRun(time.Second), fixture.copyRun(2*time.Second)
	lock := func(run uuid.UUID) error {
		var found uuid.UUID
		return fixture.application.Pool.QueryRow(t.Context(), "SELECT id FROM runs WHERE id = $1 FOR NO KEY UPDATE NOWAIT", run).Scan(&found)
	}
	may := map[uuid.UUID]bool{fixture.id: true, second: true, third: true}
	asked := false

	require.NoError(t, fixture.planner.Next(t.Context(), fixture.agent, may, fixture.quota(2), func(context.Context, service.NewAssignment) (model.Assignment, error) {
		if !asked {
			asked = true
			assert.Error(t, lock(fixture.id))
			assert.Error(t, lock(second))
			assert.NoError(t, lock(third))
		}
		return model.Assignment{}, service.ErrAgentUnfit
	}))

	require.True(t, asked)
}

// A run that ends between the choice of the runs and their lock gets nothing.
func TestARunCancelledBeforeItsLockGetsNoUnit(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	cancelling, err := fixture.application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = cancelling.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = cancelling.Exec(t.Context(), "UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1", fixture.id)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- fixture.planner.Next(context.WithoutCancel(t.Context()), fixture.agent, map[uuid.UUID]bool{fixture.id: true}, map[uuid.UUID]int{fixture.project: 2},
			func(context.Context, service.NewAssignment) (model.Assignment, error) {
				return model.Assignment{}, errors.New("no unit of a cancelled run")
			})
	}()
	require.Eventually(t, func() bool {
		var blocked bool
		err := fixture.application.Pool.QueryRow(t.Context(),
			"SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')").Scan(&blocked)
		return err == nil && blocked
	}, 20*time.Second, 10*time.Millisecond, "the hand-out waits for the run's row")
	require.NoError(t, cancelling.Commit(t.Context()))

	require.NoError(t, <-done)
}

// A place an agent gives back unused reaches the agent the project's maximum turned away, with the
// planner's own answers: the giving agent can still take what it was made for.
func TestAReturnedPlaceReachesTheAgentTheMaximumTurnedAway(t *testing.T) {
	t.Parallel()
	fixture := newBuiltRun(t)
	exec := func(statement string, arguments ...any) {
		t.Helper()
		_, err := fixture.application.Pool.Exec(t.Context(), statement, arguments...)
		require.NoError(t, err)
	}
	exec("DELETE FROM run_units WHERE run_id = $1 AND unit = 'example.com/shop/a'", fixture.id)
	other := fixture.copyRun(time.Second)
	exec(`INSERT INTO assignments SELECT (jsonb_populate_record(original, jsonb_build_object('id', uuidv7(), 'run_id', $2::uuid))).*
		FROM assignments original WHERE run_id = $1 AND kind = 'build'`, fixture.id, other)
	exec("UPDATE runs SET image_digest = $2 WHERE id = $1", fixture.id, "sha256:"+strings.Repeat("a", 64))
	exec("UPDATE runs SET image_digest = $2 WHERE id = $1", other, "sha256:"+strings.Repeat("b", 64))
	second, err := fixture.runs.ByID(t.Context(), other)
	require.NoError(t, err)
	keys := [3]uuid.UUID{fixture.agent}
	keys[1], _ = fixture.application.IssueAgentKey(t, "agent-2")
	keys[2], _ = fixture.application.IssueAgentKey(t, "agent-3")

	service.AssertAReturnedPlaceReachesTheTurnedAway(t, service.ReturnedPlace{
		Planner: fixture.planner, First: *fixture.run(), Second: *second, Keys: keys, Create: fixture.runs.CreateAssignment,
		Assigned: func() int {
			var assigned int
			require.NoError(t, fixture.application.Pool.QueryRow(t.Context(),
				"SELECT count(*) FROM run_units WHERE run_id IN ($1, $2) AND state = 'assigned'", fixture.id, other).Scan(&assigned))
			return assigned
		},
	})
}
