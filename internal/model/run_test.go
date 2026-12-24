package model_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

const (
	commitHash  = "0123456789abcdef0123456789abcdef01234567"
	treeHash    = "89abcdef0123456789abcdef0123456789abcdef"
	imageDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	policy      = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

func TestRunStateCanBecome(t *testing.T) {
	t.Parallel()
	legal := map[model.RunState][]model.RunState{
		model.RunStateWaiting: {model.RunStateQueued, model.RunStateFinished, model.RunStateCancelled},
		model.RunStateQueued:  {model.RunStateRunning, model.RunStateFinished, model.RunStateCancelled},
		model.RunStateRunning: {model.RunStateQueued, model.RunStateFinished, model.RunStateCancelled},
	}
	for _, current := range model.RunStates() {
		for _, next := range model.RunStates() {
			want := slices.Contains(legal[current], next)
			require.Equal(t, want, current.CanBecome(next), "%s to %s", current, next)
		}
	}
}

func TestRunMoves(t *testing.T) {
	t.Parallel()
	requester := model.Caller{KeyID: uuid.New(), Role: model.RoleMember}
	waiting := model.Run{ID: uuid.New(), State: model.RunStateWaiting, RequestedBy: requester.KeyID}

	queued, err := waiting.Queued(model.Snapshot{Commit: commitHash, Tree: treeHash})
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.Equal(t, commitHash, queued.Commit)
	require.Equal(t, treeHash, queued.Tree)
	require.Equal(t, model.RunStateWaiting, waiting.State, "the run moved is a copy")
	again, err := queued.Queued(model.Snapshot{Commit: commitHash, Tree: treeHash})
	require.NoError(t, err, "queueing the same snapshot again is idempotent (B66)")
	require.Equal(t, queued, again)
	_, err = queued.Queued(model.Snapshot{Commit: treeHash, Tree: treeHash})
	require.ErrorIs(t, err, model.ErrConflict, "another snapshot is a conflict")

	_, err = queued.Started(model.Start{ImageDigest: "latest", Tree: treeHash, WorkspaceCommit: commitHash, ExecutionPolicy: policy})
	require.ErrorIs(t, err, model.ErrInvalid)
	running, err := queued.Started(started())
	require.NoError(t, err)
	require.Equal(t, imageDigest, running.ImageDigest)
	_, err = running.Queued(model.Snapshot{Commit: treeHash, Tree: treeHash})
	require.ErrorIs(t, err, model.ErrConflict, "a running run is not queued anew: only MoveOff does that")
	_, err = queued.Finished(model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1)})
	require.ErrorIs(t, err, model.ErrConflict, "a queued run never ran: only errored")
	errored, err := queued.Finished(model.Outcome{Verdict: model.VerdictErrored, Summary: "the commit is not in the project's repository"})
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, errored.State)
	finished, err := running.Finished(model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "1 test failed"})
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, finished.State)
	require.Equal(t, model.VerdictRed, finished.Verdict)
	require.Equal(t, 1, *finished.ExitCode)
	require.Equal(t, "1 test failed", finished.Summary)

	_, err = finished.Cancelled(requester)
	require.ErrorIs(t, err, model.ErrConflict, "a finished run moves no more")
	_, err = waiting.Started(started())
	require.ErrorIs(t, err, model.ErrConflict, "a waiting run waits for its push first")
	_, err = waiting.Finished(model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1)})
	require.ErrorIs(t, err, model.ErrConflict, "a waiting run never ran: only errored")
	refused, err := waiting.Finished(model.Outcome{Verdict: model.VerdictErrored, Summary: "the commit is not in the project's repository"})
	require.NoError(t, err, "the intake refuses a run with ref whose commit is missing (B92)")
	require.Equal(t, model.RunStateFinished, refused.State)
	aborted, err := waiting.Aborted("no push received")
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, aborted.State)
	require.Nil(t, aborted.CancelledBy)
	require.Empty(t, aborted.Verdict, "cancelled has no verdict (B62)")
	_, err = waiting.Aborted("")
	require.ErrorIs(t, err, model.ErrInvalid)
	_, err = finished.Aborted("no push received")
	require.ErrorIs(t, err, model.ErrConflict)
	_, err = waiting.Queued(model.Snapshot{Commit: "main", Tree: treeHash})
	require.ErrorIs(t, err, model.ErrInvalid)
}

func TestRunCancelled(t *testing.T) {
	t.Parallel()
	requester := model.Caller{KeyID: uuid.New(), Role: model.RoleMember}
	other := model.Caller{KeyID: uuid.New(), Role: model.RoleMember}
	admin := model.Caller{KeyID: uuid.New(), Role: model.RoleAdmin}
	run := model.Run{ID: uuid.New(), State: model.RunStateRunning, RequestedBy: requester.KeyID}

	testCases := []struct {
		name      string
		caller    model.Caller
		wantError error
	}{
		{name: "its requester cancels it", caller: requester},
		{name: "an admin cancels it", caller: admin},
		{name: "another member may not", caller: other, wantError: model.ErrPermissionDenied},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			cancelled, err := run.Cancelled(testCase.caller)
			require.ErrorIs(t, err, testCase.wantError)
			require.Equal(t, testCase.wantError == nil, model.CanCancel(run, testCase.caller))
			if testCase.wantError == nil {
				require.Equal(t, model.RunStateCancelled, cancelled.State)
				require.Equal(t, testCase.caller.KeyID, *cancelled.CancelledBy)
			}
		})
	}
}

func TestOutcomeRules(t *testing.T) {
	t.Parallel()
	running := model.Run{ID: uuid.New(), State: model.RunStateRunning}
	testCases := []struct {
		name    string
		outcome model.Outcome
		valid   bool
	}{
		{name: "green exited 0", outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, valid: true},
		{name: "green without exit code", outcome: model.Outcome{Verdict: model.VerdictGreen}},
		{name: "green exited 1", outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(1)}},
		{name: "red exited 2", outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(2)}, valid: true},
		{name: "red exited 0", outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(0)}},
		{name: "red by its timeout", outcome: model.TimedOut(90 * time.Second), valid: true},
		{name: "errored without exit code", outcome: model.Outcome{Verdict: model.VerdictErrored, Summary: "image not found"}, valid: true},
		{name: "unknown verdict", outcome: model.Outcome{Verdict: "maybe"}},
		{name: "two lines", outcome: model.Outcome{Verdict: model.VerdictErrored, Summary: "a\nb"}},
		{name: "too long", outcome: model.Outcome{Verdict: model.VerdictErrored, Summary: strings.Repeat("x", 501)}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			_, err := running.Finished(testCase.outcome)
			if testCase.valid {
				require.NoError(t, err)
				return
			}
			var validation *model.ValidationError
			require.ErrorAs(t, err, &validation)
			require.ErrorIs(t, err, model.ErrInvalid)
			require.NotEmpty(t, validation.Error())
		})
	}
}

// Only a red run can be one its timeout ended (B132).
func TestOnlyARedRunTimedOut(t *testing.T) {
	t.Parallel()
	for _, verdict := range []model.Verdict{model.VerdictGreen, model.VerdictErrored} {
		_, err := model.Run{State: model.RunStateRunning}.Finished(model.Outcome{Verdict: verdict, ExitCode: new(0), TimedOut: true})
		require.ErrorIs(t, err, model.ErrInvalid, verdict)
	}
}

func TestTimedOut(t *testing.T) {
	t.Parallel()
	require.Equal(t, model.Outcome{Verdict: model.VerdictRed, TimedOut: true, Summary: "timed out after 90 s"}, model.TimedOut(90*time.Second))
}

func TestSummaryLine(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name string
		text string
		want string
	}{
		{name: "keeps one line", text: "ok", want: "ok"},
		{name: "keeps the first line", text: "first\r\nsecond", want: "first"},
		{name: "cuts at 500 bytes", text: strings.Repeat("a", 600), want: strings.Repeat("a", 500)},
		{name: "never splits a character", text: strings.Repeat("a", 499) + "ü", want: strings.Repeat("a", 499)},
		{name: "replaces invalid UTF-8", text: "a\xffb", want: "a�b"},
		{name: "drops NUL", text: "a\x00b", want: "ab"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, testCase.want, model.SummaryLine(testCase.text))
		})
	}
}

func TestNewRun(t *testing.T) {
	t.Parallel()
	waiting := model.NewRun{Project: "builder", Recipe: "check"}
	require.NoError(t, waiting.Validate())

	withRef := model.NewRun{Project: "builder", Recipe: "check", Ref: new(commitHash)}
	require.NoError(t, withRef.Validate())

	var validation *model.ValidationError
	require.ErrorAs(t, model.NewRun{Ref: new("main")}.Validate(), &validation)
	require.Equal(t, []string{"project", "recipe", "ref"}, sortedKeys(validation.Fields))
	id := uuid.New()
	require.Equal(t, "refs/runs/"+id.String(), model.Run{ID: id}.RefName())
}

// started is a valid start of a queued run with treeHash.
func started() model.Start {
	return model.Start{ImageDigest: imageDigest, Tree: treeHash, WorkspaceCommit: commitHash, ExecutionPolicy: policy}
}

func TestARunStartedRecordsWhatItExecutesWith(t *testing.T) {
	t.Parallel()
	withRef := model.Run{ID: uuid.New(), State: model.RunStateQueued, Commit: commitHash}
	running, err := withRef.Started(started())
	require.NoError(t, err)
	require.Equal(t, treeHash, running.Tree)
	require.Equal(t, commitHash, running.WorkspaceCommit)
	require.Equal(t, policy, running.ExecutionPolicy)
	for name, broken := range map[string]func(start *model.Start){
		"tree":    func(start *model.Start) { start.Tree = "not a tree" },
		"commit":  func(start *model.Start) { start.WorkspaceCommit = "" },
		"policy":  func(start *model.Start) { start.ExecutionPolicy = "sha256:short" },
		"no tree": func(start *model.Start) { start.Tree = "" },
	} {
		start := started()
		broken(&start)
		_, err = withRef.Started(start)
		require.ErrorIs(t, err, model.ErrInvalid, name)
	}
	pushed := model.Run{ID: uuid.New(), State: model.RunStateQueued, Commit: commitHash, Tree: treeHash}
	start := started()
	start.Tree = commitHash
	_, err = pushed.Started(start)
	require.ErrorIs(t, err, model.ErrInvalid, "a checkout of another tree than the pushed one")
}

func TestAnExecutionPolicyFingerprintChangesWithEveryValue(t *testing.T) {
	t.Parallel()
	base := model.ExecutionPolicy{Sandbox: []string{"--memory", "1"}, WorkspaceBytes: 1, WorkspaceFiles: 1, LogHead: 1, LogTail: 1, Caches: model.SandboxCaches}
	require.Regexp(t, `^sha256:[0-9a-f]{64}$`, base.Fingerprint())
	require.Equal(t, base.Fingerprint(), base.Fingerprint())
	changes := []func(policy *model.ExecutionPolicy){
		func(policy *model.ExecutionPolicy) { policy.Sandbox = []string{"--memory", "2"} },
		func(policy *model.ExecutionPolicy) { policy.WorkspaceBytes = 2 },
		func(policy *model.ExecutionPolicy) { policy.WorkspaceFiles = 2 },
		func(policy *model.ExecutionPolicy) { policy.LogHead = 2 },
		func(policy *model.ExecutionPolicy) { policy.LogTail = 2 },
		func(policy *model.ExecutionPolicy) { policy.Caches = model.SandboxCaches[:1] },
	}
	for index, change := range changes {
		changed := base
		change(&changed)
		require.NotEqual(t, base.Fingerprint(), changed.Fingerprint(), "change %d", index)
	}
}

// A command recipe's policy has no Go environment and keeps its fingerprint byte for byte from
// before units (its stored greens still answer, B74); a unit run's fingerprint holds the whole Go
// environment, each of its values (B120, B130).
func TestAUnitRunsFingerprintHoldsItsGoEnvironment(t *testing.T) {
	t.Parallel()
	command := model.ExecutionPolicy{Sandbox: []string{"--memory", "1"}, WorkspaceBytes: 1, WorkspaceFiles: 1, LogHead: 1, LogTail: 1, Caches: model.SandboxCaches}
	require.Equal(t, "sha256:3b5a108d213543599a9c3c56cbe04eaa47733f589bad46760898d26dfd3e3ca2", command.Fingerprint(), "the fingerprint before units")

	units := command
	units.Go = &model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"}
	require.NotEqual(t, command.Fingerprint(), units.Fingerprint())
	require.Equal(t, []string{"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off", "GOEXPERIMENT=", "GOARCH=amd64", "GOAMD64=v1"}, units.Go.Variables(),
		"CGO_ENABLED unset: the toolchain decides per image")
	encoded, err := json.Marshal(units)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"go":["GOENV=off","GOTOOLCHAIN=local","GOFLAGS=","GOWORK=off","GOEXPERIMENT=","GOARCH=amd64","GOAMD64=v1"]`,
		"the fingerprint's encoding holds the frozen settings, so changing them changes every unit run's fingerprint")
	for name, environment := range map[string]model.GoEnvironment{
		"architecture": {GoArch: "arm64", GoARM64: "v8.0"},
		"level":        {GoArch: "amd64", GoAMD64: "v3"},
		"cgo":          {GoArch: "amd64", GoAMD64: "v1", CGOEnabled: "0"},
	} {
		changed := command
		changed.Go = &environment
		require.NotEqual(t, units.Fingerprint(), changed.Fingerprint(), name)
	}
	arm := command
	arm.Go = &model.GoEnvironment{GoArch: "arm64", GoARM64: "v8.0"}
	higher := command
	higher.Go = &model.GoEnvironment{GoArch: "arm64", GoARM64: "v9.0"}
	require.NotEqual(t, arm.Fingerprint(), higher.Fingerprint(), "the arm64 level alone")
}

func TestAQueuedRunIsAnsweredByAnExecutedGreenRun(t *testing.T) {
	t.Parallel()
	started := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	finished := started.Add(83 * time.Second)
	source := model.Run{
		ID: uuid.New(), State: model.RunStateFinished, Verdict: model.VerdictGreen, Tree: treeHash, ImageDigest: imageDigest,
		StartedAt: &started, FinishedAt: &finished,
	}
	key := model.AnswerKey{Tree: treeHash, ImageDigest: imageDigest}
	queued := model.Run{ID: uuid.New(), State: model.RunStateQueued, Commit: commitHash, Recipe: model.Recipe{Kind: model.RecipeKindCheck}}

	answered, err := queued.Answered(source, key, finished.Add(3*time.Hour))
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, answered.State)
	require.Equal(t, model.VerdictGreen, answered.Verdict)
	require.Equal(t, new(0), answered.ExitCode)
	require.Equal(t, treeHash, answered.Tree)
	require.Equal(t, imageDigest, answered.ImageDigest)
	require.Equal(t, &source.ID, answered.AnsweredFrom)
	require.Equal(t, new(83), answered.SavedSeconds)
	require.Equal(t, "answered from run "+source.ID.String()+", green 3 h ago", answered.Summary)

	early, err := queued.Answered(source, key, finished.Add(-time.Second))
	require.NoError(t, err)
	require.Equal(t, "answered from run "+source.ID.String()+", green 0 s ago", early.Summary, "a clock behind the database's")

	long := started.Add(-48 * time.Hour)
	longSource := source
	longSource.StartedAt = &long
	capped, err := queued.Answered(longSource, key, finished)
	require.NoError(t, err)
	require.Equal(t, new(86400), capped.SavedSeconds, "bounded as the database bounds it")

	red := source
	red.Verdict = model.VerdictRed
	_, err = queued.Answered(red, key, finished)
	require.ErrorIs(t, err, model.ErrInvalid, "a red run never answers")
	replayed := source
	replayed.AnsweredFrom = new(uuid.New())
	_, err = queued.Answered(replayed, key, finished)
	require.ErrorIs(t, err, model.ErrInvalid, "an answer never answers in turn")
	cancelled := queued
	cancelled.State = model.RunStateCancelled
	_, err = cancelled.Answered(source, key, finished)
	require.ErrorIs(t, err, model.ErrConflict, "only a queued run is answered")
	fresh := queued
	fresh.Fresh = true
	_, err = fresh.Answered(source, key, finished)
	require.ErrorIs(t, err, model.ErrInvalid)
	full := queued
	full.Recipe.Kind = model.RecipeKindFull
	require.False(t, full.Answerable())
	require.True(t, queued.Answerable())
}

// An agent's assignment records its manifest's digest; a stale of its running assignment assigns it
// again with the digest read and the fence raised, at most MaximumReassignments times, then ends it
// errored "the images kept moving"; a stale of another agent or fence is a conflict (B83).
func TestARunWhoseImageMovedIsAssignedAgainAtMostThreeTimes(t *testing.T) {
	t.Parallel()
	agent, session := uuid.New(), uuid.New()
	queued := model.Run{ID: uuid.New(), State: model.RunStateQueued}
	_, err := queued.Assigned(model.Take{Agent: agent, Session: session, Taken: time.Now(), ImageDigest: "latest"})
	require.ErrorIs(t, err, model.ErrInvalid, "a digest that is no image's id")
	running, err := queued.Assigned(model.Take{Agent: agent, Session: session, Taken: time.Now(), ImageDigest: imageDigest})
	require.NoError(t, err)
	require.Equal(t, imageDigest, running.ImageDigest)
	require.Equal(t, int64(1), running.Fence())

	_, err = running.ImageMoved(uuid.New(), 1, imageDigest)
	require.ErrorIs(t, err, model.ErrConflict, "another agent")
	_, err = running.ImageMoved(agent, 2, imageDigest)
	require.ErrorIs(t, err, model.ErrConflict, "another fence")
	_, err = running.ImageMoved(agent, 1, "")
	require.ErrorIs(t, err, model.ErrInvalid, "a stale without the run's image")
	moved := strings.Replace(imageDigest, "0", "f", 1)
	for fence := int64(1); fence <= model.MaximumReassignments; fence++ {
		running, err = running.ImageMoved(agent, fence, moved)
		require.NoError(t, err)
		require.Equal(t, model.RunStateRunning, running.State)
		require.Equal(t, fence+1, running.Fence())
		require.Equal(t, moved, running.ImageDigest)
	}
	ended, err := running.ImageMoved(agent, model.MaximumReassignments+1, moved)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryImagesMoved, ended.Summary)
}
