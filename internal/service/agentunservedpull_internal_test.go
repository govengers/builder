package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// pullingDispatch is a waitingDispatch whose only agent lost the run's image and pulls it again,
// with a waiting deadline of pullWait from the run's queueing; source records the armed waits' delays.
func pullingDispatch(t *testing.T, pullWait time.Duration) (*AgentDispatch, *dispatchedAgent, *waits) {
	t.Helper()
	dispatch, agent, source := waitingDispatch(t)
	dispatch.afterFunc = func(delay time.Duration, work func()) func() bool {
		source.delays = append(source.delays, delay)
		source.armed = append(source.armed, work)
		return func() bool { return true }
	}
	dispatch.imageWait, dispatch.pullWait = 75*time.Second, pullWait
	for id, run := range dispatch.unitRuns {
		run.QueuedAt = new(time.Now())
		dispatch.unitRuns[id], source.run = run, run
	}
	pulls(dispatch, agent, protocol.PullPulling, 0)
	dispatch.assign()
	return dispatch, agent, source
}

// pulls reports that the agent lacks the image and where its pull of it stands.
func pulls(dispatch *AgentDispatch, agent *dispatchedAgent, state string, failures int) {
	dispatch.hub.pool.report(agent.key, protocol.Pool{Pulls: []protocol.PoolPull{{Image: "", State: state, Failures: failures}}})
}

// runLatest runs the newest armed wait.
func runLatest(source *waits) { source.armed[len(source.armed)-1]() }

// A pull that runs past two deadlines ends nothing, and the agent that has the image then takes
// the run (B145).
func TestAPullPastTwoDeadlinesEndsNoRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := pullingDispatch(t, time.Hour)

	runLatest(source)
	runLatest(source)
	runLatest(source)

	require.Len(t, source.armed, 4)
	require.Empty(t, source.ends)

	dispatch.hub.pool.report(agent.key, knownPool())

	require.Equal(t, uuid.Nil, source.fire(t), "served: nothing ends")
	require.Empty(t, dispatch.unserved)
}

// After a failed pull the usual two deadlines judge (B145).
func TestAFailedPullLeavesTheUsualTwoDeadlines(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := pullingDispatch(t, time.Hour)
	runLatest(source)
	pulls(dispatch, agent, protocol.PullRetrying, pullFailuresWaited)

	require.NotEqual(t, uuid.Nil, source.fire(t))
	require.Equal(t, []time.Duration{75 * time.Second, 75 * time.Second}, source.delays[:2])
}

// An agent that goes away in the middle of its pull, or may no longer take the run, stretches
// nothing (B145, B158).
func TestALostPullerStretchesNoWait(t *testing.T) {
	t.Parallel()
	for name, lose := range map[string]func(*AgentDispatch, *dispatchedAgent){
		"gone": func(dispatch *AgentDispatch, agent *dispatchedAgent) {
			delete(dispatch.agents, agent.key)
			dispatch.hub.pool.forget(agent.key)
		},
		"draining": func(_ *AgentDispatch, agent *dispatchedAgent) { agent.draining = true },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := pullingDispatch(t, time.Hour)
			runLatest(source)
			lose(dispatch, agent)

			require.NotEqual(t, uuid.Nil, source.fire(t))
		})
	}
}

// A pull only lengthens: two whole waits come first, also where the pull deadline is nearer, and
// a pull that never ends stops at the pull deadline, with the wait clamped to it (B145).
func TestAPullThatNeverEndsStopsAtThePullDeadline(t *testing.T) {
	t.Parallel()
	dispatch, _, source := pullingDispatch(t, time.Hour)
	queuedAgo := func(age time.Duration) {
		for id, run := range dispatch.unitRuns {
			run.QueuedAt = new(time.Now().Add(-age))
			dispatch.unitRuns[id], source.run = run, run
		}
	}
	queuedAgo(time.Hour - 30*time.Second)

	runLatest(source)

	require.Equal(t, 75*time.Second, source.delays[1], "never shorter than without the pull")

	runLatest(source)

	require.InDelta(t, float64(30*time.Second), float64(source.delays[2]), float64(5*time.Second))
	queuedAgo(time.Hour)

	require.NotEqual(t, uuid.Nil, source.fire(t))
}

// Without a waiting deadline a pull stretches nothing (B145).
func TestAPullWithoutAWaitingDeadlineStretchesNothing(t *testing.T) {
	t.Parallel()
	_, _, source := pullingDispatch(t, 0)

	source.expire(t)

	require.NotEqual(t, uuid.Nil, source.fire(t))
}

// An agent that does not take the run's project, or takes no more work, is not eligible however
// it holds the image (B147, B158), and the run's end says which of the two it was.
func TestAnAgentThatTakesNoWorkOfTheProjectServesNoUnitsRun(t *testing.T) {
	t.Parallel()
	for name, narrow := range map[string]struct {
		agent   func(*dispatchedAgent)
		summary func(project string) string
	}{
		"other project": {func(agent *dispatchedAgent) { agent.projects = []string{"other"} }, model.SummaryNoAgentTakes},
		"draining":      {func(agent *dispatchedAgent) { agent.draining = true }, model.SummaryAgentsDraining},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := waitingDispatch(t)
			narrow.agent(agent)

			dispatch.assign()

			require.Len(t, source.armed, 1)
			projects, _ := dispatch.takeableProjects(agent.key)
			require.Empty(t, projects)
			source.expire(t)
			require.NotEqual(t, uuid.Nil, source.fire(t))
			require.Equal(t, narrow.summary(source.run.Project), source.summary)
		})
	}
}
