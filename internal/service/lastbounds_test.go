package service_test

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// How long a run holds the last work back (design B174): a queued one for an hour, one that waits
// for its source for ten minutes.
func TestHowLongWorkOnItsWayHoldsBackTheLast(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct {
		becomes string
		blocks  bool
	}{
		"queued for 59 minutes":    {"queued_at = now() - interval '59 minutes'", true},
		"queued for 61 minutes":    {"queued_at = now() - interval '61 minutes'", false},
		"units run for 23 hours":   {"state = 'running', command = NULL, units = '{}', started_at = now() - interval '23 hours'", true},
		"units run for 25 hours":   {"state = 'running', command = NULL, units = '{}', started_at = now() - interval '25 hours'", false},
		"split run for 61 minutes": {"state = 'running', command = NULL, parts = '[]', started_at = now() - interval '61 minutes'", false},
		"waiting for 9 minutes":    {"state = 'waiting', queued_at = NULL, created_at = now() - interval '9 minutes'", true},
		"waiting for 11 minutes":   {"state = 'waiting', queued_at = NULL, created_at = now() - interval '11 minutes'", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			_, commit := project(t, application)
			run := requestRef(t, application, commit)
			_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET "+table.becomes+" WHERE id = $1", run)
			require.NoError(t, err)

			blocking, err := application.Runs.BlockingProjects(t.Context())

			require.NoError(t, err)
			require.Equal(t, table.blocks, len(blocking) == 1, "%v", blocking)
		})
	}
}

// The writing transaction of a run that goes last asks the record again: other work that arrived
// since the look has the assignment refused, and the run stays queued (design B174).
func TestAnAssignmentOfARunThatGoesLastIsRefusedWhileWorkIsOnItsWay(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	agentKey, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	application.DialAgent(t, testapplication.AgentDial{Key: key}).Hello(hello) // no slot: the runs stay queued
	_, commit := project(t, application)
	last := requestLast(t, application, "builder", commit)
	requestRef(t, application, commit)
	take := func(takes func(string) bool) (*model.Run, error) {
		return application.Runs.Assign(t.Context(), last, service.AgentTake{
			Agent: agentKey, Session: hello.Session, Taken: time.Now(), Digest: func(uuid.UUID, string) string { return "" }, Takes: takes,
		})
	}

	_, err := take(func(string) bool { return true })

	require.ErrorIs(t, err, model.ErrBlocked)
	requireQueued(t, application, last)
	assigned, err := take(func(project string) bool { return project != "builder" })
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, assigned.State)
}

// A run that goes last asked for again under its request id is answered by the same run.
func TestARunThatGoesLastRequestedTwiceIsAnsweredOnce(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	project(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	requestID := uuid.New()
	request := api.RequestRunRequest{Project: "builder", Recipe: "check", RequestID: &requestID, Last: new(true)}

	first, err := admin.RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	again, err := admin.RequestRun(t.Context(), request, nil)

	require.NoError(t, err)
	require.Equal(t, first.ID, again.ID)
	require.True(t, again.Run.Last)
}
