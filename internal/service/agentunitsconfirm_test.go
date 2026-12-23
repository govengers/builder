package service_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// The digest a build reports is the run's before its units are offered, so they run in the image
// their binaries were built in, on an agent that reports it (B91, B121, B143).
func TestUnitsGoOutWithTheImageTheirBuildRanIn(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1, image: "sha256:" + strings.Repeat("c", 64)}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	holdsImageAt(agent, setup.project, "") // the build's agent has yet to read it
	agent.Capacity(2, 2, 0)
	var build, unit protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	require.Empty(t, build.Manifest[0].Digest, "no report of the image")
	digest, exit := "sha256:"+strings.Repeat("c", 64), 0

	holdsImageAt(agent, setup.project, digest) // the agent read the image it built in
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Digest: digest, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Capacity(2, 2, build.Seq)
	agent.Read(protocol.TypeAssign, &unit)

	require.Equal(t, digest, unit.Manifest[0].Digest)
	require.Equal(t, digest, awaitRun(t, application, setup.run, func(model.Run) bool { return true }).ImageDigest)
}

// A cancel during the build gives it up and decides it in the cancel's transaction, as it does a
// unit (B120, B123).
func TestACancelDecidesTheRunningBuild(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	agent.Capacity(2, 2, 0)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)

	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: setup.run}, nil)
	require.NoError(t, err)

	decided := plan.decisions()
	require.Len(t, decided, 1)
	require.Equal(t, model.AssignmentStateGivenUp, decided[0].State)
	require.Equal(t, "the run was cancelled", decided[0].Outcome.Summary)
	require.Equal(t, model.VerdictErrored, assignmentOf(t, application, build.Assignment).Outcome.Verdict)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, build.Assignment, settled.Assignment)
}

// A start whose Agents cannot read their record does not count as reconciled (B66, B81).
func TestAStartWithoutTheAgentsRecordDoesNotReconcile(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	agents := &fakeAgents{withdrawn: make(chan uuid.UUID, 1), unread: errors.Join(service.ErrRecordUnread, errors.New("away"))}
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, agents: agents})
	stopped := make(chan struct{})
	ctx, stop := context.WithCancel(t.Context())
	defer func() { stop(); <-stopped }()
	go func() { defer close(stopped); _ = dispatcher.Run(ctx) }()
	waiting, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	require.Error(t, dispatcher.AwaitReconciled(waiting))
}
