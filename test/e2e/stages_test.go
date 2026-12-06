//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// requireMonotonic requires the boundaries a run reached to follow each other in the order a run
// passes them (design B8), the ones it never reached left out.
func requireMonotonic(t *testing.T, admin *apiclient.Client, run string) api.RunItem {
	t.Helper()
	read, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(run)})
	require.NoError(t, err)
	stages := read.Stages
	boundaries := []struct {
		name string
		at   *time.Time
	}{
		{"requested", &read.CreatedAt},
		{"push began", stages.PushBeganAt},
		{"push received", stages.PushReceivedAt},
		{"queued", read.QueuedAt},
		{"slot granted", stages.SlotGrantedAt},
		{"checkout began", stages.CheckoutBeganAt},
		{"checkout ended", stages.CheckoutEndedAt},
		{"sandbox created", stages.SandboxCreatedAt},
		{"started", read.StartedAt},
		{"command started", stages.CommandStartedAt},
		{"command ended", stages.CommandEndedAt},
		{"sandbox removed", stages.SandboxRemovedAt},
		{"finished", read.FinishedAt},
	}
	previous := boundaries[0]
	for _, boundary := range boundaries[1:] {
		if boundary.at == nil {
			continue
		}
		require.False(t, boundary.at.Before(*previous.at), "%s at %s before %s at %s", boundary.name, boundary.at, previous.name, previous.at)
		previous = boundary
	}
	if read.CancelledAt != nil {
		// A cancel comes from outside the run's way: after its last state, and the stages its
		// execution passed until it stopped may follow it.
		last := read.CreatedAt
		for _, state := range []*time.Time{read.QueuedAt, read.StartedAt} {
			if state != nil {
				last = *state
			}
		}
		require.False(t, read.CancelledAt.Before(last), "cancelled at %s before the run's last state at %s", read.CancelledAt, last)
	}
	return *read
}

func TestTheStagesOfEveryKindOfEndFollowEachOther(t *testing.T) {
	t.Parallel()
	// The figures count today's verdicts: a day around noon, so the runs of the test never fall on
	// two days.
	server := start(t, "TIME_ZONE="+noonZone(time.Now()))
	admin := server.client(t, adminKey)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := admin.CreateProject(ctx, api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "sh", "-c", "echo ok"),
		recipe("red", 60, "sh", "-c", "exit 1"),
		recipe("long", 600, "sh", "-c", "echo started; sleep 60"),
	}}, nil)
	require.NoError(t, err)
	figures, err := admin.SubscribeRunFigures(ctx, apiclient.RunFiguresParameters{Project: new("builder")})
	require.NoError(t, err)
	awaitFigures(t, figures, func(item api.RunFiguresItem) bool { return item.Waiting == 0 && item.Green == 0 })

	green := server.submit(t, admin, "green")
	server.follow(t, green.ID.String())
	read := requireMonotonic(t, admin, green.ID.String())
	require.NotNil(t, read.Stages.PushBeganAt, "a pushed run records its push")
	require.Positive(t, *read.Stages.PackBytes)
	require.Positive(t, *read.Stages.PackObjects)
	require.Equal(t, int64(len("ok\n")), *read.Stages.LogBytes)
	require.NotNil(t, read.Stages.ImageReadyAt, "the runtime client reports the steps of the sandbox's creation")
	require.NotNil(t, read.Stages.ContainerCreatedAt)
	require.Equal(t, api.StageVerdict, read.StageDurations[len(read.StageDurations)-1].Stage)
	var stageSum int64
	for _, stage := range read.StageDurations[:len(read.StageDurations)-1] {
		stageSum += stage.Milliseconds
	}
	require.InDelta(t, read.StageDurations[len(read.StageDurations)-1].Milliseconds, stageSum, float64(len(read.StageDurations)),
		"the stages add up to the time to verdict, up to a millisecond each of rounding")
	awaitFigures(t, figures, func(item api.RunFiguresItem) bool {
		return item.Green == 1 && item.Waiting+item.Queued+item.Running == 0 && item.TimeToVerdictMedianMs != nil
	})

	red := server.submit(t, admin, "red")
	server.follow(t, red.ID.String())
	require.Equal(t, api.VerdictRed, *requireMonotonic(t, admin, red.ID.String()).Verdict)
	awaitFigures(t, figures, func(item api.RunFiguresItem) bool { return item.Red == 1 })

	long := server.submit(t, admin, "long")
	awaitFigures(t, figures, func(item api.RunFiguresItem) bool { return item.Running == 1 && item.SlotsInUse == 1 })
	_, err = admin.CancelRun(ctx, apiclient.CancelRunParameters{ID: long.ID}, nil)
	require.NoError(t, err)
	server.follow(t, long.ID.String())
	cancelled := requireMonotonic(t, admin, long.ID.String())
	require.Equal(t, api.RunStateCancelled, cancelled.State)
	require.NotNil(t, cancelled.Stages.SandboxCreatedAt, "a cancelled run keeps the stages its execution passed (B8)")
	awaitFigures(t, figures, func(item api.RunFiguresItem) bool { return item.Running == 0 })

	_, err = admin.UpdateProject(ctx, apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: new("example.com/missing:1")}, nil)
	require.NoError(t, err)
	missing := server.submit(t, admin, "green")
	server.follow(t, missing.ID.String())
	errored := requireMonotonic(t, admin, missing.ID.String())
	require.Equal(t, api.VerdictErrored, *errored.Verdict)
	require.NotNil(t, errored.Stages.SandboxRemovedAt)
	require.Nil(t, errored.Stages.CommandStartedAt, "an errored run never started its command")
	awaitFigures(t, figures, func(item api.RunFiguresItem) bool { return item.Errored == 1 && item.Green == 1 && item.Red == 1 })
}

// awaitFigures reads pushes of the figures until one satisfies wanted.
func awaitFigures(t *testing.T, pushes <-chan client.Push[api.RunFiguresItem], wanted func(api.RunFiguresItem) bool) {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case pushed, open := <-pushes:
			require.True(t, open, "the figures ended")
			require.NoError(t, pushed.Err)
			if wanted(pushed.Data) {
				return
			}
		case <-deadline:
			t.Fatal("the figures never showed what the test waited for")
		}
	}
}

// noonZone names the IANA zone of whole hours from UTC (Etc/GMT, its sign inverted) in whose day
// now lies near noon: testapplication.NoonZone's arithmetic, for the server's TIME_ZONE.
func noonZone(now time.Time) string {
	offset := 12 - now.UTC().Hour() // -11 to +12 hours
	if offset == 0 {
		return "Etc/GMT"
	}
	return fmt.Sprintf("Etc/GMT%+d", -offset)
}
