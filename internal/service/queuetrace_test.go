package service_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// TestTraceTheQueueStage splits the queue stage (queued to slot granted, B8) of pushed runs on an
// idle server into its parts: the change feed's delivery and the dispatcher's read of the run, the
// answer lookup (B74), and the handoff to the slot. QUEUE_TRACE=<runs> runs it; it prints medians.
func TestTraceTheQueueStage(t *testing.T) {
	runs, _ := strconv.Atoi(os.Getenv("QUEUE_TRACE"))
	if runs == 0 {
		t.Skip("QUEUE_TRACE=<runs> traces the queue stage")
	}
	application := testapplication.New(t, postgres)
	project(t, application)
	if delay, err := time.ParseDuration(os.Getenv("QUEUE_TRACE_DIGEST")); err == nil {
		application.Execution.Sandboxes.OnDigest(func(ctx context.Context, _ string) { time.Sleep(delay) }) //nolint:forbidigo // the time the fake runtime takes
	}
	var queue, read, answer, rest []float64
	for index := range runs {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		caller := testapplication.NewCheckout(t)
		caller.Write("main.go", fmt.Sprintf("package main // %d\n", index))
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
		require.NoError(t, err, output)
		run := awaitExecution(t, application, requested.ID)
		require.Equal(t, model.VerdictGreen, run.Verdict)
		queued, granted := *run.QueuedAt, *run.Stages.SlotGranted
		readEnds := matchingAt(application, "run.change", requested.ID.String(), queued)
		answerEnds := matchingAt(application, "run.answer", requested.ID.String(), queued)
		require.NotEmpty(t, readEnds)
		require.NotEmpty(t, answerEnds)
		queue = append(queue, ms(granted.Sub(queued)))
		read = append(read, ms(readEnds[0].Sub(queued)))
		answer = append(answer, ms(answerEnds[0].Sub(readEnds[0])))
		rest = append(rest, ms(granted.Sub(answerEnds[0])))
	}
	t.Logf("runs %d; medians, ms: queue %.1f = feed+read %.1f + answer %.1f + offer to slot %.1f; queue p90 %.1f min %.1f",
		runs, median(queue), median(read), median(answer), median(rest), percentile(queue, 0.9), slices.Min(queue))
}

// matchingAt answers when the events of name for the run were emitted after since.
func matchingAt(application *testapplication.Application, name, run string, since time.Time) []time.Time {
	var times []time.Time
	for _, event := range application.Events.MatchingTimed("run.id", run) {
		if event.Fields["name"] == name && event.At.After(since) {
			times = append(times, event.At)
		}
	}
	return times
}

func ms(duration time.Duration) float64 { return float64(duration.Microseconds()) / 1000 }

func median(values []float64) float64 { return percentile(values, 0.5) }

func percentile(values []float64, rank float64) float64 {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return sorted[int(rank*float64(len(sorted)-1)+0.5)]
}

// The dispatcher's read of a queued run says how long after the queue's commit time it came: the
// change feed's part of the queue stage, apart from the answer lookup's (B99).
func TestTheReadOfAQueuedRunSaysHowLongAfterItsQueue(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	awaitExecution(t, application, run)
	var timed []any
	for _, event := range application.Events.Matching("run.id", run.String()) {
		if since, found := event["run"].(map[string]any)["since_queued"]; found && event["name"] == "run.change" {
			timed = append(timed, since)
		}
	}
	require.Len(t, timed, 1, "once per run, on its first read after its queue")
	since, ok := timed[0].(time.Duration)
	require.True(t, ok, "%T", timed[0])
	require.GreaterOrEqual(t, since, time.Duration(0), "both ends by the database's clock")
}

// A dispatcher that starts while a run is queued already (a restart) does not report how long
// after its queue it read the run: that wait is not the change feed's (B99).
func TestARunQueuedBeforeTheDispatcherStartedIsNotTimed(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	before := requestRef(t, application, commit)
	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: silentFeed{}, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	after := requestRef(t, application, commit)

	for run, timed := range map[uuid.UUID]bool{before: false, after: true} {
		_, err := restarted.ReadChange(t.Context(), run)
		require.NoError(t, err)
		read := application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": run.String(), "run.state": "queued"})
		_, found := read["run"].(map[string]any)["since_queued"]
		require.Equal(t, timed, found, "%v", read)
	}
}
