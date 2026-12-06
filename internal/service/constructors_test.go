package service_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// The dispatcher needs a container runtime unless the agents execute, and the answer service M1's
// image lookup and policy when M1 executes (W8g, B74): each constructor refuses the one without the other.
func TestTheConstructorsRefuseM1WithoutItsRuntime(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	records, _ := testapplication.NewRepositories(t, postgres)
	execution := application.Execution
	dispatcher := func(sandboxes service.Sandboxes) error {
		_, err := service.NewDispatcher(&service.DispatcherOptions{
			RunService: application.Runs, IntakeService: execution.Intake, ExecutionService: execution.Executions,
			AnswerService: execution.Answers, Sandboxes: sandboxes, Logs: execution.Logs,
			ChangeFeed: silentFeed{}, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
		})
		return err
	}
	require.ErrorContains(t, dispatcher(nil), "Sandboxes (without Agents)", "M1's executor without a runtime")
	require.NoError(t, dispatcher(execution.Sandboxes))

	answers := func(executors service.Executors) error {
		_, err := service.NewAnswerService(&service.AnswerServiceOptions{
			RunService: application.Runs, RunRepository: records.Runs, Remote: execution.Remote, Executors: executors, Logs: execution.Logs,
			Emitter: application.Events, MaximumAge: time.Hour, Registerer: prometheus.NewRegistry(),
		})
		return err
	}
	require.ErrorContains(t, answers(nil), "Executors", "no executors")
	require.ErrorContains(t, answers(service.ServerExecutors{Policy: execution.Policy}), "the Images and the Policy", "M1 without an image lookup")
	require.ErrorContains(t, answers(service.ServerExecutors{Images: execution.Sandboxes}), "the Images and the Policy", "M1 without its policy")
	require.NoError(t, answers(service.ServerExecutors{Images: execution.Sandboxes, Policy: execution.Policy}))
	require.NoError(t, answers(application.Agents), "the agents")
}
