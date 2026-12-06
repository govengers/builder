package service_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// The dispatcher needs a container runtime unless the agents execute, and the answer service an
// image lookup unless it is disabled (W8g): each constructor refuses the one without the other.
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

	answers := func(images service.Images, disabled bool) error {
		_, err := service.NewAnswerService(&service.AnswerServiceOptions{
			RunService: application.Runs, RunRepository: records.Runs, Remote: execution.Remote, Images: images, Logs: execution.Logs,
			ExecutionPolicy: execution.Policy, Emitter: application.Events, MaximumAge: time.Hour, Disabled: disabled, Registerer: prometheus.NewRegistry(),
		})
		return err
	}
	require.ErrorContains(t, answers(nil, false), "Images (unless Disabled)", "answers enabled without an image lookup")
	require.NoError(t, answers(nil, true), "disabled: no lookup needed")
	require.NoError(t, answers(execution.Sandboxes, false))
}
