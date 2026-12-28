package controller_test

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// A push whose run a newer run of its line replaces while the server takes it has its report
// already: the run reads as cancelled once git returns, which the CLI reports (B142).
func TestAPushReplacedWhileItIsTakenLeavesItsRunCancelled(t *testing.T) {
	t.Parallel()
	var armed atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{}, Execution: testapplication.ExecutionOptions{Idle: true},
		BeforeStatement: func(_ *pgx.Conn, statement string) {
			// the older run's intake is held as it goes to queue its run
			if strings.HasPrefix(statement, "-- name: LockRunLine") && armed.CompareAndSwap(true, false) {
				close(held)
				<-release
			}
		},
	})
	newProject(t, application, "builder")
	client := application.Client(t, testapplication.AdminKey)
	line := strings.Repeat("a", 64)
	request := func() *api.RequestedRunItem {
		requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Line: &line}, nil)
		require.NoError(t, err)
		return requested
	}
	older, newer := request(), request()
	checkout := testapplication.NewCheckout(t)
	checkout.Write("a.txt", "a")
	commit := checkout.Snapshot()
	push := func(requested *api.RequestedRunItem) error {
		_, err := checkout.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
		return err
	}

	armed.Store(true)
	pushed := make(chan error, 1)
	go func() { pushed <- push(older) }()
	testapplication.Receive(t, held, time.Minute, "the older push's take")
	require.NoError(t, push(newer))
	close(release)
	require.NoError(t, testapplication.Receive(t, pushed, time.Minute, "the older push"), "git was told its push landed")

	run, err := client.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: older.ID})
	require.NoError(t, err)
	require.Equal(t, string(model.RunStateCancelled), string(run.State))
	require.Equal(t, model.SummarySuperseded(newer.ID), run.Summary)
}
