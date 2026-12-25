package controller_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// Every kind of caller whose statements may run without a bound is one that still sends such: an
// entry nothing uses any more is taken off the list.
func TestEveryExemptionFromTheBoundsIsUsed(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	pushes, err := application.Client(t, testapplication.AdminKey).SubscribeRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the run's snapshot")

	// the log's stream reads the record while it follows a unit's log, which only a test of an
	// agent's run does: TestTheCLIReadsUnitAndBuildLogsFromTheServer holds that entry in use
	require.Equal(t, []string{testapplication.LogStreamDetacher}, application.UnusedExemptions())
}
