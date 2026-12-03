package server_test

import (
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/testapplication"
)

func TestChangeFeedErrorsAreRecordedAndCounted(t *testing.T) {
	t.Parallel()
	events := &testapplication.Events{}
	registry := prometheus.NewRegistry()
	report, err := server.NewChangeFeedErrors(events, registry)
	require.NoError(t, err)
	report(errors.New("connection lost"))
	report(errors.New("malformed notification"))

	require.Len(t, events.Matching("name", "livewire.change_feed"), 2)
	require.Equal(t, "failure", events.Matching("name", "livewire.change_feed")[0]["outcome"])
	count, err := testutil.GatherAndCount(registry, "builder_change_feed_errors_total")
	require.NoError(t, err)
	require.Equal(t, 1, count)
	problems, err := testutil.GatherAndLint(registry)
	require.NoError(t, err)
	require.Empty(t, problems)
	families, err := registry.Gather()
	require.NoError(t, err)
	require.InDelta(t, 2, families[0].GetMetric()[0].GetCounter().GetValue(), 0)
	_, err = server.NewChangeFeedErrors(events, registry)
	require.Error(t, err, "registered twice")
}
