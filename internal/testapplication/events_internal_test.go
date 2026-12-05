package testapplication

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A report lists the events from its start on, the last reportLines of them.
func TestAReportListsTheLatestEventsSinceItsStart(t *testing.T) {
	t.Parallel()
	since := time.Now()
	events := &Events{events: []emitted{{at: since.Add(-time.Second), fields: map[string]any{"name": "before"}}}}
	for index := range reportLines + 2 {
		events.events = append(events.events, emitted{at: since.Add(time.Duration(index) * time.Millisecond), fields: map[string]any{"name": fmt.Sprint("event-", index)}})
	}

	report := events.Report(since)

	require.NotContains(t, report, "before", "an event before the start is not listed")
	require.True(t, strings.HasPrefix(report, "... 2 earlier\n"), report[:40])
	require.NotContains(t, report, "event-1]")
	require.Contains(t, report, fmt.Sprint("event-", reportLines+1, "]"), "the latest is listed")
	require.Len(t, strings.Split(strings.TrimSuffix(report, "\n"), "\n"), reportLines+1)
}
