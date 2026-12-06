package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTheHousekeepingSettingsAreCheckedAtTheStart(t *testing.T) {
	t.Parallel()
	valid := housekeepingConfiguration{retentionDays: 30, at: "03:30"}
	require.NoError(t, valid.validate())
	require.Equal(t, 30*24*time.Hour, valid.retention())
	require.Equal(t, time.Date(2026, 12, 4, 3, 30, 0, 0, time.UTC), valid.next()(time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)),
		"the daily pass runs at HOUSEKEEPING_AT in UTC")
	for name, broken := range map[string]housekeepingConfiguration{
		"no retention":         {retentionDays: 0, at: "03:30"},
		"retention too long":   {retentionDays: 3651, at: "03:30"},
		"time without minutes": {retentionDays: 30, at: "3"},
		"hour 24":              {retentionDays: 30, at: "24:00"},
		"no time":              {retentionDays: 30, at: ""},
	} {
		require.Error(t, broken.validate(), name)
	}
}

// Housekeeping sweeps the living projects' caches only when the server's own executor uses them;
// with agents they are the agents' (B70, B90).
func TestHousekeepingSweepsTheCachesOnlyWhenTheServerExecutes(t *testing.T) {
	t.Parallel()
	settings := housekeepingConfiguration{retentionDays: 30, at: "03:30"}
	server := housekeepingSettings(executionConfiguration{executionMode: executionServer, dataDirectory: "/data"}, settings)
	require.True(t, server.ServerExecutes, "EXECUTION=server")
	require.Equal(t, "/data", server.DataDirectory)
	require.Equal(t, 30*24*time.Hour, server.Retention)
	agent := housekeepingSettings(executionConfiguration{executionMode: executionAgent, dataDirectory: "/data"}, settings)
	require.False(t, agent.ServerExecutes, "EXECUTION=agent: the agents' caches")
}
