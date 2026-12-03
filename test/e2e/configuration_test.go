//go:build e2e

package e2e

import (
	"context"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAnInvalidConfigurationStopsTheStart(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name    string
		setting string
		want    string
	}{
		{name: "a pool size beyond 32 bits", setting: "DATABASE_MAXIMUM_CONNECTIONS=4294967297", want: "DATABASE_MAXIMUM_CONNECTIONS must be 1 to 1000"},
		{name: "a readiness delay the drain has no room for", setting: "READINESS_DELAY_SECONDS=11", want: "READINESS_DELAY_SECONDS must be 0 to 10"},
		{name: "a readiness delay whose duration overflows", setting: "READINESS_DELAY_SECONDS=9300000000", want: "READINESS_DELAY_SECONDS must be 0 to 10"},
		{name: "a readiness delay that wraps to a short drain", setting: "READINESS_DELAY_SECONDS=18446744060", want: "READINESS_DELAY_SECONDS must be 0 to 10"},
		{name: "a negative readiness delay", setting: "READINESS_DELAY_SECONDS=-1", want: "READINESS_DELAY_SECONDS must be 0 to 10"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			command := exec.CommandContext(context.WithoutCancel(t.Context()), os.Getenv("E2E_BINARY")) //nolint:gosec // G702: the suite runs the binary the recipe built
			command.Env = append(os.Environ(), "DATABASE_URL=postgres://localhost/unused", testCase.setting)
			output, err := command.CombinedOutput()
			require.Error(t, err, "the server refuses to start (CFG-003)")
			require.Contains(t, string(output), testCase.want)
		})
	}
}
