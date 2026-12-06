package agent

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// The agent names its GOARCH with the level of its own architecture's setting, and refuses to
// start on a level Go does not accept or the host's processor lacks, naming both (B130).
func TestTheAgentsArchitectureIsItsGOARCHAtALevelItsHostRuns(t *testing.T) {
	t.Parallel()
	runs := func(string, string) string { return "" }
	architecture, err := architectureOf("amd64", "v3", "v9.0", runs)
	require.NoError(t, err)
	require.Equal(t, protocol.Architecture{GoArch: "amd64", GoAMD64: "v3"}, architecture)
	architecture, err = architectureOf("arm64", "v4", "v8.0", runs)
	require.NoError(t, err)
	require.Equal(t, protocol.Architecture{GoArch: "arm64", GoARM64: "v8.0"}, architecture)

	_, err = architectureOf("amd64", "v5", "v8.0", runs)
	require.ErrorContains(t, err, "goamd64 v1 to v4")
	_, err = architectureOf("arm64", "v5", "v8.0", runs)
	require.ErrorContains(t, err, "the agent's settings", "the other CPU type's setting is checked too")
	_, err = architectureOf("amd64", "v1", "v8.0,sve", runs)
	require.ErrorContains(t, err, "the agent's settings")
	_, err = architectureOf("riscv64", "v1", "v8.0", runs)
	require.ErrorContains(t, err, `goarch "riscv64"`)
	_, err = architectureOf("amd64", "v3", "v8.0", func(string, string) string { return "supports v2 at most" })
	require.EqualError(t, err, "UNIT_GOAMD64 is v3, but the host's processor supports v2 at most")
}

// A processor runs an amd64 level up to its own; on arm64 one without the LSE atomics runs v8.0
// only, and ",crypto" needs the crypto extensions (B130).
func TestAProcessorLacksWhatItsFeaturesDoNotProve(t *testing.T) {
	t.Parallel()
	bare := processor{amd64Level: 2}
	full := processor{amd64Level: 4, atomics: true, crypto: true}
	for _, test := range []struct {
		processor processor
		goarch    string
		level     string
		lacks     string
	}{
		{bare, "amd64", "v2", ""},
		{bare, "amd64", "v3", "supports v2 at most"},
		{full, "amd64", "v4", ""},
		{bare, "arm64", "v8.0", ""},
		{bare, "arm64", "v8.1", "has no LSE atomics (v8.1)"},
		{bare, "arm64", "v9.0", "has no LSE atomics (v8.1)"},
		{bare, "arm64", "v8.0,lse", "has no LSE atomics (v8.1)"},
		{bare, "arm64", "v8.0,crypto", "has no crypto extensions"},
		{processor{atomics: true}, "arm64", "v8.1,crypto", "has no crypto extensions"},
		{full, "arm64", "v9.5,lse,crypto", ""},
	} {
		require.Equal(t, test.lacks, test.processor.lacks(test.goarch, test.level), "%+v %s %s", test.processor, test.goarch, test.level)
	}
}

// This host runs the baseline levels of its own architecture, so the defaults always start.
func TestTheHostRunsTheBaselineLevels(t *testing.T) {
	t.Parallel()
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skip("the agent runs on amd64 or arm64 only")
	}
	_, err := HostArchitecture("v1", "v8.0")
	require.NoError(t, err)
}
