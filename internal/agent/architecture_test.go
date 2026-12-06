package agent

import (
	"github.com/google/uuid"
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

// A processor's GOAMD64 level is the highest whose features it has, each level needing every lower
// one's: Go's own start check (B130).
func TestAnAmd64ProcessorsLevelIsTheHighestItsFeaturesProve(t *testing.T) {
	t.Parallel()
	with := func(levels ...int) map[string]bool {
		features := map[string]bool{}
		for _, level := range levels {
			for _, feature := range amd64LevelFeatures[level] {
				features[feature] = true
			}
		}
		return features
	}
	withoutAVX512VL := with(2, 3, 4)
	delete(withoutAVX512VL, "AVX512VL")
	withoutPOPCNT := with(2, 3, 4)
	delete(withoutPOPCNT, "POPCNT")
	for name, test := range map[string]struct {
		features map[string]bool
		level    int
	}{
		"baseline":                   {with(), 1},
		"v2":                         {with(2), 2},
		"v3":                         {with(2, 3), 3},
		"v4":                         {with(2, 3, 4), 4},
		"AVX-512 without AVX512VL":   {withoutAVX512VL, 3},
		"all but POPCNT":             {withoutPOPCNT, 1},
		"v3's features without v2's": {with(3), 1},
	} {
		require.Equal(t, test.level, amd64LevelOf(test.features), name)
	}
}

// A GOARM64 level is written one way however its features are ordered or repeated, so equal
// settings give one fingerprint (B120); what Go does not read stays as written and is refused.
func TestAGOARM64LevelIsWrittenOneWay(t *testing.T) {
	t.Parallel()
	for written, canonical := range map[string]string{
		"v8.0": "v8.0", "v8.0,lse": "v8.0,lse", "v8.0,crypto,lse": "v8.0,lse,crypto", "v8.0,lse,crypto": "v8.0,lse,crypto",
		"v9.1,lse,lse": "v9.1,lse", "v8.0,crypto,crypto,lse": "v8.0,lse,crypto", "v8.0,sve": "v8.0,sve",
	} {
		require.Equal(t, canonical, canonicalGOARM64(written), written)
	}
	architecture, err := architectureOf("arm64", "v1", "v8.0,crypto,lse", func(string, string) string { return "" })
	require.NoError(t, err)
	require.Equal(t, "v8.0,lse,crypto", architecture.GoARM64, "the hello names the canonical level")
}

// The features of each GOAMD64 level are Go's start check's, written out here so a list that loses
// one fails (runtime/asm_amd64.s, B130).
func TestTheAmd64LevelsNeedGosFeatures(t *testing.T) {
	t.Parallel()
	require.Equal(t, map[int][]string{
		2: {"CX16", "LAHF", "POPCNT", "SSE3", "SSE41", "SSE42", "SSSE3"},
		3: {"AVX", "AVX2", "BMI1", "BMI2", "F16C", "FMA", "LZCNT", "MOVBE", "OSXSAVE"},
		4: {"AVX512F", "AVX512BW", "AVX512CD", "AVX512DQ", "AVX512VL"},
	}, amd64LevelFeatures)
}

// A job's frame names the run and the assignment, equal in M3 (B90, B130).
func TestAJobNamesItsRunAndItsAssignment(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	require.Equal(t, []string{"BUILDER_RUN_ID=" + id.String(), "BUILDER_ASSIGNMENT_ID=" + id.String()},
		jobEnvironment(protocol.Assign{Assignment: id, Fence: 1}))
}
