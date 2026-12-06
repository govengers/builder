package agent

import (
	"fmt"
	"runtime"
	"slices"
	"strings"

	"golang.org/x/sys/cpu"

	"github.com/govengers/builder/internal/agent/protocol"
)

// HostArchitecture is the architecture the agent's hello names (B130): its own GOARCH with the
// level goamd64 (UNIT_GOAMD64) or goarm64 (UNIT_GOARM64) sets, refused when Go does not accept
// either setting (the other CPU type's too, so a configuration moved to another host does not fail
// there first) or the host's processor cannot run binaries built for the level, naming both.
func HostArchitecture(goamd64, goarm64 string) (protocol.Architecture, error) {
	host := processor{
		amd64Level: amd64Level(), atomics: cpu.ARM64.HasATOMICS,
		crypto: cpu.ARM64.HasAES && cpu.ARM64.HasPMULL && cpu.ARM64.HasSHA1 && cpu.ARM64.HasSHA2,
	}
	return architectureOf(runtime.GOARCH, goamd64, goarm64, host.lacks)
}

// architectureOf is HostArchitecture on goarch, with lacks saying what the processor lacks of a
// level ("" when it runs it).
func architectureOf(goarch, goamd64, goarm64 string, lacks func(goarch, level string) string) (protocol.Architecture, error) {
	for _, setting := range []protocol.Architecture{{GoArch: "amd64", GoAMD64: goamd64}, {GoArch: "arm64", GoARM64: goarm64}} {
		if err := protocol.CheckArchitecture(setting); err != nil {
			return protocol.Architecture{}, fmt.Errorf("the agent's settings: %w", err)
		}
	}
	goarm64 = canonicalGOARM64(goarm64)
	architecture := protocol.Architecture{GoArch: goarch}
	setting, level := "", ""
	switch goarch {
	case "amd64":
		architecture.GoAMD64, setting, level = goamd64, "UNIT_GOAMD64", goamd64
	case "arm64":
		architecture.GoARM64, setting, level = goarm64, "UNIT_GOARM64", goarm64
	}
	if err := protocol.CheckArchitecture(architecture); err != nil {
		return protocol.Architecture{}, fmt.Errorf("the agent's architecture: %w", err)
	}
	if lacked := lacks(goarch, level); lacked != "" {
		return protocol.Architecture{}, fmt.Errorf("%s is %s, but the host's processor %s", setting, level, lacked)
	}
	return architecture, nil
}

// canonicalGOARM64 writes a GOARM64 level as one string per level (B120's fingerprint takes the
// string): its version, then ",lse" and ",crypto", each once, as Go reads them in any order and number.
func canonicalGOARM64(level string) string {
	version, suffixes, _ := strings.Cut(level, ",")
	features := strings.Split(suffixes, ",")
	for _, feature := range []string{"lse", "crypto"} {
		if slices.Contains(features, feature) {
			version += "," + feature
		}
	}
	if suffixes != "" && slices.ContainsFunc(features, func(feature string) bool { return feature != "lse" && feature != "crypto" }) {
		return level // not Go's: CheckArchitecture refuses it as written
	}
	return version
}

// processor is what the agent knows of its host's processor from x/sys/cpu: the highest GOAMD64
// level it runs, and on arm64 whether it has the LSE atomics and the crypto extensions.
type processor struct {
	amd64Level int
	atomics    bool
	crypto     bool
}

// lacks says what the processor lacks of a valid level, "" when it runs its binaries. On amd64
// every level is proven by its features; on arm64 only what x/sys/cpu reports: the LSE atomics of
// v8.1 and later (or ",lse") and the ",crypto" extensions. Higher arm64 levels claim more than it
// can see, which an operator sets only for a processor that has it.
func (p processor) lacks(goarch, level string) string {
	switch goarch {
	case "amd64":
		if int(level[1]-'0') > p.amd64Level {
			return fmt.Sprintf("supports v%d at most", p.amd64Level)
		}
	case "arm64":
		version, suffixes, _ := strings.Cut(level, ",")
		if (version != "v8.0" || strings.Contains(suffixes, "lse")) && !p.atomics {
			return "has no LSE atomics (v8.1)"
		}
		if strings.Contains(suffixes, "crypto") && !p.crypto {
			return "has no crypto extensions"
		}
	}
	return ""
}

// amd64LevelFeatures are the features Go's start check requires of each GOAMD64 level above v1, by
// level (runtime/asm_amd64.s, the x86-64 psABI levels); a level needs its own and every lower one's.
var amd64LevelFeatures = map[int][]string{
	2: {"CX16", "LAHF", "POPCNT", "SSE3", "SSE41", "SSE42", "SSSE3"},
	3: {"AVX", "AVX2", "BMI1", "BMI2", "F16C", "FMA", "LZCNT", "MOVBE", "OSXSAVE"},
	4: {"AVX512F", "AVX512BW", "AVX512CD", "AVX512DQ", "AVX512VL"},
}

// amd64LevelOf is the highest GOAMD64 level a processor with features runs.
func amd64LevelOf(features map[string]bool) int {
	level := 1
	for next := 2; next <= 4; next++ {
		for _, feature := range amd64LevelFeatures[next] {
			if !features[feature] {
				return level
			}
		}
		level = next
	}
	return level
}

// amd64Level is the highest GOAMD64 level this host's processor runs. x/sys/cpu reports AVX, AVX2
// and AVX-512 only with the operating system's support of their state, which is the start check's
// part about the system.
func amd64Level() int {
	host := cpu.X86
	return amd64LevelOf(map[string]bool{
		"CX16": host.HasCX16, "LAHF": host.HasLAHF, "POPCNT": host.HasPOPCNT, "SSE3": host.HasSSE3, "SSE41": host.HasSSE41, "SSE42": host.HasSSE42,
		"SSSE3": host.HasSSSE3, "AVX": host.HasAVX, "AVX2": host.HasAVX2, "BMI1": host.HasBMI1, "BMI2": host.HasBMI2, "F16C": host.HasF16C, "FMA": host.HasFMA,
		"LZCNT": host.HasLZCNT, "MOVBE": host.HasMOVBE, "OSXSAVE": host.HasOSXSAVE, "AVX512F": host.HasAVX512F, "AVX512BW": host.HasAVX512BW,
		"AVX512CD": host.HasAVX512CD, "AVX512DQ": host.HasAVX512DQ, "AVX512VL": host.HasAVX512VL,
	})
}
