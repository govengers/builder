package agent

import (
	"fmt"
	"runtime"
	"strings"

	"golang.org/x/sys/cpu"

	"github.com/govengers/builder/internal/agent/protocol"
)

// HostArchitecture is the architecture the agent's hello names (B130): its own GOARCH with the
// level goamd64 (UNIT_GOAMD64) or goarm64 (UNIT_GOARM64) sets, refused when Go does not accept the
// level or the host's processor cannot run binaries built for it, naming both.
func HostArchitecture(goamd64, goarm64 string) (protocol.Architecture, error) {
	return architectureOf(runtime.GOARCH, goamd64, goarm64, hostLacks)
}

// architectureOf is HostArchitecture on goarch, with lacks saying what the processor lacks of a
// level ("" when it runs it).
func architectureOf(goarch, goamd64, goarm64 string, lacks func(goarch, level string) string) (protocol.Architecture, error) {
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

// hostLacks says what this host's processor lacks of a valid level, "" when it runs its binaries.
// On amd64 every level is proven by its features; on arm64 only what x/sys/cpu reports: the LSE
// atomics of v8.1 and later (or ",lse") and the ",crypto" extensions. Higher arm64 levels claim
// more than it can see, which an operator sets only for a processor that has it.
func hostLacks(goarch, level string) string {
	switch goarch {
	case "amd64":
		if supported := amd64Level(); int(level[1]-'0') > supported {
			return fmt.Sprintf("supports v%d at most", supported)
		}
	case "arm64":
		version, suffixes, _ := strings.Cut(level, ",")
		if (version != "v8.0" || strings.Contains(suffixes, "lse")) && !cpu.ARM64.HasATOMICS {
			return "has no LSE atomics (v8.1)"
		}
		crypto := cpu.ARM64.HasAES && cpu.ARM64.HasPMULL && cpu.ARM64.HasSHA1 && cpu.ARM64.HasSHA2
		if strings.Contains(suffixes, "crypto") && !crypto {
			return "has no crypto extensions"
		}
	}
	return ""
}

// amd64Level is the highest GOAMD64 level this host's processor runs, by the features Go's
// toolchain requires of each (cmd/internal/objabi, the x86-64 psABI levels).
func amd64Level() int {
	features := cpu.X86
	level2 := features.HasCX16 && features.HasLAHF && features.HasPOPCNT && features.HasSSE3 && features.HasSSE41 && features.HasSSE42 &&
		features.HasSSSE3
	level3 := level2 && features.HasAVX && features.HasAVX2 && features.HasBMI1 && features.HasBMI2 && features.HasF16C && features.HasFMA &&
		features.HasLZCNT && features.HasMOVBE && features.HasOSXSAVE
	level4 := level3 && features.HasAVX512F && features.HasAVX512BW && features.HasAVX512CD && features.HasAVX512DQ && features.HasAVX512VL
	switch {
	case level4:
		return 4
	case level3:
		return 3
	case level2:
		return 2
	default:
		return 1
	}
}
