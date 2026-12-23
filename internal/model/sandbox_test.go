package model_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestTheTerminationDecidesTheVerdict(t *testing.T) {
	t.Parallel()
	cases := []struct {
		termination model.Termination
		expected    model.Outcome
		decided     bool
	}{
		{termination: model.Termination{Kind: model.TerminationExited}, expected: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, decided: true},
		{termination: model.Termination{Kind: model.TerminationExited, ExitCode: 1}, expected: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"}, decided: true},
		{termination: model.Termination{Kind: model.TerminationTimedOut, ExitCode: 143}, expected: model.Outcome{Verdict: model.VerdictRed, TimedOut: true, Summary: "timed out after 90 s"}, decided: true},
		{termination: model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137}, expected: model.Errored("the sandbox was killed for memory"), decided: true},
		{termination: model.Termination{Kind: model.TerminationNotStarted, Detail: "no just"}, expected: model.Errored("the sandbox did not start: no just"), decided: true},
		{termination: model.Termination{Kind: model.TerminationLost, Detail: "gone"}, expected: model.Errored("the sandbox was lost: gone"), decided: true},
		{termination: model.Termination{Kind: model.TerminationCancelled}},
	}
	for _, testCase := range cases {
		outcome, decided := testCase.termination.Outcome(90 * time.Second)
		require.Equal(t, testCase.decided, decided, testCase.termination.Kind)
		require.Equal(t, testCase.expected, outcome, testCase.termination.Kind)
		if decided {
			_, err := model.Run{State: model.RunStateRunning}.Finished(outcome)
			require.NoError(t, err, "every decided outcome is one a run can finish with")
		}
	}
}

// A sandbox's tmpfs is at most half of its memory, whose limit its pages count against; 0 is none
// (B70, B90).
func TestASandboxsTmpfsFitsItsMemory(t *testing.T) {
	t.Parallel()
	require.NoError(t, model.CheckSandboxTmpfs(0, 1<<30))
	require.NoError(t, model.CheckSandboxTmpfs(1<<29, 1<<30), "half of the memory, the edge")
	require.Error(t, model.CheckSandboxTmpfs(1<<29+1, 1<<30))
	require.Error(t, model.CheckSandboxTmpfs(-1, 1<<30))
	require.NoError(t, model.CheckSandboxTmpfs(model.DefaultSandboxTmpfsMebibytes, 8192), "the defaults, in MiB")
	require.Equal(t, "rw,exec,nosuid,nodev,size=1024,mode=1777", model.SandboxTmpfsOptions(1024))
}

// The caches' layout on disk is pinned: a changed name of an image's caches would orphan every
// image cache of every server and agent at once, and start each one cold (B70).
func TestTheCachesLayoutIsPinned(t *testing.T) {
	t.Parallel()
	digest := "sha256:" + strings.Repeat("a", 64)
	project := uuid.MustParse("01a24a5b-38ea-7298-a3e8-e9a48644fe64")
	require.Equal(t, "9f447b1b473d359884f2b8541a1ad0b7d194ed59b79e8eee48047ec4830564fd", model.ImageCacheName(digest))
	require.Equal(t, filepath.FromSlash("/data/cache/01a24a5b-38ea-7298-a3e8-e9a48644fe64/images/9f447b1b473d359884f2b8541a1ad0b7d194ed59b79e8eee48047ec4830564fd/go-build"),
		model.CacheDirectory(filepath.FromSlash("/data/cache"), project, digest, model.Cache{Name: "go-build", PerImage: true}))
	require.Equal(t, filepath.FromSlash("/data/cache/01a24a5b-38ea-7298-a3e8-e9a48644fe64/go-mod"),
		model.CacheDirectory(filepath.FromSlash("/data/cache"), project, digest, model.Cache{Name: "go-mod"}))
}
