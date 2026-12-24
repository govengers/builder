package service

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A part that moved says so on its line of the split run's log (B176).
func TestAMovedPartSaysSoOnItsLine(t *testing.T) {
	t.Parallel()
	part := model.Run{
		Part: "unit", State: model.RunStateFinished, Verdict: model.VerdictGreen,
		Assignment: &model.Assignment{Moved: &model.Moved{Name: "agent-1", Reason: "no network"}},
	}
	require.Contains(t, partLine(part), ", moved from agent-1: no network\n")
}
