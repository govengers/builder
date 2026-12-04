package service

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestTheOutcomeFileKeepsTheStages(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	ended := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	stages := model.Stages{CommandEnded: &ended, LogBytes: new(int64(42))}
	require.NoError(t, saveOutcome(directory, keptOutcome{Outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"}, Stages: &stages}))

	kept, found := loadOutcome(directory)
	require.True(t, found)
	require.Equal(t, model.VerdictRed, kept.Verdict)
	require.True(t, ended.Equal(*kept.stages().CommandEnded), "a crash between the file and the record keeps the measurements (B8, B66)")
	require.Equal(t, int64(42), *kept.stages().LogBytes)
}

func TestAnOutcomeFileOfAnEarlierServerReadsWithoutStages(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	// What a server before W7 wrote: model.Outcome's fields alone.
	written := `{"Verdict":"errored","ExitCode":null,"Summary":"the server restarted"}`
	require.NoError(t, os.WriteFile(filepath.Join(directory, outcomeFile), []byte(written), 0o600))
	kept, found := loadOutcome(directory)
	require.True(t, found)
	require.Equal(t, model.Errored("the server restarted"), kept.Outcome)
	require.Equal(t, model.Stages{}, kept.stages())
}
