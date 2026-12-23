package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A run's intake has one retry: whoever asks for another while it runs, a resume's reconciliation
// after a pause it outlived among them, leaves the run to it (B143).
func TestARunsIntakeHasOneRetry(t *testing.T) {
	t.Parallel()
	dispatcher, run := &Dispatcher{}, uuid.New()

	require.True(t, dispatcher.own(run))
	require.False(t, dispatcher.own(run))
	require.True(t, dispatcher.own(uuid.New()), "another run has its own")

	require.True(t, dispatcher.disown(run), "it was asked for while it ran")
	require.True(t, dispatcher.own(run))
	require.False(t, dispatcher.disown(run), "the note went with the retry that was over")
}
