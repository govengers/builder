package controller_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// With standbys a reader may have read more of an ended log from the former leader than is here:
// it gets the line that says what is missing from where it stands, if anything is, and the end
// frame at its own count, never the final 1008; the file stays as it is (B163).
func TestAnOffsetBeyondAShortLogGetsTheLineAndTheEnd(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AgentStandbys: true})
	newProject(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	requested := requestRun(t, application, "builder")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")
	whole, last := dialLog(t, application, requested.ID, 0).readToEnd(t)
	length := int64(len(whole))
	kept := length / 2
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(requested.ID), kept))

	for _, offset := range []int64{0, kept, kept + 1, length, length + 100} {
		read, frame := dialLog(t, application, requested.ID, offset).readToEnd(t)

		want := ""
		if offset < kept {
			want = whole[offset:kept]
		}
		if from := max(offset, kept); from < length {
			want += fmt.Sprintf("\n[builder] %d bytes of this log are missing here\n", length-from)
		}
		require.Equal(t, want, read, "offset %d", offset)
		require.Equal(t, offset+int64(len(want)), frame.Offset, "offset %d", offset)
		require.Equal(t, last.Verdict, frame.Verdict)
	}
	information, err := os.Stat(application.Execution.Logs.Path(requested.ID))
	require.NoError(t, err)
	require.Equal(t, kept, information.Size())
}
