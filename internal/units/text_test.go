package units_test

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

// A unit's test2json stream turns back into the plain text go test -v prints, whatever pieces the
// runner relays it in, and a test's own marker and escape bytes stay its own.
func TestATestStreamTurnsBackIntoText(t *testing.T) {
	t.Parallel()
	stream := "\x16=== RUN   TestA\nhello \x1b\x16 and \x1b\x1b\n\x0f    a_test.go:9: wrong\n\x0e\x16--- FAIL: TestA (0.00s)\n\x16FAIL\n"
	want := "=== RUN   TestA\nhello \x16 and \x1b\n    a_test.go:9: wrong\n--- FAIL: TestA (0.00s)\nFAIL\n"
	whole := units.Text{}
	require.Equal(t, want, string(whole.Convert([]byte(stream))))
	for cut := range len(stream) {
		pieces := units.Text{}
		text := string(pieces.Convert([]byte(stream[:cut]))) + string(pieces.Convert([]byte(stream[cut:])))
		require.Equal(t, want, text, "cut at %d", cut)
	}
}

// The text of a real binary's stream holds every line it printed, without a marker: the layout of
// test2json mode (subtests unindented, `=== NAME` lines), which go test -json's Output carries too.
func TestATestStreamsTextHoldsEveryLineWithoutAMarker(t *testing.T) {
	t.Parallel()
	command := exec.CommandContext(t.Context(), evidenceBinary(t), "-test.v=test2json", "-test.run=^TestPass$|^TestSkip$|^TestFail$")
	command.Env = os.Environ()
	stream, _ := command.CombinedOutput()
	require.Contains(t, string(stream), "\x16", "a stream of test2json mode")
	converted := units.Text{}
	text := string(converted.Convert(stream))
	require.NotContains(t, text, "\x16")
	for _, line := range []string{"=== RUN   TestPass/sub", "--- PASS: TestPass (", "evidence_test.go:29: skipped", "--- SKIP: TestSkip (", "--- FAIL: TestFail (", "\nFAIL\n"} {
		require.Contains(t, text, line)
	}
}
