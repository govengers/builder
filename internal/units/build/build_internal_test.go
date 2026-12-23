package build

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/internal/units"
)

// A stopped build leaves the times of what it did and no report: its cut compiles are no failures.
func TestAStoppedBuildLeavesItsTimesAndNoReport(t *testing.T) {
	t.Parallel()
	directory, outputs := t.TempDir(), t.TempDir()
	toolchain := filepath.Join(directory, "go")
	// lists two packages, compiles the first at once and never ends the second
	testprocess.WriteExecutable(t, toolchain, `#!/bin/sh
for last; do :; done
[ "$1" = list ] && { echo '{"ImportPath":"example.com/m/a","Match":["./a"]}{"ImportPath":"example.com/m/b","Match":["./b"]}'; exit 0; }
[ "$last" = ./b ] && exec sleep 60
exit 0
`)
	plan := filepath.Join(directory, "plan.json")
	require.NoError(t, os.WriteFile(plan, []byte(`{"patterns":["./..."],"tags":[],"race":false,"candidates":["a","b"]}`), 0o600))
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()

	err := Run(ctx, Options{Workspace: directory, Plan: plan, Outputs: outputs, Go: toolchain})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoFileExists(t, filepath.Join(outputs, units.ReportName))
	times, err := os.ReadFile(filepath.Join(outputs, units.StepsName)) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	var steps units.BuildSteps
	require.NoError(t, json.Unmarshal(times, &steps))
	require.NotNil(t, steps.List)
	require.Greater(t, *steps.Compile, time.Second, "up to the stop")
}

// sideBySide builds the candidates with workers at once by a toolchain of this shell body, which
// reads the candidate as $last and the test's directory as $here, and answers the report and log.
func sideBySide(t *testing.T, workers int, body string, candidates ...string) ([]units.ReportEntry, string, string) {
	t.Helper()
	directory := t.TempDir()
	toolchain := filepath.Join(directory, "go")
	testprocess.WriteExecutable(t, toolchain, "#!/bin/sh\nfor last; do :; done\nhere='"+directory+"'\n"+body)
	said := &bytes.Buffer{}
	building := &job{options: Options{Workspace: directory, Outputs: t.TempDir(), Go: toolchain, Log: said}}
	listed := map[string]*listedPackage{}
	for _, candidate := range candidates {
		listed[candidate] = &listedPackage{ImportPath: "example.com/m/" + candidate}
	}
	report, err := building.compileAll(context.Background(), candidates, listed, workers, func() {})
	require.NoError(t, err)
	return report, said.String(), directory
}

// lines are the log's lines without their times.
func lines(said string) []string {
	return strings.Split(strings.TrimSpace(regexp.MustCompile(`: [0-9.]+m?s`).ReplaceAllString(said, "")), "\n")
}

// A tmpfs that holds one work directory and not two: the compile that found it taken fails, is
// done again alone and compiles. A failure of the tree's own fails both times.
func TestAFailureBesideOtherCompilesIsTriedAgainAlone(t *testing.T) {
	t.Parallel()
	report, said, directory := sideBySide(t, 2, `
case "$last" in
./full) # holds the room until ./starved has found it taken
	mkdir "$here/room" || exit 1
	until [ -e "$here/starved-failed" ]; do sleep 0.01; done
	rmdir "$here/room" ;;
./starved)
	until [ -d "$here/room" ] || [ -e "$here/starved-failed" ]; do sleep 0.01; done
	if mkdir "$here/room" 2>/dev/null; then rmdir "$here/room"; exit 0; fi
	: > "$here/starved-failed"; echo "write /tmp/go-build/x: no space left on device"; exit 1 ;;
./broken) echo x >> "$here/tries"; echo "broken.go: undefined: x"; exit 1 ;;
esac
`, "full", "starved", "broken", "fine")

	require.Equal(t, []string{units.StateCompiled, units.StateCompiled, units.StateFailed, units.StateCompiled},
		[]string{report[0].State, report[1].State, report[2].State, report[3].State})
	tries, err := os.ReadFile(filepath.Join(directory, "tries")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "x\nx\n", string(tries), "once beside the others, once alone")
	require.Equal(t, []string{
		"build: compiled full", "build: compiled starved, compiled again alone",
		"build: failed broken, compiled again alone", "build: compiled fine",
	}, lines(said), "in the candidates' order, also behind the ones done again")
}

// One after the other there are no neighbours: a failure is final.
func TestAFailureAloneIsNotTriedAgain(t *testing.T) {
	t.Parallel()
	_, said, directory := sideBySide(t, 1, `echo x >> "$here/tries"; exit 1`, "broken")

	tries, err := os.ReadFile(filepath.Join(directory, "tries")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "x\n", string(tries))
	require.Equal(t, []string{"build: failed broken"}, lines(said))
}

// The log reads in the candidates' order however the compiles finish.
func TestTheCompilesAreSaidInTheCandidatesOrder(t *testing.T) {
	t.Parallel()
	_, said, _ := sideBySide(t, 3, `[ "$last" = ./a ] && sleep 1; exit 0`, "a", "b", "c")

	require.Equal(t, []string{"build: compiled a", "build: compiled b", "build: compiled c"}, lines(said))
}

// A stop kills the go commands and the build answers at once. What a go command started itself the
// builder does not kill: it may hold the output open for waitDelay, and goes with the sandbox.
func TestAStopEndsTheBuildThoughAChildHoldsTheOutput(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	toolchain := filepath.Join(directory, "go")
	testprocess.WriteExecutable(t, toolchain, "#!/bin/sh\nsleep 30 &\nwait\n")
	building := &job{options: Options{Workspace: directory, Outputs: t.TempDir(), Go: toolchain, Log: io.Discard}}
	listed := map[string]*listedPackage{"a": {ImportPath: "example.com/m/a"}, "b": {ImportPath: "example.com/m/b"}}
	ctx, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	began := time.Now()

	_, err := building.compileAll(ctx, []string{"a", "b"}, listed, 2, func() {})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(began), waitDelay+5*time.Second)
}

// One candidate has no neighbour to blame, however many workers there are.
func TestASingleCandidateIsCompiledOnce(t *testing.T) {
	t.Parallel()
	report, said, directory := sideBySide(t, 4, `echo x >> "$here/tries"; exit 1`, "broken")

	require.Equal(t, units.StateFailed, report[0].State)
	require.Equal(t, []string{"build: failed broken"}, lines(said))
	tries, err := os.ReadFile(filepath.Join(directory, "tries")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "x\n", string(tries))
}
