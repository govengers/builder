package service_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// built hands the run of moduleTree to its build and ends it with report.
func (fixture *builtRun) built(report []units.ReportEntry, binaries []units.BuiltBinary) {
	t := fixture.t
	t.Helper()
	build, err := fixture.planner.BuildOf(t.Context(), *fixture.run())
	require.NoError(t, err)
	payload, err := json.Marshal(build)
	require.NoError(t, err)
	running, err := fixture.runs.Move(t.Context(), fixture.id, "assignRun", func(current model.Run) (model.Run, error) {
		return current.BuildAssigned(model.Take{Agent: fixture.agent, Session: fixture.session, Taken: time.Now(), WorkspaceCommit: fixture.commit}, payload)
	})
	require.NoError(t, err)
	encoded, err := json.Marshal(report)
	require.NoError(t, err)
	results, err := units.EncodeBuildResults(units.BuildResults{Report: encoded, Logs: []units.CompileLog{}, Binaries: binaries})
	require.NoError(t, err)
	fixture.finish(running.Assignment.ID, results)
}

// The packages a build leaves no unit of, without tests or excluded, stay counted in the run's
// summary, with units to run and with none (B120).
func TestTheSummaryCountsThePackagesThatAreNoUnit(t *testing.T) {
	t.Parallel()
	excluded := units.ReportEntry{Directory: "a", ImportPath: "example.com/shop/a", State: units.StateExcluded}

	nothing := newQueuedRun(t, moduleTree{})
	nothing.built([]units.ReportEntry{{Directory: ".", ImportPath: "example.com/shop", State: units.StateCompiled}, excluded}, []units.BuiltBinary{})
	require.Equal(t, "1 package without tests, 1 excluded", nothing.run().Summary)

	one := newQueuedRun(t, moduleTree{})
	binary := 0
	one.built([]units.ReportEntry{{Directory: ".", ImportPath: "example.com/shop", State: units.StateCompiled, Tests: true, Binary: &binary}, excluded},
		[]units.BuiltBinary{{Index: 0, SHA256: strings.Repeat("a", 64), Bytes: 1}})
	handed := one.next(1)
	require.Len(t, handed, 1)
	one.finish(handed[0].ID, passed(t))
	require.Equal(t, "1 unit green; 1 package excluded", one.run().Summary)
}
