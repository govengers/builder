package units_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

const reportModule = "example.com/m"

var reportPlan = units.Plan{Patterns: []string{"./..."}, Candidates: []string{".", "a", "b"}}

// validReport is a report the check takes whole: the root with its test binary, a without tests, b
// failed.
const validReport = `[
 {"directory":".","importPath":"example.com/m","state":"compiled","tests":true,"binary":0},
 {"directory":"a","importPath":"example.com/m/a","state":"compiled","tests":false,"binary":null},
 {"directory":"b","importPath":"example.com/m/b","state":"failed","tests":false,"binary":null}
]`

func reportNotices(checked []units.Checked) []string {
	answer := make([]string, len(checked))
	for position, one := range checked {
		answer[position] = one.Notice
		if one.Notice == "" {
			answer[position] = one.Entry.State
		}
	}
	return answer
}

// A report is the job's own word: every candidate needs exactly one validReport entry, else it is
// "the build did not report", never compiled (B120).
func TestACandidateWithoutOneValidEntryDidNotReport(t *testing.T) {
	t.Parallel()
	binaries := map[int]bool{0: true}
	root := func(entry string) string {
		return `[` + entry + `,
 {"directory":"a","importPath":"example.com/m/a","state":"compiled","tests":false,"binary":null},
 {"directory":"b","importPath":"example.com/m/b","state":"failed","tests":false,"binary":null}]`
	}
	for name, test := range map[string]struct {
		report   string
		binaries map[int]bool
		want     []string
	}{
		"validReport":                 {validReport, binaries, []string{"compiled", "compiled", "failed"}},
		"missing report":              {"", binaries, []string{units.NoReport, units.NoReport, units.NoReport}},
		"malformed report":            {"{", binaries, []string{units.NoReport, units.NoReport, units.NoReport}},
		"an object":                   {`{"directory":"."}`, binaries, []string{units.NoReport, units.NoReport, units.NoReport}},
		"trailing bytes":              {validReport + "x", binaries, []string{units.NoReport, units.NoReport, units.NoReport}},
		"missing entry":               {`[{"directory":"a","importPath":"example.com/m/a","state":"compiled","tests":false,"binary":null}]`, binaries, []string{units.NoReport, "compiled", units.NoReport}},
		"repeated entry":              {validReport[:len(validReport)-1] + `,{"directory":"a","importPath":"example.com/m/a","state":"compiled","tests":false,"binary":null}]`, binaries, []string{"compiled", units.NoReport, "failed"}},
		"repeated, one malformed":     {validReport[:len(validReport)-1] + `,{"directory":"a","importPath":"example.com/m/a","state":"compiled","tests":false}]`, binaries, []string{"compiled", units.NoReport, "failed"}},
		"field missing":               {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":true}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"unknown field":               {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":true,"binary":0,"x":1}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"null tests":                  {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":null,"binary":null}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"wrong type":                  {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":"yes","binary":0}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"unknown state":               {root(`{"directory":".","importPath":"example.com/m","state":"passed","tests":true,"binary":0}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"compiled with tests, no bin": {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":true,"binary":null}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"binary not a file":           {validReport, map[int]bool{}, []string{units.NoReport, "compiled", "failed"}},
		"another candidate's binary":  {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":true,"binary":1}`), map[int]bool{0: true, 1: true}, []string{units.NoReport, "compiled", "failed"}},
		"binary without tests":        {root(`{"directory":".","importPath":"example.com/m","state":"compiled","tests":false,"binary":0}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"failed with a binary":        {root(`{"directory":".","importPath":"example.com/m","state":"failed","tests":true,"binary":0}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"excluded with tests":         {root(`{"directory":".","importPath":"example.com/m","state":"excluded","tests":true,"binary":null}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"excluded":                    {root(`{"directory":".","importPath":"example.com/m","state":"excluded","tests":false,"binary":null}`), binaries, []string{"excluded", "compiled", "failed"}},
		"import path outside":         {root(`{"directory":".","importPath":"example.com/other","state":"compiled","tests":true,"binary":0}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"import path of another dir":  {root(`{"directory":".","importPath":"example.com/m/a","state":"compiled","tests":true,"binary":0}`), binaries, []string{units.NoReport, "compiled", "failed"}},
		"directory no candidate":      {root(`{"directory":"c","importPath":"example.com/m/c","state":"compiled","tests":false,"binary":null}`), binaries, []string{units.NoReport, "compiled", "failed"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.want, reportNotices(units.Check(reportPlan, reportModule, []byte(test.report), test.binaries)))
		})
	}
}

// The check answers in the plan's order with each candidate's entry.
func TestTheCheckAnswersInThePlansOrder(t *testing.T) {
	t.Parallel()
	checked := units.Check(reportPlan, reportModule, []byte(validReport), map[int]bool{0: true})
	require.Len(t, checked, 3)
	for position, candidate := range reportPlan.Candidates {
		require.Equal(t, candidate, checked[position].Candidate)
		require.Equal(t, candidate, checked[position].Entry.Directory)
	}
	require.Equal(t, 0, *checked[0].Entry.Binary)
}
