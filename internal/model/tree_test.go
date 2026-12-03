package model_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestTreeBoundsCheck(t *testing.T) {
	bounds := model.TreeBounds{MaximumFiles: 10, MaximumBytes: 100}
	testCases := []struct {
		name   string
		totals model.TreeTotals
		want   error
	}{
		{name: "within", totals: model.TreeTotals{Files: 10, Bytes: 100}},
		{name: "empty", totals: model.TreeTotals{}},
		{name: "one file too many", totals: model.TreeTotals{Files: 11, Bytes: 1}, want: model.ErrWorkspaceTooLarge},
		{name: "one byte too many", totals: model.TreeTotals{Files: 1, Bytes: 101}, want: model.ErrWorkspaceTooLarge},
		{name: "a submodule within the bounds", totals: model.TreeTotals{Files: 1, Submodules: 1}, want: model.ErrSubmodules},
		{name: "a submodule over the bounds", totals: model.TreeTotals{Files: 11, Bytes: 101, Submodules: 1}, want: model.ErrSubmodules},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := bounds.Check(testCase.totals)
			if testCase.want == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, testCase.want)
		})
	}
}

func TestTreeBoundsCutNamesTheBoundPassed(t *testing.T) {
	t.Parallel()
	bounds := model.TreeBounds{MaximumFiles: 10, MaximumBytes: 100}
	require.False(t, bounds.Passed(model.TreeTotals{Files: 10, Bytes: 100}))
	testCases := []struct {
		name   string
		totals model.TreeTotals
		want   string
	}{
		{name: "files", totals: model.TreeTotals{Files: 11}, want: "the tree is larger than a workspace may be: more than 10 files, at most 10 files of 100 bytes"},
		{name: "bytes", totals: model.TreeTotals{Files: 2, Bytes: 101}, want: "the tree is larger than a workspace may be: more than 100 bytes, at most 10 files of 100 bytes"},
		{name: "a submodule", totals: model.TreeTotals{Files: 1, Submodules: 1}, want: model.ErrSubmodules.Error()},
	}
	for _, testCase := range testCases {
		require.True(t, bounds.Passed(testCase.totals), testCase.name)
		err := bounds.Cut(testCase.totals)
		require.True(t, model.Refused(err), testCase.name)
		require.EqualError(t, err, testCase.want, testCase.name)
	}
}

func TestTreeTotalsPlus(t *testing.T) {
	base := model.TreeTotals{Files: 5, Bytes: 50, Submodules: 1}

	require.Equal(t, model.TreeTotals{Files: 4, Bytes: 70, Submodules: 1}, base.Plus(model.TreeTotals{Files: -1, Bytes: 20}))
}

func TestTreeBoundsStructuralBounds(t *testing.T) {
	t.Parallel()
	bounds := model.TreeBounds{MaximumFiles: 200_000, MaximumBytes: 100}
	require.Equal(t, int64(400_000), bounds.MaximumEntries())
	require.Equal(t, int64(400_000*model.AverageEntryBytes), bounds.MaximumTreeObjectBytes())
	require.Equal(t, int64(model.MinimumTreeObjectBytes), model.TreeBounds{MaximumFiles: 2, MaximumBytes: 1}.MaximumTreeObjectBytes(), "a small bound still takes long names")
	for _, refusal := range []error{bounds.CutEntries(), bounds.CutTreeObject(1 << 30), model.CutName()} {
		require.True(t, model.Refused(refusal))
		require.ErrorIs(t, refusal, model.ErrWorkspaceTooLarge)
	}
	require.EqualError(t, bounds.CutEntries(), "the tree is larger than a workspace may be: more than 400000 files and directories, at most 200000 files of 100 bytes")
}
