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

func TestTreeTotalsPlus(t *testing.T) {
	base := model.TreeTotals{Files: 5, Bytes: 50, Submodules: 1}

	require.Equal(t, model.TreeTotals{Files: 4, Bytes: 70, Submodules: 1}, base.Plus(model.TreeTotals{Files: -1, Bytes: 20}))
}
