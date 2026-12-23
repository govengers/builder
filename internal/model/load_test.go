package model_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// An agent's load is numbers only (B133): none is nil, a number the server does not know is left
// out, a negative or absurd one is refused.
func TestAnAgentsLoadIsParsed(t *testing.T) {
	t.Parallel()
	for _, none := range []string{"", "null"} {
		load, err := model.ParseLoad([]byte(none))
		require.NoError(t, err)
		require.Nil(t, load)
	}
	load, err := model.ParseLoad([]byte(`{"usageUsec":5,"neighbours":0,"cpuLimit":1.5,"newer":7}`))
	require.NoError(t, err)
	require.Equal(t, &model.Load{UsageMicros: new(int64(5)), Neighbours: new(int64(0)), CPULimit: new(1.5)}, load)
	for _, refused := range []string{
		`{"usageUsec":-1}`, `{"throttledUsec":999999999999999999}`, `{"neighbours":100001}`, `{"memoryPeakBytes":-5}`,
		`{"cpuLimit":-1}`, `{"cpuLimit":5000}`, `{"periods":"7"}`, `{"ioSomeUsec":1.5}`, `[1]`,
	} {
		_, err := model.ParseLoad([]byte(refused))
		require.Error(t, err, refused)
	}
}
