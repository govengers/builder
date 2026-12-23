package agent

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// A report never outgrows the leader's frame: past its bound the last projects are left out.
func TestAPoolReportIsCutAtItsByteBound(t *testing.T) {
	t.Parallel()
	projects := []protocol.PoolProject{}
	for range 4000 {
		projects = append(projects, protocol.PoolProject{Project: uuid.New(), Digests: map[string]string{strings.Repeat("a", 1000): digestOf("a")}})
	}

	kept := fitting(projects)

	encoded, err := json.Marshal(kept)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), poolReportBytes+1)
	require.Less(t, len(kept), len(projects))
	require.Greater(t, len(kept), 1000)
	require.Equal(t, projects[:len(kept)], kept, "the first ones")
	require.Equal(t, projects[:3], fitting(projects[:3]))
}
