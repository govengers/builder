package controller

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The most a project's images take of an agent's pool report (B135) leaves the frame room for the
// projects B135 says it does.
func TestThePoolReportOfTheLargestProjectsStaysBelowTheReadLimit(t *testing.T) {
	t.Parallel()
	for name, filler := range map[string]struct {
		reference string
		projects  int
	}{
		"ordinary references of 100 bytes":                 {strings.Repeat("a", 100), 1000},
		"the longest references at their longest encoding": {strings.Repeat("\x01", 255), 300},
	} {
		digests := map[string]string{}
		for index := range model.MaximumImages {
			reference := fmt.Sprintf("%d%s", index, filler.reference[1:])
			digests[reference] = "sha256:" + strings.Repeat("f", 64)
		}
		report := protocol.Pool{Type: protocol.TypePool, Generation: 1}
		for range filler.projects {
			report.Projects = append(report.Projects, protocol.PoolProject{Project: uuid.New(), Digests: digests})
		}

		frame, err := json.Marshal(report)

		require.NoError(t, err)
		require.Less(t, len(frame), agentReadLimit, name)
	}
}
