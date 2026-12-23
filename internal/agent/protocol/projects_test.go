package protocol_test

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

func TestAHellosProjectsAreProjectNames(t *testing.T) {
	t.Parallel()
	for _, projects := range []model.AgentProjects{nil, {"one", "two-2"}, {"One"}, {""}} {
		hello := protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Projects: projects,
			Architecture: protocol.Architecture{GoArch: "arm64", GoARM64: "v8.0"},
			Limits:       protocol.Limits{CPUs: 1, Memory: 1, Processes: 1},
		}
		encoded, err := json.Marshal(hello)
		require.NoError(t, err)
		var decoded protocol.Hello
		err = protocol.Decode(encoded, &decoded)
		if projects.Check() != nil {
			assert.ErrorContains(t, err, "projects", "%q", projects)
		} else {
			assert.NoError(t, err, "%q", projects)
		}
	}
}
