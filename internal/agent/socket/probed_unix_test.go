//go:build linux || darwin

package socket_test

import (
	"testing"

	"github.com/govengers/builder/internal/serverconn/serverconntest"
)

// The socket's connection notices a silent server, and keeps one that reads slowly: its own
// heartbeat watches it (B164).
func TestTheSocketsConnectionIsProbed(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	ctx, connections := serverconntest.Watch(t.Context())

	side := runWithin(t, ctx, application.Server.URL, key, quick)

	<-side.welcomes
	connections.Require(t, false)
}
