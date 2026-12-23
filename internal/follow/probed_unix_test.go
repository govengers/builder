//go:build linux || darwin

package follow_test

import (
	"bytes"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/serverconn/serverconntest"
	"github.com/stretchr/testify/require"
)

// The log's connection is one that notices a silent server (B164).
func TestTheFollowersConnectionIsProbed(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0)})
	})
	ctx, connections := serverconntest.Watch(t.Context())

	_, err := newFollower(t, server).Follow(ctx, runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	connections.Require(t, true)
}
