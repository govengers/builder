//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The command writes nothing from before the leader is killed until the new leader has served
// its log: no frame of the agent shows the new leader what it lacks, so it has to ask for it.
func TestTakeoverKeepsAQuietRunsLogWhole(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	command.quiet = true
	installed := startInstallation(t, command.recipe("count"), recipe("green", 60, "true"))
	_, epoch := leading(t, installed.leader)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)

	fault := time.Now()
	require.NoError(t, installed.leader.process.Process.Kill())
	<-installed.leader.exited
	*installed.leader.exit = nil // killed on purpose
	raised, led := installed.requireTakeover(t, fault, killedTakeover, epoch)
	installed.agent.requireBack(t, comeback{"the agent", fault, led, killedAgentBack, installed.standby, raised})
	served := installed.follow(t, run, command.prefix())
	served.awaitMarker(t)
	require.Equal(t, command.prefix(), served.text(), "the new leader serves what was written")
	command.release(t)
	installed.requireSound(t, run, command, followed)
}
