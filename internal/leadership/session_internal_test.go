package leadership

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
)

// The sessions of the leader's own start with a bound on standing still inside a transaction, and
// with standbys one without it is refused.
func TestTheLeadersOwnSessionsEndWhenTheyStandStillInATransaction(t *testing.T) {
	t.Parallel()
	configuration, err := lockConfiguration("postgres://builder@db.example.com/builder?Idle_In_Transaction_Session_Timeout=0", "name")
	require.NoError(t, err)
	require.Equal(t, "10s", configuration.RuntimeParams["idle_in_transaction_session_timeout"])
	require.NotContains(t, configuration.RuntimeParams, "Idle_In_Transaction_Session_Timeout")

	leader := &Leader{options: Options{Standbys: true}}
	settings := repository.SessionSettings{ApplicationName: "name", ClientMinMessages: "warning", SynchronousCommit: "on", IdleInTransaction: "10s"}
	require.NoError(t, leader.admitsOwn(settings, "name"))
	settings.IdleInTransaction = "0"
	require.ErrorIs(t, leader.admitsOwn(settings, "name"), ErrSessionSettings)
}
