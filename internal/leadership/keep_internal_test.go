package leadership

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// A lock session given up for another instance is closed, not kept, and keep says so.
func TestAGivenUpLockSessionIsNotKept(t *testing.T) {
	t.Parallel()
	leader := &Leader{}
	database, err := sql.Open("pgx", "")
	require.NoError(t, err)
	session := &lockSession{database: database}
	session.over, session.giveUp = context.WithCancel(t.Context())
	session.giveUp()

	require.False(t, leader.keep(session))
	require.Nil(t, leader.kept)
}
