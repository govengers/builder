package leadership

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
)

// The start's look for the installation is tried again while the database is away or fails over,
// not after an answer that no later attempt changes.
func TestTheInstallationIsLookedForAgainWhileTheDatabaseFailsOver(t *testing.T) {
	t.Parallel()
	for _, again := range []error{
		errors.New("dial tcp 192.0.2.1:5432: i/o timeout"),
		fmt.Errorf("connect: %w", &pgconn.PgError{Code: "57P03"}),
		&pgconn.PgError{Code: "08006"},
		&pgconn.PgError{Code: "25006"},
		database.ErrCommitUnconfirmed,
	} {
		require.True(t, transient(again), again)
	}
	for _, final := range []error{&pgconn.PgError{Code: "42601"}, &pgconn.PgError{Code: "28P01"}, ErrSessionSettings, database.ErrQuietSession} {
		require.False(t, transient(final), final)
	}
}
