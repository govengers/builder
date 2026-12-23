package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// LeadershipRepository reads and writes the row that binds the database to one installation, and
// the sessions of that installation (design B81). Every method runs on the leader's lock
// connection, which is the only one the process holds before its drain; nothing here uses a pool.
type LeadershipRepository struct{}

// NewLeadershipRepository has no dependencies: the connection comes with each call.
func NewLeadershipRepository() *LeadershipRepository {
	return &LeadershipRepository{}
}

// LeaderLockKey is the leader's session advisory lock, one fixed key per database: "builder" in
// ASCII (B81). cmd/migrate takes it too.
const LeaderLockKey int64 = 0x6275696c646572

// ErrNoLeadership is a database whose leadership row does not exist yet: nobody led it.
var ErrNoLeadership = errors.New("no installation leads the database yet")

// Lock takes the leader's session advisory lock on connection, waiting for the session that
// holds it until ctx ends.
func (r *LeadershipRepository) Lock(ctx context.Context, connection *pgx.Conn, key int64) error {
	if err := sqlc.New(connection).LockLeadership(ctx, key); err != nil {
		return fmt.Errorf("take the leader's lock: %w", mapError(err))
	}
	return nil
}

// TryLock takes the leader's lock on connection unless another session holds it, and answers
// whether it took it.
func (r *LeadershipRepository) TryLock(ctx context.Context, connection *pgx.Conn) (bool, error) {
	taken, err := sqlc.New(connection).TryLockLeadership(ctx, LeaderLockKey)
	if err != nil {
		return false, fmt.Errorf("try the leader's lock: %w", mapError(err))
	}
	return taken, nil
}

// Owner answers the installation and the epoch of the row, or ErrNoLeadership when the table or
// its row does not exist yet: it reads before the migrations ran.
func (r *LeadershipRepository) Owner(ctx context.Context, connection *pgx.Conn) (uuid.UUID, int64, error) {
	queries := sqlc.New(connection)
	present, err := queries.LeadershipTableExists(ctx)
	if err != nil {
		return uuid.Nil, 0, fmt.Errorf("read the leadership: %w", mapError(err))
	}
	if !present {
		return uuid.Nil, 0, ErrNoLeadership
	}
	row, err := queries.GetLeadership(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, 0, ErrNoLeadership
	}
	if err != nil {
		return uuid.Nil, 0, fmt.Errorf("read the leadership: %w", mapError(err))
	}
	return row.InstallationID, row.Epoch, nil
}

// SessionSettings are the effective settings of a session that the leadership stands on.
type SessionSettings struct {
	ApplicationName   string
	ClientMinMessages string
	SynchronousCommit string
}

// Admission answers, on a session of the pool, the row's epoch, which proves that no other
// process led since its own began to (B161), and the session's settings, in one query. The session
// keeps its synchronous_commit from here on, whatever the server's configuration becomes.
func (r *LeadershipRepository) Admission(ctx context.Context, connection *pgx.Conn) (int64, SessionSettings, error) {
	row, err := sqlc.New(connection).GetAdmission(ctx)
	if err != nil {
		return 0, SessionSettings{}, fmt.Errorf("read the epoch: %w", mapError(err))
	}
	return row.Epoch, SessionSettings{
		ApplicationName: row.ApplicationName, ClientMinMessages: row.ClientMinMessages, SynchronousCommit: row.SynchronousCommit,
	}, nil
}

// Settings answers the settings of connection's session, which keeps its synchronous_commit as
// after Admission.
func (r *LeadershipRepository) Settings(ctx context.Context, connection *pgx.Conn) (SessionSettings, error) {
	row, err := sqlc.New(connection).GetSessionSettings(ctx)
	if err != nil {
		return SessionSettings{}, fmt.Errorf("read the session's settings: %w", mapError(err))
	}
	return SessionSettings(row), nil
}

// Raise writes the row of installation if there is none and raises its epoch, in one
// transaction, and answers the new epoch; a row of another installation stays as it is and
// answers ErrForeignLeadership. A raise answered with a warning is no raise: the drain, and so
// the leadership, stands on a committed one (B161).
func (r *LeadershipRepository) Raise(ctx context.Context, connection *pgx.Conn, installation uuid.UUID) (int64, error) {
	var epoch int64
	err := database.InTransaction(ctx, connection, func(transaction pgx.Tx) error {
		queries := sqlc.New(transaction)
		if _, err := queries.InsertLeadership(ctx, installation); err != nil {
			return err
		}
		var err error
		epoch, err = queries.RaiseLeadershipEpoch(ctx, installation)
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("raise the epoch: the row belongs to another installation: %w", ErrForeignLeadership)
	}
	if err != nil {
		return 0, fmt.Errorf("raise the epoch: %w", mapError(err))
	}
	return epoch, nil
}

// ErrForeignLeadership is a leadership row of another installation than the caller's.
var ErrForeignLeadership = errors.New("the database belongs to another installation")

// Sessions is what a drain found: the sessions it ended and those that did not end in time.
type Sessions struct {
	Ended    int
	Unended  int
	Survived int64 // sessions of the installation still there when the drain checked once more
}

// Drain ends every session whose application_name begins with prefix, except the one of
// connection itself (the lock session), each call waiting up to timeout for the backend's end,
// then counts once more what is left.
func (r *LeadershipRepository) Drain(ctx context.Context, connection *pgx.Conn, prefix string, timeout time.Duration) (Sessions, error) {
	queries := sqlc.New(connection)
	rows, err := queries.TerminateInstallationSessions(ctx, sqlc.TerminateInstallationSessionsParams{
		TimeoutMilliseconds: timeout.Milliseconds(), SessionPrefix: prefix,
	})
	if err != nil {
		return Sessions{}, fmt.Errorf("end the installation's sessions: %w", mapError(err))
	}
	var found Sessions
	for _, row := range rows {
		if row.Terminated {
			found.Ended++
		} else {
			found.Unended++
		}
	}
	found.Survived, err = queries.CountInstallationSessions(ctx, prefix)
	if err != nil {
		return found, fmt.Errorf("count the installation's sessions: %w", mapError(err))
	}
	return found, nil
}
