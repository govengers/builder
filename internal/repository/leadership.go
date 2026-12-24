package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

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
	IdleInTransaction string // the settings of a session of the leader's own only
	// Instance is when the database server of the session started: another time is another instance.
	Instance time.Time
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
		Instance: row.Instance,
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

// Raise writes the row of installation if there is none and raises its epoch, each a statement
// of its own, so a process that stands still leaves the row unlocked, and answers the new epoch;
// a row of another installation stays as it is and answers ErrForeignLeadership. A raise answered
// with a warning is no raise: the drain, and so the leadership, stands on a committed one (B161).
func (r *LeadershipRepository) Raise(ctx context.Context, connection *pgx.Conn, installation uuid.UUID, process string) (int64, error) {
	queries := sqlc.New(connection)
	var epoch int64
	err := database.Confirmed(ctx, func(ctx context.Context) error {
		_, err := queries.InsertLeadership(ctx, installation)
		return err
	})
	if err == nil {
		err = database.Confirmed(ctx, func(ctx context.Context) (err error) {
			epoch, err = queries.RaiseLeadershipEpoch(ctx, sqlc.RaiseLeadershipEpochParams{InstallationID: installation, Process: &process})
			return err
		})
	}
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
// connection itself and those named as a lock or report session of the installation, whose names
// are spared bytes long (B165), each call waiting up to timeout for the backend's end,
// then counts once more what is left.
func (r *LeadershipRepository) Drain(ctx context.Context, connection *pgx.Conn, prefix string, spared int, timeout time.Duration) (Sessions, error) {
	queries := sqlc.New(connection)
	rows, err := queries.TerminateInstallationSessions(ctx, sqlc.TerminateInstallationSessionsParams{
		TimeoutMilliseconds: timeout.Milliseconds(), SessionPrefix: prefix, SparedLength: int32(spared), //nolint:gosec // G115: a name of at most 63 bytes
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
	found.Survived, err = queries.CountInstallationSessions(ctx, sqlc.CountInstallationSessionsParams{SessionPrefix: prefix, SparedLength: int32(spared)}) //nolint:gosec // G115: as above
	if err != nil {
		return found, fmt.Errorf("count the installation's sessions: %w", mapError(err))
	}
	return found, nil
}

// Named says whether the row has the columns that name the leading process: the migration that
// adds them ran.
func (r *LeadershipRepository) Named(ctx context.Context, connection *pgx.Conn) (bool, error) {
	present, err := sqlc.New(connection).LeadershipStandbyColumns(ctx)
	if err != nil {
		return false, fmt.Errorf("read the leadership: %w", mapError(err))
	}
	return present, nil
}

// ErrReplaced is a confirmation that found another leader in the row.
var ErrReplaced = errors.New("another server leads: the row holds its epoch or process")

// Confirm commits that process still leads under epoch (B162), and answers the database's time of
// it, or ErrReplaced.
func (r *LeadershipRepository) Confirm(ctx context.Context, connection *pgx.Conn, epoch int64, process string) (moment time.Time, err error) {
	err = database.Confirmed(ctx, func(ctx context.Context) (err error) {
		moment, err = sqlc.New(connection).ConfirmLeadership(ctx, sqlc.ConfirmLeadershipParams{Epoch: epoch, Process: &process})
		if errors.Is(err, pgx.ErrNoRows) {
			err = ErrReplaced
		}
		return err
	})
	return moment, err
}

// ProcessReport is a server process's own row.
type ProcessReport struct {
	Process string
	Address string // host:port where the other servers reach it, "" when it is not known
	Release string
	Schema  int64 // the newest migration of its release
	State   string
	Healthy bool // it could take over (B164), and a failing leader may hand over to it
}

// Report writes the process's own row and forgets those gone for a day, each a statement of its
// own: a standby never keeps a transaction open (B160). A warned commit is ErrCommitUnconfirmed.
func (r *LeadershipRepository) Report(ctx context.Context, connection *pgx.Conn, report ProcessReport) error {
	queries := sqlc.New(connection)
	err := database.Confirmed(ctx, func(ctx context.Context) error {
		return queries.ReportServerProcess(ctx, sqlc.ReportServerProcessParams{
			Process: report.Process, Address: report.Address, Release: report.Release, SchemaVersion: report.Schema,
			State: report.State, Healthy: report.Healthy,
		})
	})
	if err == nil {
		err = database.Confirmed(ctx, queries.DeleteGoneServerProcesses)
	}
	if err != nil {
		return fmt.Errorf("report the server process: %w", mapError(err))
	}
	return nil
}

// WarmStandbys counts the other servers that reported within stale that they could take over.
func (r *LeadershipRepository) WarmStandbys(ctx context.Context, connection *pgx.Conn, process string, stale time.Duration) (int64, error) {
	count, err := sqlc.New(connection).CountWarmStandbys(ctx, sqlc.CountWarmStandbysParams{Process: process, StaleSeconds: stale.Seconds()})
	if err != nil {
		return 0, fmt.Errorf("count the warm standbys: %w", mapError(err))
	}
	return count, nil
}

// Observation is what a standby sees of the leader: the backend that holds the lock and its
// application_name (0 and "" for a free lock), and the row.
type Observation struct {
	Holder      int32
	HolderName  string
	Epoch       int64
	Process     string
	ConfirmedAt time.Time // zero while this epoch has no confirmation
}

// Observe reads what a standby looks at.
func (r *LeadershipRepository) Observe(ctx context.Context, connection *pgx.Conn) (Observation, error) {
	row, err := sqlc.New(connection).ObserveLeader(ctx, LeaderLockKey)
	if err != nil {
		return Observation{}, fmt.Errorf("look at the leader: %w", mapError(err))
	}
	seen := Observation{Holder: row.Holder, HolderName: row.HolderName, Epoch: row.Epoch}
	if row.Process != nil {
		seen.Process = *row.Process
	}
	if row.ConfirmedAt != nil {
		seen.ConfirmedAt = *row.ConfirmedAt
	}
	return seen, nil
}

func confirmedAt(seen Observation) *time.Time {
	if seen.ConfirmedAt.IsZero() {
		return nil
	}
	return &seen.ConfirmedAt
}

// ClaimTimes bound the claims of forced takeovers: none within Cooldown of the last, unless nobody
// raised or confirmed since a claim that is older than Abandoned.
type ClaimTimes struct {
	Cooldown  time.Duration
	Abandoned time.Duration
}

// Claim marks a forced takeover of what was seen by process, as times allow; it answers whether
// this process won it.
func (r *LeadershipRepository) Claim(ctx context.Context, connection *pgx.Conn, seen Observation, process string, times ClaimTimes) (bool, error) {
	var rows int64
	err := database.Confirmed(ctx, func(ctx context.Context) (err error) {
		rows, err = sqlc.New(connection).ClaimForcedTakeover(ctx, sqlc.ClaimForcedTakeoverParams{
			Process: process, Epoch: seen.Epoch, ConfirmedAt: confirmedAt(seen),
			CooldownSeconds: times.Cooldown.Seconds(), AbandonedSeconds: times.Abandoned.Seconds(),
		})
		return err
	})
	return rows > 0 && err == nil, err
}

// Standbys are who a leader may hand over to: none within Cooldown of the last mark, only a
// server that reported within Fresh and is connected under SessionPrefix.
type Standbys struct {
	SessionPrefix string
	Cooldown      time.Duration
	Fresh         time.Duration
}

// LockHeld says whether a session holds the leader's lock.
func (r *LeadershipRepository) LockHeld(ctx context.Context, connection *pgx.Conn) (bool, error) {
	held, err := sqlc.New(connection).LeaderLockHeld(ctx, LeaderLockKey)
	if err != nil {
		return false, fmt.Errorf("look at the leader's lock: %w", mapError(err))
	}
	return held, nil
}

// ClaimHandover marks that the leader under epoch, process, hands over: only while another server
// reported that it is a healthy standby and whose lock session, named prefix + its process id +
// ":k", is connected, as times allow.
func (r *LeadershipRepository) ClaimHandover(ctx context.Context, connection *pgx.Conn, epoch int64, process string, standbys Standbys) (bool, error) {
	var rows int64
	err := database.Confirmed(ctx, func(ctx context.Context) (err error) {
		rows, err = sqlc.New(connection).ClaimHandover(ctx, sqlc.ClaimHandoverParams{
			Process: process, Epoch: epoch, SessionPrefix: standbys.SessionPrefix,
			CooldownSeconds: standbys.Cooldown.Seconds(), FreshSeconds: standbys.Fresh.Seconds(),
		})
		return err
	})
	return rows > 0 && err == nil, err
}

// End ends the lock session seen, while the row is as seen and, when claimed, the claim is
// process's; it answers whether it ended it.
func (r *LeadershipRepository) End(ctx context.Context, connection *pgx.Conn, seen Observation, claimed bool, process string) (bool, error) {
	ended, err := sqlc.New(connection).EndLeaderSession(ctx, sqlc.EndLeaderSessionParams{
		LockKey: LeaderLockKey, Holder: seen.Holder, Epoch: seen.Epoch, ConfirmedAt: confirmedAt(seen), Claimed: claimed, Process: process,
	})
	if err != nil {
		return false, fmt.Errorf("end the leader's session: %w", mapError(err))
	}
	return len(ended) > 0 && ended[0], nil
}

// Replicate commits the row unchanged: once it returns without error, what the database held of
// the row before is on the second instance too.
func (r *LeadershipRepository) Replicate(ctx context.Context, connection *pgx.Conn) error {
	err := database.Confirmed(ctx, sqlc.New(connection).ReplicateLeadership)
	if err != nil {
		return fmt.Errorf("replicate the leadership row: %w", mapError(err))
	}
	return nil
}

// Found writes the row of installation if there is none; a row that is there stays.
func (r *LeadershipRepository) Found(ctx context.Context, connection *pgx.Conn, installation uuid.UUID) error {
	err := database.Confirmed(ctx, func(ctx context.Context) error {
		_, err := sqlc.New(connection).InsertLeadership(ctx, installation)
		return err
	})
	if err != nil {
		return fmt.Errorf("write the leadership row: %w", mapError(err))
	}
	return nil
}

// LeaderView is who leads, as a standby's copies see it.
type LeaderView struct {
	// Held says that another process's session holds the leader's lock; without one nobody else
	// leads, whatever the row still says.
	Held bool
	// HeldByProcess says that the session holding it is the one of Process.
	HeldByProcess bool
	Epoch         int64
	Process       string
	// Address is where the leading process is reached, "" when it did not say.
	Address string
	// Now is the database's time.
	Now time.Time
}

// View reads who leads, for the process whose lock session is named ownLockSession;
// ErrNoLeadership for a database nobody led.
func (r *LeadershipRepository) View(ctx context.Context, connection *pgx.Conn, ownLockSession string) (LeaderView, error) {
	row, err := sqlc.New(connection).ViewLeader(ctx, sqlc.ViewLeaderParams{LockKey: LeaderLockKey, OwnLockSession: ownLockSession})
	// A database from before the columns of standbys was never led with them.
	var refused *pgconn.PgError
	before := errors.As(err, &refused) && (refused.Code == undefinedColumn || refused.Code == undefinedTable)
	if errors.Is(err, pgx.ErrNoRows) || before {
		return LeaderView{}, ErrNoLeadership
	}
	if err != nil {
		return LeaderView{}, fmt.Errorf("read who leads: %w", mapError(err))
	}
	view := LeaderView{Held: row.Held, HeldByProcess: row.HeldByProcess, Epoch: row.Epoch, Process: row.Process, Address: row.Address, Now: row.Now}
	return view, nil
}

// Peer is another server of the installation and where it is reached.
type Peer struct{ Process, Address string }

// Peers are the other servers that reported within the time given.
func (r *LeadershipRepository) Peers(ctx context.Context, connection *pgx.Conn, process string, within time.Duration) ([]Peer, error) {
	rows, err := sqlc.New(connection).ListServerPeers(ctx, sqlc.ListServerPeersParams{Process: process, WithinSeconds: within.Seconds()})
	if err != nil {
		return nil, fmt.Errorf("list the other servers: %w", mapError(err))
	}
	peers := make([]Peer, len(rows))
	for index, row := range rows {
		peers[index] = Peer(row)
	}
	return peers, nil
}
