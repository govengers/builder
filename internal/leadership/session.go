package leadership

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// The lock session's settings (B81), exactly those proof 13 measured on the deployed host: the
// database's kernel declares a lost leader's connection dead 8 s after the last traffic the leader
// acknowledged (5 s idle, then three probes 1 s apart; unacknowledged data: the user timeout), and
// the check of the client's socket notices it within 1 s more, inside a query too, so the database
// ends the session within 10 s, not after the 2 hours of the defaults. The client's socket uses the
// same probes, so the leader learns of a database that vanished without a word within the same
// bound.
const (
	keepaliveIdle     = 5 * time.Second
	keepaliveInterval = 1 * time.Second
	keepaliveCount    = 3
	dialTimeout       = 10 * time.Second
)

// lockSettings are the runtime parameters of the lock session besides its application_name.
var lockSettings = map[string]string{
	"tcp_keepalives_idle":              "5",
	"tcp_keepalives_interval":          "1",
	"tcp_keepalives_count":             "3",
	"tcp_user_timeout":                 "8s",
	"client_connection_check_interval": "1s",
}

// idleInTransaction ends a session of the leader's own (lock, report, migrating) that stands still
// inside a transaction: a frozen process must not keep the leadership row locked (B162).
const idleInTransaction = "10s"

// errLockSessionGone is what the lock session's database answers once its one connection broke:
// it never opens a second one, which would hold no lock.
var errLockSessionGone = errors.New("the leader's lock session is gone")

// lockSession is the leader's connection of its own (B81): outside the pool, the one session the
// process holds before its drain. It is a database/sql handle of exactly one connection, so that
// goose migrates on it too; a broken connection is never replaced.
type lockSession struct {
	database *sql.DB
	instance time.Time // of the database, set where the session is judged (openLock)
	// over ends once the database was found to be another instance than this session's: what runs
	// on the session is cut by it (bound).
	over   context.Context //nolint:containedctx // the session's own lifetime: what runs on it is cut with it
	giveUp context.CancelFunc
}

// bound is ctx, cut once the session is given up.
func (s *lockSession) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.over, cancel)
	if s.givenUp() {
		cancel() // AfterFunc would only do it soon
	}
	return ctx, func() {
		stop()
		cancel()
	}
}

// givenUp says whether the database is another instance than the session's.
func (s *lockSession) givenUp() bool { return s.over.Err() != nil }

// lockConfiguration is the lock session's connection configuration: the server's database URL,
// its application_name, the settings above and a dialer with the same keepalive probes.
func lockConfiguration(databaseURL, applicationName string) (*pgx.ConnConfig, error) {
	configuration, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse the database URL: %w", err)
	}
	database.SetParameter(configuration, "application_name", applicationName)
	for name, value := range lockSettings {
		database.SetParameter(configuration, name, value)
	}
	database.SetParameter(configuration, "idle_in_transaction_session_timeout", idleInTransaction)
	dialer := lockDialer()
	configuration.DialFunc = dialer.DialContext
	database.WatchStatements(configuration, nil) // its raise must know a warned commit (B81)
	return configuration, nil
}

// lockDialer dials the lock session's socket with the keepalive probes of the database's side.
func lockDialer() *net.Dialer {
	return &net.Dialer{Timeout: dialTimeout, KeepAliveConfig: net.KeepAliveConfig{
		Enable: true, Idle: keepaliveIdle, Interval: keepaliveInterval, Count: keepaliveCount,
	}}
}

// openLockSession connects the lock session; the connection is opened by the first use.
func openLockSession(ctx context.Context, configuration *pgx.ConnConfig) (*lockSession, error) {
	database := sql.OpenDB(&onceConnector{Connector: stdlib.GetConnector(*configuration)})
	database.SetMaxOpenConns(1)
	database.SetMaxIdleConns(1)
	database.SetConnMaxLifetime(0)
	database.SetConnMaxIdleTime(0)
	session := &lockSession{database: database}
	session.over, session.giveUp = context.WithCancel(context.Background())
	if err := session.run(ctx, func(*pgx.Conn) error { return nil }); err != nil {
		return nil, errors.Join(fmt.Errorf("connect the leader's lock session: %w", err), session.close())
	}
	return session, nil
}

// run runs work on the lock session's one connection, which nothing else uses meanwhile.
func (s *lockSession) run(ctx context.Context, work func(connection *pgx.Conn) error) error {
	connection, err := s.database.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = connection.Close() }() // hands the one connection back to the handle, never closes it
	return connection.Raw(func(driverConnection any) error {
		connected, isPgx := driverConnection.(*stdlib.Conn)
		if !isPgx {
			return fmt.Errorf("the lock session's driver connection is a %T", driverConnection)
		}
		return work(connected.Conn())
	})
}

// ask is run whose error is errNoDatabase where the session was lost over it with no answer from
// the database: its connection is closed after work, whatever the error says, or was before.
func (s *lockSession) ask(ctx context.Context, work func(connection *pgx.Conn) error) error {
	lost := false
	err := s.run(ctx, func(connection *pgx.Conn) error {
		err := work(connection)
		lost = connection.IsClosed()
		return err
	})
	if err != nil && (lost || errors.Is(err, errLockSessionGone)) {
		return fmt.Errorf("%w: %w", errNoDatabase, err)
	}
	return err
}

// wait blocks until the lock session's connection breaks or ctx ends: the database's end of the
// session reaches it as an error at once, a vanished peer within the keepalive bound. No
// statement runs meanwhile (B1: an event, not a poll).
func (s *lockSession) wait(ctx context.Context) error {
	return s.run(ctx, func(connection *pgx.Conn) error {
		return connection.PgConn().WaitForNotification(ctx)
	})
}

// close ends the session; the database releases its lock with it.
func (s *lockSession) close() error {
	return s.database.Close()
}

// onceConnector opens one connection; a database/sql handle that lost it gets errLockSessionGone
// instead of a new session without the lock.
type onceConnector struct {
	driver.Connector
	used atomic.Bool
}

func (c *onceConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.used.Swap(true) {
		return nil, errLockSessionGone
	}
	return c.Connector.Connect(ctx)
}

// ErrLeaderRunning is a migration refused because a server leads the database: it migrates at its
// start, on its lock session.
var ErrLeaderRunning = errors.New("a builder server leads this database and migrates it at its start; stop it to migrate alone")

// MigrateAlone runs migrate on a session that holds the leader's lock (DAT-005: one serialisation
// for the server's migrations and cmd/migrate's), or refuses at once with ErrLeaderRunning while a
// server holds it. The session is named apart from every installation, so no drain ends it.
func MigrateAlone(ctx context.Context, databaseURL string, leadership *repository.LeadershipRepository, migrate func(ctx context.Context, database *sql.DB) error) error {
	configuration, err := lockConfiguration(databaseURL, migrateApplicationName)
	if err != nil {
		return err
	}
	session, err := openLockSession(ctx, configuration)
	if err != nil {
		return err
	}
	defer func() { _ = session.close() }() // releases the lock with the session
	err = session.run(ctx, func(connection *pgx.Conn) error {
		settings, err := leadership.Settings(ctx, connection)
		if err == nil {
			err = database.RefuseQuiet(settings.ClientMinMessages)
		}
		if err != nil {
			return err
		}
		taken, err := leadership.TryLock(ctx, connection)
		if err == nil && !taken {
			err = ErrLeaderRunning
		}
		return err
	})
	if err != nil {
		return err
	}
	return migrate(ctx, session.database)
}

// migrateApplicationName names cmd/migrate's session.
const migrateApplicationName = "builder-migrate"
