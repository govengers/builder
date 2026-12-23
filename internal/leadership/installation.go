package leadership

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// installationApplicationName names the session that settles the installation's id: apart from
// every installation, so no drain ends it.
const installationApplicationName = "builder-installation"

// SettleOptions are what Installation needs. Candidate is the id the server's own directory holds,
// or a new one; it becomes the installation's only if the database has none yet.
type SettleOptions struct {
	DatabaseURL string
	Candidate   uuid.UUID
	Migrate     func(ctx context.Context, database *sql.DB) error
	Repository  *repository.LeadershipRepository
}

// Installation answers the id of the database's installation, for servers that have a data
// directory each (B160): the row decides. A database without one gets the candidate from whoever
// holds the leader's lock for it, so two first servers never keep two ids; while another holds
// the lock and no row is there yet, it looks again.
func Installation(ctx context.Context, options *SettleOptions) (uuid.UUID, error) {
	configuration, err := lockConfiguration(options.DatabaseURL, installationApplicationName)
	if err != nil {
		return uuid.Nil, err
	}
	session, err := openLockSession(ctx, configuration)
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = session.close() }() // releases the lock with the session
	for {
		settled, err := settle(ctx, session, options)
		if err != nil || settled != uuid.Nil {
			return settled, err
		}
		if err := sleep(ctx, time.Second); err != nil {
			return uuid.Nil, err
		}
	}
}

// settle is one look: the row's id, or uuid.Nil while another session holds the lock of a
// database without a row.
func settle(ctx context.Context, session *lockSession, options *SettleOptions) (uuid.UUID, error) {
	var owner uuid.UUID
	read := func(connection *pgx.Conn) error {
		found, _, err := options.Repository.Owner(ctx, connection)
		if errors.Is(err, repository.ErrNoLeadership) {
			return nil
		}
		owner = found
		return err
	}
	var taken bool
	err := session.run(ctx, func(connection *pgx.Conn) error {
		if err := read(connection); err != nil || owner != uuid.Nil {
			return err
		}
		settings, err := options.Repository.Settings(ctx, connection)
		if err == nil {
			// the row this session may write must outlast a failover
			err = errors.Join(database.RefuseQuiet(settings.ClientMinMessages), replicated(settings))
		}
		if err == nil {
			taken, err = options.Repository.TryLock(ctx, connection)
		}
		if err != nil || !taken {
			return err
		}
		return read(connection) // another may have written it before the lock
	})
	if err != nil || owner != uuid.Nil || !taken {
		return owner, err
	}
	if err := options.Migrate(ctx, session.database); err != nil {
		return uuid.Nil, err
	}
	err = session.run(ctx, func(connection *pgx.Conn) error {
		if err := options.Repository.Found(ctx, connection, options.Candidate); err != nil {
			return fmt.Errorf("found the installation: %w", err)
		}
		return read(connection)
	})
	return owner, err
}
