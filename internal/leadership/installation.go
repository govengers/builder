package leadership

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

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
	Emitter     wideevent.Emitter // told why the server still looks
	Held        uuid.UUID         // the data directory's id, uuid.Nil without one: another installation's is refused
}

// Installation answers the id of the database's installation, for servers that have a data
// directory each (B160): the row decides. A database without one gets the candidate from whoever
// holds the leader's lock for it, so two first servers never keep two ids; while another holds
// the lock and no row is there yet, it looks again. A directory that holds another
// installation's id is refused with ErrForeignInstallation, before anything is written.
func Installation(ctx context.Context, options *SettleOptions) (uuid.UUID, error) {
	configuration, err := lockConfiguration(options.DatabaseURL, installationApplicationName)
	if err != nil {
		return uuid.Nil, err
	}
	dialBound(configuration, defaultTiming.Dial)
	waiting := reasons{emitter: options.Emitter, name: "leadership.installation"}
	for {
		settled, err := settleOnce(ctx, configuration, options)
		switch {
		case err == nil && settled != uuid.Nil:
			return settled, nil
		case err != nil && !transient(err):
			return uuid.Nil, err
		case err != nil:
			waiting.say(ctx, err)
		}
		if ended := sleep(ctx, time.Second); ended != nil {
			return uuid.Nil, errors.Join(ended, err)
		}
	}
}

// settleOnce is one look on a session of its own, whose end releases the lock.
func settleOnce(ctx context.Context, configuration *pgx.ConnConfig, options *SettleOptions) (uuid.UUID, error) {
	var session *lockSession
	err := within(ctx, defaultTiming.LookBound, func(ctx context.Context) (err error) {
		session, err = openLockSession(ctx, configuration)
		return err
	})
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = session.close() }()
	owner, err := settle(ctx, session, options)
	if err != nil || owner == uuid.Nil {
		return uuid.Nil, err
	}
	if options.Held != uuid.Nil && owner != options.Held {
		return uuid.Nil, fmt.Errorf("the database belongs to installation %s, the data directory to %s: %w",
			owner, options.Held, ErrForeignInstallation)
	}
	// The row may be read from a commit the second instance never got, warned or of unknown
	// outcome: one confirmed behind it shows that it did (B160).
	err = within(ctx, defaultTiming.ConfirmBound, func(ctx context.Context) error {
		return session.run(ctx, func(connection *pgx.Conn) error { return options.Repository.Replicate(ctx, connection) })
	})
	if err != nil {
		return uuid.Nil, fmt.Errorf("confirm the installation's row: %w", err)
	}
	return owner, nil
}

// within runs work under bound: a look, which the dial's bound does not cover, or a commit.
func within(ctx context.Context, bound time.Duration, work func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	return work(ctx)
}

// transient says whether another attempt may answer where this one failed: the database was not
// there, or it was failing over (its connections refused or ended, a standby that takes no write).
func transient(err error) bool {
	if errors.Is(err, ErrForeignInstallation) {
		return false
	}
	if errors.Is(err, ErrSessionSettings) || errors.Is(err, database.ErrQuietSession) || errors.Is(err, database.ErrCommitUnconfirmed) {
		return errors.Is(err, database.ErrCommitUnconfirmed)
	}
	var answered *pgconn.PgError
	if !errors.As(err, &answered) {
		return true // no answer of the database: the network, a timeout, a lost connection
	}
	return strings.HasPrefix(answered.Code, "08") || strings.HasPrefix(answered.Code, "57P") || answered.Code == "25006"
}

// settle is one look: the row's id, or uuid.Nil while another session holds the lock of a
// database without a row. The reads and the founding each have their bound, the migration none.
func settle(ctx context.Context, session *lockSession, options *SettleOptions) (uuid.UUID, error) {
	var owner uuid.UUID
	var taken bool
	err := within(ctx, defaultTiming.LookBound, func(ctx context.Context) error {
		return session.run(ctx, func(connection *pgx.Conn) (err error) {
			owner, taken, err = lookUp(ctx, connection, options.Repository)
			return err
		})
	})
	if err != nil || owner != uuid.Nil || !taken {
		return owner, err
	}
	if err := options.Migrate(ctx, session.database); err != nil {
		return uuid.Nil, err
	}
	err = within(ctx, defaultTiming.ConfirmBound, func(ctx context.Context) error {
		return session.run(ctx, func(connection *pgx.Conn) (err error) {
			if err := options.Repository.Found(ctx, connection, options.Candidate); err != nil {
				return fmt.Errorf("found the installation: %w", err)
			}
			return nil
		})
	})
	if err != nil {
		return uuid.Nil, err
	}
	// A look of its own, not what the commit left of its bound.
	err = within(ctx, defaultTiming.LookBound, func(ctx context.Context) error {
		return session.run(ctx, func(connection *pgx.Conn) (err error) {
			owner, err = ownerOf(ctx, connection, options.Repository)
			return err
		})
	})
	return owner, err
}

// lookUp reads the row's id; without a row it takes the leader's lock, if it is free, to found one.
func lookUp(ctx context.Context, connection *pgx.Conn, records *repository.LeadershipRepository) (owner uuid.UUID, taken bool, err error) {
	settings, err := records.Settings(ctx, connection)
	if err == nil {
		// a row this session writes or confirms must outlast a failover
		err = errors.Join(database.RefuseQuiet(settings.ClientMinMessages), replicated(settings))
	}
	if err == nil {
		owner, err = ownerOf(ctx, connection, records)
	}
	if err != nil || owner != uuid.Nil {
		return owner, false, err
	}
	taken, err = records.TryLock(ctx, connection)
	if err != nil || !taken {
		return uuid.Nil, false, err
	}
	owner, err = ownerOf(ctx, connection, records) // another may have written it before the lock
	return owner, true, err
}

// ownerOf is the row's id, uuid.Nil without a row.
func ownerOf(ctx context.Context, connection *pgx.Conn, records *repository.LeadershipRepository) (uuid.UUID, error) {
	owner, _, err := records.Owner(ctx, connection)
	if errors.Is(err, repository.ErrNoLeadership) {
		return uuid.Nil, nil
	}
	return owner, err
}
