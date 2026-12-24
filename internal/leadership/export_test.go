package leadership

import (
	"context"
	"errors"
	"net"

	"github.com/jackc/pgx/v5"
)

// LockSessionSettings opens a lock session as a leader of the database at databaseURL does and
// answers what the database shows for each named setting on it.
func LockSessionSettings(ctx context.Context, databaseURL string, names []string) (map[string]string, error) {
	configuration, err := lockConfiguration(databaseURL, "builder-test")
	if err != nil {
		return nil, err
	}
	session, err := openLockSession(ctx, configuration)
	if err != nil {
		return nil, err
	}
	defer func() { _ = session.close() }()
	shown := map[string]string{}
	err = session.run(ctx, func(connection *pgx.Conn) error {
		for _, name := range names {
			var value string
			if err := connection.QueryRow(ctx, "SELECT current_setting($1)", name).Scan(&value); err != nil {
				return err
			}
			shown[name] = value
		}
		return nil
	})
	return shown, err
}

// TakeAfterDepose takes a lock session for a leader that was given up meanwhile, as the end of a resume
// does, and answers whether that admitted it.
func TakeAfterDepose(ctx context.Context, leader *Leader) (admitted bool, err error) {
	session, err := leader.openLock(ctx)
	if err != nil {
		return false, err
	}
	leader.Depose(errors.New("another server leads"))
	leader.own(drained{session: session})
	defer leader.disown()
	return leader.isAdmitted(), nil
}

// LockKeepAlive is the keepalive configuration of the lock session's client socket.
func LockKeepAlive() net.KeepAliveConfig {
	return lockDialer().KeepAliveConfig
}
