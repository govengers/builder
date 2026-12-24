package leadership

import (
	"context"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
)

// With standbys the application_name of a session ends in its role (B165): none for a session
// that may write the record as a leader (the pool's, the change feeds'), lockRole for a lock
// session, reportRole for a report session. A new leader ends every session of its installation
// but the latter two: a lock session writes only while it holds the lock, and a report session's
// statements are each guarded by process or epoch.
const (
	lockRole   = ":k"
	reportRole = ":r"
)

// dialBound bounds the dial of a connection: a dial to the address of a primary that died would
// otherwise take the failover's time (B160).
func dialBound(configuration *pgx.ConnConfig, bound time.Duration) {
	dial := configuration.DialFunc
	configuration.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		bounded, cancel := context.WithTimeout(ctx, bound)
		defer cancel()
		return dial(bounded, network, address)
	}
}
