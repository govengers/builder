package leadership

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/repository"
)

// View reads who leads now, on a connection of its own, bounded as a standby's looks are: a
// standby has no pool.
func (l *Leader) View(ctx context.Context) (seen repository.LeaderView, err error) {
	err = l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
		seen, err = l.options.Repository.View(ctx, connection, l.lockName)
		return err
	})
	return seen, err
}

// Peers are the other servers of the installation that reported lately.
func (l *Leader) Peers(ctx context.Context, within time.Duration) (peers []repository.Peer, err error) {
	err = l.bounded(ctx, func(ctx context.Context, connection *pgx.Conn) (err error) {
		peers, err = l.options.Repository.Peers(ctx, connection, l.Process(), within)
		return err
	})
	return peers, err
}

// Read runs a read of the record on the connection View uses, bounded like it, on a standby too.
func (l *Leader) Read(ctx context.Context, read func(ctx context.Context, connection *pgx.Conn) error) error {
	return l.bounded(ctx, read)
}
