package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// GracePromises keeps in the leadership row the grace the agents' fences were told from (B85). It
// writes only while the row holds the epoch of the leader that asks.
type GracePromises struct {
	pool  *pgxpool.Pool
	epoch func() int64
}

// NewGracePromises writes on pool, as the leader whose epoch answers.
func NewGracePromises(pool *pgxpool.Pool, epoch func() int64) (*GracePromises, error) {
	if pool == nil || epoch == nil {
		return nil, errors.New("grace promises: the Pool and the Epoch are required")
	}
	return &GracePromises{pool: pool, epoch: epoch}, nil
}

// PromisedGrace reads the promise, 0 none.
func (p *GracePromises) PromisedGrace(ctx context.Context) (time.Duration, error) {
	seconds, err := sqlc.New(p.pool).GetPromisedGrace(ctx)
	if err != nil {
		return 0, fmt.Errorf("read the promised grace: %w", mapError(err))
	}
	return time.Duration(seconds) * time.Second, nil
}

// RaisePromisedGrace keeps the larger of the kept one and grace.
func (p *GracePromises) RaisePromisedGrace(ctx context.Context, grace time.Duration) error {
	return p.write(ctx, grace, func(ctx context.Context, queries *sqlc.Queries, seconds, epoch int64) (int64, error) {
		return queries.RaisePromisedGrace(ctx, sqlc.RaisePromisedGraceParams{Seconds: seconds, Epoch: epoch})
	})
}

// SetPromisedGrace keeps grace, 0 none.
func (p *GracePromises) SetPromisedGrace(ctx context.Context, grace time.Duration) error {
	return p.write(ctx, grace, func(ctx context.Context, queries *sqlc.Queries, seconds, epoch int64) (int64, error) {
		return queries.SetPromisedGrace(ctx, sqlc.SetPromisedGraceParams{Seconds: seconds, Epoch: epoch})
	})
}

// write runs one statement, which commits by itself: a leader that stands still leaves the
// leadership row unlocked. A caller that goes does not cut it (database.CommitContext).
func (p *GracePromises) write(ctx context.Context, grace time.Duration, statement func(ctx context.Context, queries *sqlc.Queries, seconds, epoch int64) (int64, error)) error {
	writing, cancel := database.CommitContext(ctx)
	defer cancel()
	err := database.Confirmed(writing, func(ctx context.Context) error {
		rows, err := statement(ctx, sqlc.New(p.pool), int64(grace/time.Second), p.epoch())
		if err == nil && rows == 0 {
			err = ErrReplaced
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("record the promised grace: %w", mapError(err))
	}
	return nil
}
