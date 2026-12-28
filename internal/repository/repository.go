// Package repository persists builder's data (DAT-001): sqlc queries for rows and livewire's
// postgresadapter for the filterable reads. Every method runs on the engine's transaction when
// ctx carries one, so a mutation's writes and its audit row commit together; a write outside
// the engine (the bootstrap key, a run's move its executor reports) runs in a transaction of its
// own that writes the audit row itself (INT-001).
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// Auditor writes an audit row in the transaction of ctx: livewire's AuditStore.
type Auditor interface {
	Write(ctx context.Context, entry *livewire.AuditEntry) error
}

// Change names a write for its audit row: the operation and its parameters. The identity is
// the one in ctx, or builder's own (actor.System).
type Change struct {
	Operation  string
	Parameters any
}

// transactions runs the writes of a repository.
type transactions struct {
	pool    *pgxpool.Pool
	auditor Auditor
}

// database is the engine's transaction in ctx, or the pool outside an engine unit of work.
func (t transactions) database(ctx context.Context) postgresadapter.DBTX {
	if transaction := postgresadapter.TransactionFrom(ctx); transaction != nil {
		return transaction
	}
	return t.pool
}

// oneState is a transaction whose statements all read the database as its first one found it.
var oneState = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

// atOneMoment runs read so that what its statements answer is of one state of the database: a run
// and its assignment are read by two (withAssignments), and a move between them would answer a
// pair that never was. In a transaction ctx carries it reads there, under that transaction's
// isolation: under read committed the two may be of two moments unless it holds the run's row, so
// what it writes on them is guarded by the state and fence it read (writeAssignment).
func (t transactions) atOneMoment(ctx context.Context, read func(queries *sqlc.Queries) error) error {
	if transaction := postgresadapter.TransactionFrom(ctx); transaction != nil {
		return read(sqlc.New(transaction))
	}
	return pgx.BeginTxFunc(ctx, t.pool, oneState, func(transaction pgx.Tx) error { return read(sqlc.New(transaction)) })
}

// errNoChange is a write that found nothing to change: its own transaction rolls back without an
// audit row and the write succeeds (INT-003).
var errNoChange = errors.New("nothing to change")

// write runs work in the engine's transaction in ctx, which audits the call itself, or else in
// a transaction of its own that also writes the change's audit row. Work that returns
// errNoChange succeeds without an audit row of its own.
func (t transactions) write(ctx context.Context, change Change, work func(ctx context.Context, queries *sqlc.Queries) error) error {
	return t.writeAs(ctx, change, fenced(work))
}

// writeHoldingCallerItself is write for work that takes key rows' locks itself: it calls
// holdCaller after them, in its own lock order, so two such writes cannot deadlock.
func (t transactions) writeHoldingCallerItself(ctx context.Context, change Change, work func(ctx context.Context, queries *sqlc.Queries) error) error {
	return t.writeAs(ctx, change, work)
}

func (t transactions) writeAs(ctx context.Context, change Change, work func(ctx context.Context, queries *sqlc.Queries) error) error {
	err := t.writeAudited(ctx, change, work)
	if errors.Is(err, errNoChange) {
		return nil
	}
	return err
}

func (t transactions) writeAudited(ctx context.Context, change Change, work func(ctx context.Context, queries *sqlc.Queries) error) error {
	if transaction := postgresadapter.TransactionFrom(ctx); transaction != nil {
		return work(ctx, sqlc.New(transaction))
	}
	started := time.Now()
	return database.InTransaction(ctx, t.pool, func(transaction pgx.Tx) error {
		transactionContext := livewire.WithTransaction(ctx, transaction)
		if err := work(transactionContext, sqlc.New(transaction)); err != nil {
			return err
		}
		return t.auditor.Write(transactionContext, &livewire.AuditEntry{
			Identity: identityOf(ctx), Mutation: change.Operation, Parameters: change.Parameters,
			Status: statusOK, Duration: time.Since(started),
		})
	})
}

// writeAgainOnDeadlock is write tried once more when PostgreSQL aborted it to break a deadlock:
// for a write of its own that nothing else tries again. Inside another transaction it is write,
// since that one is aborted whole.
func (t transactions) writeAgainOnDeadlock(ctx context.Context, change Change, work func(ctx context.Context, queries *sqlc.Queries) error) error {
	err := t.write(ctx, change, work)
	refused, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || refused.Code != deadlockDetected || postgresadapter.TransactionFrom(ctx) != nil {
		return err
	}
	wideevent.FromContext(ctx).Err("repository.deadlock", err)
	return t.write(ctx, change, work)
}

// fenced runs work only while the key the write acts as is still active (holdCaller), and never
// in a transaction that revokes a key (writeKind).
func fenced(work func(ctx context.Context, queries *sqlc.Queries) error) func(ctx context.Context, queries *sqlc.Queries) error {
	return func(ctx context.Context, queries *sqlc.Queries) error {
		if err := writeKind(ctx, queries, kindWrite); err != nil {
			return err
		}
		if err := holdCaller(ctx, queries); err != nil {
			return err
		}
		return work(ctx, queries)
	}
}

// The kinds of writes a transaction makes.
const (
	kindWrite  = "write"
	kindRevoke = "revoke"
)

// writeKind records the kind of a write in its transaction and refuses a second kind
// (model.ErrMixedBatch): a revocation locks every active admin key FOR UPDATE, so in one batch
// with another write, which holds its acting key FOR SHARE, two such batches at once would each
// wait for the other. Revocations and other writes therefore never share a transaction; checked
// before any lock is taken.
func writeKind(ctx context.Context, queries *sqlc.Queries, kind string) error {
	swapped, err := queries.SwapWriteKind(ctx, kind)
	if err != nil {
		return err
	}
	if swapped.Previous != "" && swapped.Previous != kind {
		return model.ErrMixedBatch
	}
	return nil
}

// holdCaller holds the row of the key the write acts as (FOR SHARE) until the transaction ends,
// or fails with model.ErrKeyRevoked when that key is revoked: a request that authenticated
// before its key was revoked, and waited (a slow body), cannot commit after the revocation. What
// builder does on its own acts as no key and holds nothing.
func holdCaller(ctx context.Context, queries *sqlc.Queries) error {
	caller := callerKeyID(ctx)
	if caller == nil {
		return nil
	}
	_, err := queries.ShareActiveAPIKey(ctx, *caller)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.ErrKeyRevoked
	}
	return err
}

// record writes an audit row of what a write changed, field by field (INT-002), in the
// transaction of ctx: the engine's or the write's own.
func (t transactions) record(ctx context.Context, operation string, parameters any) error {
	return t.auditor.Write(ctx, &livewire.AuditEntry{Identity: identityOf(ctx), Mutation: operation, Parameters: parameters, Status: statusOK})
}

// identityOf is who a write outside the engine acts as.
func identityOf(ctx context.Context) *auth.Identity {
	if identity := auth.IdentityFrom(ctx); identity != nil {
		return identity
	}
	return actor.System()
}

// statusOK is the status an audit row of a committed write outside the engine records.
const statusOK = 200

// newTransactions checks the dependencies every repository has.
func newTransactions(pool *pgxpool.Pool, auditor Auditor) (transactions, error) {
	if pool == nil || auditor == nil {
		return transactions{}, errors.New("repository: the Pool and the Auditor are required")
	}
	return transactions{pool: pool, auditor: auditor}, nil
}

// The SQLSTATEs the repositories map.
const (
	uniqueViolation     = "23505"
	undefinedColumn     = "42703"
	undefinedTable      = "42P01"
	lockNotAvailable    = "55P03" // a lock_timeout passed
	queryCanceled       = "57014" // a statement_timeout passed
	deadlockDetected    = "40P01"
	foreignKeyViolation = "23503"
	checkViolation      = "23514"
	// characterNotInRepertoire is text PostgreSQL cannot store: invalid UTF-8 or U+0000.
	characterNotInRepertoire = "22021"
)

// mapError maps the driver's errors to the domain's once (DAT-004).
func mapError(err error) error {
	var postgresError *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return model.ErrNotFound
	case errors.As(err, &postgresError) && postgresError.Code == uniqueViolation:
		return model.ErrConflict
	case errors.As(err, &postgresError) && (postgresError.Code == checkViolation || postgresError.Code == foreignKeyViolation):
		return fmt.Errorf("%s: %w", postgresError.ConstraintName, model.ErrInvalid)
	case errors.As(err, &postgresError) && postgresError.Code == characterNotInRepertoire:
		return fmt.Errorf("text the database cannot store: %w", model.ErrInvalid)
	default:
		return err
	}
}
