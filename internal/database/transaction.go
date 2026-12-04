package database

import (
	"context"
	"time"

	"github.com/govengers/livewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// CommitTimeout bounds a transaction's commit once its caller can no longer cut it (B81).
const CommitTimeout = 15 * time.Second

// CommitContext is the context a transaction's commit runs on (B81): ctx's values without its
// cancel, so a caller that goes (a client that drops a request, a socket that closes, the
// server's stop) never leaves a commit's outcome unknown; bounded by CommitTimeout, or by ctx's
// own deadline when that comes first, so a commit without an answer still ends, and a write
// whose commit runs into the bound is a loss of unknown outcome.
func CommitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(CommitTimeout)
	if own, bounded := ctx.Deadline(); bounded && own.Before(deadline) {
		deadline = own
	}
	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// InTransaction runs work in a transaction of pool and commits it on CommitContext; work that
// fails, or panics, rolls it back.
func InTransaction(ctx context.Context, pool *pgxpool.Pool, work func(transaction pgx.Tx) error) error {
	transaction, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = transaction.Rollback(ctx) }() // a no-op after the commit
	if err := work(transaction); err != nil {
		return err
	}
	committing, cancel := CommitContext(ctx)
	defer cancel()
	return transaction.Commit(committing)
}

// NewTransactor makes livewire's transactions commit on CommitContext: livewire runs a read on
// the request's context and a socket's units on the socket's, which a client ends at will.
func NewTransactor(transactor livewire.Transactor) livewire.Transactor {
	return committingTransactor{Transactor: transactor}
}

type committingTransactor struct {
	livewire.Transactor
}

func (t committingTransactor) Begin(ctx context.Context, details livewire.TransactionDetails) (livewire.Transaction, error) {
	transaction, err := t.Transactor.Begin(ctx, details)
	if err != nil {
		return nil, err
	}
	return committingTransaction{Transaction: transaction}, nil
}

type committingTransaction struct {
	livewire.Transaction
}

func (t committingTransaction) Commit(ctx context.Context) error {
	committing, cancel := CommitContext(ctx)
	defer cancel()
	return t.Transaction.Commit(committing)
}
