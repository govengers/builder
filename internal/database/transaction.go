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

// Beginner begins a transaction: a pool, a connection taken from one, a pgx connection.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

var (
	_ Beginner = (*pgxpool.Pool)(nil)
	_ Beginner = (*pgx.Conn)(nil)
)

// InTransaction runs work in a transaction of database and commits it on CommitContext; work that
// fails, or panics, rolls it back.
func InTransaction(ctx context.Context, database Beginner, work func(transaction pgx.Tx) error) error {
	transaction, err := database.Begin(ctx)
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
	committing := committingTransaction{Transaction: transaction}
	if describer, describes := transaction.(livewire.CallDescriber); describes {
		return describingTransaction{committingTransaction: committing, describer: describer}, nil
	}
	return committing, nil
}

type committingTransaction struct {
	livewire.Transaction
}

func (t committingTransaction) Commit(ctx context.Context) error {
	committing, cancel := CommitContext(ctx)
	defer cancel()
	return t.Transaction.Commit(committing)
}

// describingTransaction is a committingTransaction whose inner transaction describes each call of
// a batch (livewire.CallDescriber: its own livewire.actor, D58), which the wrapper must not hide.
type describingTransaction struct {
	committingTransaction
	describer livewire.CallDescriber
}

var _ livewire.CallDescriber = describingTransaction{}

func (t describingTransaction) DescribeCall(ctx context.Context, details livewire.TransactionDetails) error {
	return t.describer.DescribeCall(ctx, details)
}

// NewFilterStore makes livewire's saves of filters commit as CommitContext says: a socket's
// subscribe with an inline filter, and a REST save of a filter, run Save on the socket's or the
// request's context, which the client ends at will, and Save takes a transaction of its own.
func NewFilterStore(store livewire.FilterStore) livewire.FilterStore {
	return committingFilterStore{FilterStore: store}
}

type committingFilterStore struct {
	livewire.FilterStore
}

func (s committingFilterStore) Save(ctx context.Context, filter *livewire.StoredFilter) (*livewire.StoredFilter, error) {
	saving, cancel := CommitContext(ctx)
	defer cancel()
	return s.FilterStore.Save(saving, filter)
}
