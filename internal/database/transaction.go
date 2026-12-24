package database

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/govengers/livewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

// BoundContext is ctx cancelled after bound, with context.DeadlineExceeded as its cause, for work
// that commits. It carries no deadline, unlike context.WithTimeout: CommitContext takes a deadline
// for the commit's own, so a commit that began late in the bound got less than CommitTimeout, and a
// slow database left its outcome unknown. Here the statements are cut at bound, and a commit that
// began keeps its time.
func BoundContext(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	cut := time.Now().Add(bound)
	if above, bounded := BoundOf(ctx); bounded && above.Before(cut) {
		cut = above
	}
	bounded, cancel := context.WithCancelCause(context.WithValue(ctx, boundKey{}, cut))
	timer := time.AfterFunc(bound, func() { cancel(context.DeadlineExceeded) })
	return bounded, func() {
		timer.Stop()
		cancel(context.Canceled)
	}
}

type boundKey struct{}

// BoundOf is when BoundContext cuts ctx, and whether one of its contexts lies above ctx.
func BoundOf(ctx context.Context) (time.Time, bool) {
	cut, bounded := ctx.Value(boundKey{}).(time.Time)
	return cut, bounded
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
// fails, or panics, rolls it back. A commit answered with a warning is ErrCommitUnconfirmed.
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
	return Confirmed(committing, transaction.Commit)
}

// NewTransactor makes livewire's transactions commit on CommitContext: livewire runs a read on
// the request's context and a socket's units on the socket's, which a client ends at will. A read's
// transaction plans each statement with its values (PlanReadsWithValues).
func NewTransactor(transactor livewire.Transactor) livewire.Transactor {
	return committingTransactor{Transactor: transactor}
}

// PlanReadsWithValues is the statement every livewire read transaction begins with (design B43):
// livewire binds every filter value and a count's cap, and re-runs a read on every change of its
// tables for every viewer; after five executions of a prepared statement PostgreSQL may switch to
// a generic plan, which knows none of those values and so may scan where they select a few rows
// (the Live page's "ended today" count did). SET LOCAL ends with the transaction: the server's
// other statements, the hot path's included, keep the plan cache's default (B99).
const PlanReadsWithValues = "SET LOCAL plan_cache_mode = force_custom_plan"

type committingTransactor struct {
	livewire.Transactor
}

func (t committingTransactor) Begin(ctx context.Context, details livewire.TransactionDetails) (livewire.Transaction, error) {
	transaction, err := t.Transactor.Begin(ctx, details)
	if err != nil {
		return nil, err
	}
	if details.ReadOnly {
		if err := planWithValues(ctx, transaction); err != nil {
			return nil, errors.Join(err, transaction.Rollback(ctx))
		}
	}
	committing := committingTransaction{Transaction: transaction}
	if describer, describes := transaction.(livewire.CallDescriber); describes {
		return describingTransaction{committingTransaction: committing, describer: describer}, nil
	}
	return committing, nil
}

// planWithValues runs PlanReadsWithValues in the read transaction.
func planWithValues(ctx context.Context, transaction livewire.Transaction) error {
	handle, executes := transaction.Handle().(interface {
		Exec(ctx context.Context, statement string, arguments ...any) (pgconn.CommandTag, error)
	})
	if !executes {
		return fmt.Errorf("database: a read transaction's handle %T runs no statement", transaction.Handle())
	}
	if _, err := handle.Exec(ctx, PlanReadsWithValues); err != nil {
		return fmt.Errorf("database: plan the read with its values: %w", err)
	}
	return nil
}

type committingTransaction struct {
	livewire.Transaction
}

func (t committingTransaction) Commit(ctx context.Context) error {
	committing, cancel := CommitContext(ctx)
	defer cancel()
	return Confirmed(committing, t.Transaction.Commit)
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
	var saved *livewire.StoredFilter
	err := Confirmed(saving, func(saving context.Context) (err error) {
		saved, err = s.FilterStore.Save(saving, filter)
		return err
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}
