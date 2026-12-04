package database_test

import (
	"context"
	"testing"

	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
)

// fakeTransactor begins a transaction that records the context of its commit; describing makes
// it describe each call of a batch (livewire.CallDescriber).
type fakeTransactor struct {
	describing  bool
	transaction *fakeTransaction
}

func (f *fakeTransactor) Begin(context.Context, livewire.TransactionDetails) (livewire.Transaction, error) {
	f.transaction = &fakeTransaction{}
	if f.describing {
		return describingFake{fakeTransaction: f.transaction}, nil
	}
	return f.transaction, nil
}

type fakeTransaction struct {
	cancelledAtCommit bool // the commit's context had ended when the commit ran
	boundedAtCommit   bool // the commit's context had a deadline
	described         []livewire.TransactionDetails
}

func (f *fakeTransaction) Commit(ctx context.Context) error {
	f.cancelledAtCommit = ctx.Err() != nil
	_, f.boundedAtCommit = ctx.Deadline()
	return nil
}

func (f *fakeTransaction) Rollback(context.Context) error { return nil }

func (f *fakeTransaction) Handle() any { return f }

type describingFake struct {
	*fakeTransaction
}

func (d describingFake) DescribeCall(_ context.Context, details livewire.TransactionDetails) error {
	d.described = append(d.described, details)
	return nil
}

func TestTheTransactorCommitsOnCommitContextAndKeepsTheCallDescriber(t *testing.T) {
	t.Parallel()
	for _, describing := range []bool{false, true} {
		inner := &fakeTransactor{describing: describing}
		begun, err := database.NewTransactor(inner).Begin(t.Context(), livewire.TransactionDetails{})
		require.NoError(t, err)
		describer, describes := begun.(livewire.CallDescriber)
		require.Equal(t, describing, describes, "the wrapper describes calls exactly when the inner transaction does")
		if describes {
			require.NoError(t, describer.DescribeCall(t.Context(), livewire.TransactionDetails{RequestID: "call"}))
			require.Equal(t, "call", inner.transaction.described[0].RequestID, "forwarded to the inner transaction")
		}

		gone, cancel := context.WithCancel(t.Context())
		cancel() // the caller went
		require.NoError(t, begun.Commit(gone))
		require.False(t, inner.transaction.cancelledAtCommit, "the commit runs on a context the caller's cancel does not reach")
		require.True(t, inner.transaction.boundedAtCommit, "bounded")
	}
}
