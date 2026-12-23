package repository_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// An upload and a move of a run's assignment wait for the run's row before they touch the
// assignment (B143), so a cancel, which holds the run and then locks its assignments, never
// deadlocks with either.
func TestTheRunIsLockedBeforeItsAssignment(t *testing.T) {
	t.Parallel()
	for name, write := range map[string]func(ctx context.Context, repositories *testapplication.Repositories, run *model.Run) error{
		"an upload": func(ctx context.Context, repositories *testapplication.Repositories, run *model.Run) error {
			writer := model.BlobWriter{Assignment: run.Assignment.ID, Agent: run.Assignment.Agent, Fence: run.Assignment.Fence}
			blob := model.RunBlob{Run: run.ID, Name: "out", SHA256: strings.Repeat("a", 64), Bytes: 1}
			return repositories.RunBlobs.Record(ctx, blob, writer, 10, func() error { return nil })
		},
		"an image change": func(ctx context.Context, repositories *testapplication.Repositories, run *model.Run) error {
			_, err := repositories.Runs.Move(ctx, run.ID, "imageMoved", func(current model.Run) (model.Run, error) {
				return current.ImageMoved(run.Assignment.Agent, current.Fence(), "sha256:"+strings.Repeat("a", 64))
			})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			repositories, pool := testapplication.NewRepositories(t, postgres)
			run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
			cancel, err := pool.Begin(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { _ = cancel.Rollback(context.Background()) })
			var holder int32
			require.NoError(t, cancel.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&holder))
			_, err = cancel.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE", run.ID)
			require.NoError(t, err)

			written := make(chan error, 1)
			go func() { written <- write(t.Context(), repositories, run) }()
			require.EventuallyWithT(t, func(collect *assert.CollectT) {
				var waiting int
				err := pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", holder).Scan(&waiting)
				assert.NoError(collect, err)
				assert.Positive(collect, waiting)
			}, 30*time.Second, 10*time.Millisecond)

			_, err = cancel.Exec(t.Context(), "SELECT 1 FROM assignments WHERE id = $1 FOR UPDATE", run.Assignment.ID)
			require.NoError(t, err)
			require.NoError(t, cancel.Commit(t.Context()))
			require.NoError(t, <-written)
		})
	}
}
