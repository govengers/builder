package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// endingRun is a record in which a run of the tree, with treeCount shards, ends right after the
// times were read: only a later read sees it.
type endingRun struct {
	treeCount int32
	limit     *int64
	ended     bool
}

func (r *endingRun) ListShardTimings(context.Context, sqlc.ListShardTimingsParams) ([]sqlc.ListShardTimingsRow, error) {
	r.ended = true
	return nil, nil
}

func (r *endingRun) ListShardFailures(context.Context, sqlc.ListShardFailuresParams) ([]sqlc.ListShardFailuresRow, error) {
	return nil, nil
}

func (r *endingRun) ListShardCountsOfTree(context.Context, sqlc.ListShardCountsOfTreeParams) ([]sqlc.ListShardCountsOfTreeRow, error) {
	if !r.ended {
		return nil, nil
	}
	return []sqlc.ListShardCountsOfTreeRow{{Part: "unit", Shards: r.treeCount}}, nil
}

func (r *endingRun) GetProjectMaximumRunning(context.Context, uuid.UUID) (*int64, error) {
	return r.limit, nil
}

func TestAPartsShardCountComesFromTheNewestRecordWithinTheLimit(t *testing.T) {
	t.Parallel()
	parent := model.Run{Recipe: model.Recipe{Name: "check", Parts: []model.Part{
		{Name: "unit", Command: []string{"just", "test"}, Shards: 4, Timeout: time.Minute, Target: 45 * time.Second},
	}}}
	for name, test := range map[string]struct {
		record *endingRun
		want   int
	}{
		"a run of the tree that ends between the reads decides": {record: &endingRun{treeCount: 1}, want: 1},
		"a count above the limit of now is not kept":            {record: &endingRun{treeCount: 4, limit: new(int64(2))}, want: 2},
		"a count above the declared shards is not kept":         {record: &endingRun{treeCount: 8}, want: 4},
	} {
		counts, err := chooseShards(t.Context(), test.record, parent, nil)

		require.NoError(t, err, name)
		assert.Equal(t, test.want, counts["unit"], name)
	}
}
