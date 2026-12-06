package imagecache_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/imagecache"
)

// A cache in use cannot be claimed; a user that wants a claimed cache waits for the removal's end,
// or for its own context's (B70).
func TestAClaimAndAUseExcludeEachOther(t *testing.T) {
	t.Parallel()
	uses, user, cache := imagecache.New(), uuid.New(), imagecache.Key(uuid.New(), "name")
	require.NoError(t, uses.Acquire(t.Context(), user, cache))
	_, claimed := uses.Claim(cache, func() bool { return true })
	require.False(t, claimed, "in use")
	uses.Release(user)
	_, claimed = uses.Claim(cache, func() bool { return false })
	require.False(t, claimed, "used since the decision")

	done, claimed := uses.Claim(cache, func() bool { return true })
	require.True(t, claimed)
	_, again := uses.Claim(cache, func() bool { return true })
	require.False(t, again, "one removal at a time")
	waiting, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, uses.Acquire(waiting, uuid.New(), cache), context.DeadlineExceeded, "waits while it is removed")

	acquired := make(chan error, 1)
	go func() { acquired <- uses.Acquire(t.Context(), user, cache) }()
	done()
	require.NoError(t, <-acquired, "the removal's end lets it in")
	require.True(t, uses.Uses(user))
}
