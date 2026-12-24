package hostshare_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
)

func TestWhatFailedOnTheHost(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		errors.New("git index-pack: write error: no space left on device"),
		&fs.PathError{Op: "open", Path: "pack", Err: syscall.EROFS},
		hostshare.ErrTimedOut,
	} {
		require.True(t, hostshare.OfTheHost(err), err.Error())
	}
	for _, err := range []error{
		hostshare.ErrCommitMissing, hostshare.ErrNoRepository, hostshare.ErrUnavailable, hostshare.ErrHeld,
		hostshare.ErrNoFile, hostshare.ErrFileTooLarge, hostshare.ErrNoServerRoom, hostshare.ErrFileMismatch, context.Canceled,
	} {
		require.False(t, hostshare.OfTheHost(fmt.Errorf("fetch: %w", err)), err.Error())
	}
	require.False(t, hostshare.OfTheHost(nil))
}
