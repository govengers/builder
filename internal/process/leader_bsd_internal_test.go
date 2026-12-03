//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package process

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestExitedOrReadsOnlyESRCHAsAnExit(t *testing.T) {
	require.NoError(t, exitedOr(unix.ESRCH), "the process exited before the registration")
	require.ErrorIs(t, exitedOr(unix.EPERM), unix.EPERM, "any other registration error is a failed watch")
}
