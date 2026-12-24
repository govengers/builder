package testprocess_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/internal/testwait"
)

func TestAWrittenExecutableRuns(t *testing.T) {
	t.Parallel()
	program := filepath.Join(t.TempDir(), "made", "program")
	testprocess.WriteExecutable(t, program, "#!/bin/sh\necho ran\n")

	output, err := exec.CommandContext(t.Context(), program).Output()

	require.NoError(t, err)
	require.Equal(t, "ran\n", string(output))
}

// While a fork is under way, which holds ForkLock for writing, nothing is written: a descriptor
// opened then would be the child's too.
func TestAWriteWaitsForAForkUnderWay(t *testing.T) { //nolint:paralleltest // it stops every fork of the process
	program := filepath.Join(t.TempDir(), "program")
	syscall.ForkLock.Lock()
	forked := sync.OnceFunc(syscall.ForkLock.Unlock)
	defer forked() // a failed check must not leave every fork waiting
	written := make(chan struct{})
	go func() {
		defer close(written)
		testprocess.WriteExecutable(t, program, "#!/bin/sh\n")
	}()

	testwait.Never(t, func() bool {
		_, err := os.Stat(program)
		return err == nil
	}, 100*time.Millisecond, 10*time.Millisecond)
	forked()
	<-written

	require.FileExists(t, program)
}
