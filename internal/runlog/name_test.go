package runlog_test

import (
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runlog"
)

func TestALogsNameIsItsPathBelowTheDataDirectory(t *testing.T) {
	t.Parallel()
	data, run := t.TempDir(), uuid.New()
	logs, err := runlog.New(&runlog.Options{DataDirectory: data})
	require.NoError(t, err)

	for _, generation := range []int64{1, 2, 12} {
		name := runlog.Name(run, generation)
		require.Equal(t, logs.PathOf(run, generation), filepath.Join(data, filepath.FromSlash(name)))
		parsed, read, ok := runlog.ParseName(name)
		require.True(t, ok, name)
		require.Equal(t, run, parsed)
		require.Equal(t, generation, read)
	}
}

func TestOnlyALogsNameIsParsed(t *testing.T) {
	t.Parallel()
	id := uuid.New().String()
	for _, name := range []string{
		"", "blobs/" + id + "/log", "runs/" + id, "runs/x/log", "runs/" + id + "/other", "runs/" + id + "/log.1",
		"runs/" + id + "/log.02", "runs/" + id + "/log.x", "runs/" + id + "/log/more", "runs/{" + id + "}/log",
	} {
		_, _, ok := runlog.ParseName(name)
		require.False(t, ok, name)
	}
}
