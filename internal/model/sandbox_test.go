package model_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// The caches' layout on disk is pinned: a changed name of an image's caches would orphan every
// image cache of every server and agent at once, and start each one cold (B70).
func TestTheCachesLayoutIsPinned(t *testing.T) {
	t.Parallel()
	digest := "sha256:" + strings.Repeat("a", 64)
	project := uuid.MustParse("01a24a5b-38ea-7298-a3e8-e9a48644fe64")
	require.Equal(t, "9f447b1b473d359884f2b8541a1ad0b7d194ed59b79e8eee48047ec4830564fd", model.ImageCacheName(digest))
	require.Equal(t, filepath.FromSlash("/data/cache/01a24a5b-38ea-7298-a3e8-e9a48644fe64/images/9f447b1b473d359884f2b8541a1ad0b7d194ed59b79e8eee48047ec4830564fd/go-build"),
		model.CacheDirectory(filepath.FromSlash("/data/cache"), project, digest, model.Cache{Name: "go-build", PerImage: true}))
	require.Equal(t, filepath.FromSlash("/data/cache/01a24a5b-38ea-7298-a3e8-e9a48644fe64/go-mod"),
		model.CacheDirectory(filepath.FromSlash("/data/cache"), project, digest, model.Cache{Name: "go-mod"}))
}

// A sandbox's tmpfs is at most half of its memory, whose limit its pages count against; 0 is none
// (B70, B90).
func TestASandboxsTmpfsFitsItsMemory(t *testing.T) {
	t.Parallel()
	require.NoError(t, model.CheckSandboxTmpfs(0, 1<<30))
	require.NoError(t, model.CheckSandboxTmpfs(1<<29, 1<<30), "half of the memory, the edge")
	require.Error(t, model.CheckSandboxTmpfs(1<<29+1, 1<<30))
	require.Error(t, model.CheckSandboxTmpfs(-1, 1<<30))
	require.NoError(t, model.CheckSandboxTmpfs(model.DefaultSandboxTmpfsMebibytes, 8192), "the defaults, in MiB")
	require.Equal(t, "rw,exec,nosuid,nodev,size=1024,mode=1777", model.SandboxTmpfsOptions(1024))
}
