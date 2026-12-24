package git_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// git names what lies in a pack it cannot read as missing: that is no proof of its absence.
func TestAnUnreadablePackProvesNothingMissing(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads every file")
	}
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	path := repositories.Path(project)
	caller := newCheckout(t)
	caller.write("main.go", "package main\n")
	tree := caller.tree()
	packed := caller.commit(tree)
	caller.git("-c", "protocol.version=2", "push", "--quiet", "--receive-pack=git -c receive.unpackLimit=1 receive-pack", path, packed+":refs/heads/seed")
	loose := caller.git("-C", path, "-c", "user.name=a", "-c", "user.email=a@example.com", "commit-tree", "-m", "loose", tree)
	caller.git("-C", path, "update-ref", "-d", "refs/heads/seed")
	require.NoError(t, repositories.Whole(t.Context(), project, loose))
	packs, err := filepath.Glob(filepath.Join(path, "objects", "pack", "*.pack"))
	require.NoError(t, err)
	require.NotEmpty(t, packs)
	for _, pack := range packs {
		require.NoError(t, os.Chmod(pack, 0))
		t.Cleanup(func() { _ = os.Chmod(pack, 0o600) })
	}

	err = repositories.Whole(t.Context(), project, loose)

	require.Error(t, err)
	require.NotErrorIs(t, err, model.ErrNotFound)
}
