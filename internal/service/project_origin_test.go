package service_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// mirrorResets records the resets of a project's mirror and checks that the project's lock is held.
type mirrorResets struct {
	locks  *service.ProjectLocks
	resets []int64
	fail   error
	during func() // runs inside a reset, when set
}

func (m *mirrorResets) ResetMirror(_ context.Context, project uuid.UUID, urlGeneration int64) error {
	free := make(chan struct{})
	go func() { m.locks.Lock(project)(); close(free) }()
	select {
	case <-free:
		return errors.New("reset outside the project's lock")
	case <-time.After(20 * time.Millisecond):
	}
	if m.fail != nil {
		return m.fail
	}
	m.resets = append(m.resets, urlGeneration)
	if m.during != nil {
		m.during()
	}
	return nil
}

func TestAChangeOfTheOriginResetsTheMirrorBeforeItCommits(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	mirror := &mirrorResets{locks: service.NewProjectLocks()}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: mirror, Locks: mirror.locks})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	_, err = projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)

	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{Image: new("sandbox:2")})
	require.NoError(t, err)
	require.Empty(t, mirror.resets, "a change that keeps the origin keeps the mirror")

	moved, err := projects.Update(ctx, "mirrored", model.ProjectChange{OriginURL: new("https://example.com/b.git")})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, mirror.resets)
	require.Equal(t, int64(1), moved.OriginURLGeneration)

	mirror.fail = errors.New("the repository cannot be written")
	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{OriginURL: new("https://example.com/c.git")})
	require.Error(t, err)
	read, err := projects.ByName(ctx, "mirrored")
	require.NoError(t, err)
	require.Equal(t, "https://example.com/b.git", *read.OriginURL, "a change whose reset failed does not commit")
}

func TestAChangeThatKeepsTheGenerationsTakesNoLock(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	mirror := &mirrorResets{locks: service.NewProjectLocks()}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: mirror, Locks: mirror.locks})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	unlock := mirror.locks.Lock(created.ID) // a publication's transactions, say

	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{Image: new("sandbox:2")})

	require.NoError(t, err, "an image's change does not wait for the project's lock")
	unlock()
	require.Zero(t, mirror.locks.Observe(created.ID), "no generation noted")
}

func TestAPublicationWaitingWhileTheDefaultBranchChangesPublishesNothing(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	locks := service.NewProjectLocks()
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: &mirrorResets{locks: locks}, Locks: locks})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	store := &mirrorStore{heads: map[string]string{}, holdUntil: make(chan struct{})}
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Fence: fence{generation: created.OriginGeneration}, Locks: locks,
		Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	listed := map[string]string{"main": "a"}
	publication := publication(service.MirrorStepProtected, listed, listed)
	publication.Project, publication.OriginGeneration = created.ID, created.OriginGeneration
	published := make(chan error, 1)
	go func() { _, err := publisher.Publish(t.Context(), publication); published <- err }()
	time.Sleep(50 * time.Millisecond) // past the fence's read, waiting for its hold

	moved, err := projects.Update(ctx, "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
	require.NoError(t, err)
	require.Greater(t, moved.OriginGeneration, created.OriginGeneration)
	close(store.holdUntil)

	require.ErrorIs(t, <-published, model.ErrMirrorGenerationMoved, "B111: the former selection publishes nothing")
	require.Empty(t, store.transactions)
}

func TestTheBoundCutsAWaitingCommitAndFreesTheLock(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	locks := service.NewProjectLocks()
	mirror := &mirrorResets{locks: locks}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{
		ProjectRepository: repositories.Projects, Mirror: mirror, Locks: locks, OriginChangeBound: 200 * time.Millisecond,
	})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	holder, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) }()
	mirror.during = func() { // after the reset, the commit waits for this row lock
		_, err := holder.Exec(t.Context(), "SELECT 1 FROM projects WHERE id = $1 FOR UPDATE", created.ID)
		require.NoError(t, err)
	}

	began := time.Now()
	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{OriginURL: new("https://example.com/b.git"), DefaultBranch: new("main")})

	require.Error(t, err)
	require.Less(t, time.Since(began), 2*time.Second, "B110: the commit within its bound")
	locks.Lock(created.ID)() // free again
	observed := locks.Observe(created.ID)
	require.NoError(t, locks.CheckGeneration(created.ID, observed, created.OriginGeneration, created.OriginGeneration),
		"the row read again after the cut: the generation it left is noted")
}

func TestAResetLongerThanTheBoundCompletesAndTheChangeCommits(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	remote, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, remote.Prepare())
	locks := service.NewProjectLocks()
	const bound = 50 * time.Millisecond
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{
		ProjectRepository: repositories.Projects, Mirror: remote, Locks: locks, OriginChangeBound: bound,
	})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	_, err = remote.MarkMirror(t.Context(), created.ID, created.OriginURLGeneration)
	require.NoError(t, err)
	commit := emptyCommit(t, remote.Path(created.ID))
	branches := make([]git.MirrorRefUpdate, 3000)
	for index := range branches {
		branches[index] = git.MirrorRefUpdate{Branch: fmt.Sprintf("b/%04d", index), New: commit}
	}
	require.NoError(t, remote.PublishMirror(t.Context(), created.ID, created.OriginURLGeneration, branches))

	began := time.Now()
	moved, err := projects.Update(ctx, "mirrored", model.ProjectChange{OriginURL: new("https://example.com/b.git"), DefaultBranch: new("main")})

	require.NoError(t, err, "B110 bounds the commit, not the reset")
	require.Greater(t, time.Since(began), bound, "the reset alone took longer than the bound")
	require.Equal(t, "https://example.com/b.git", *moved.OriginURL)
	heads, err := remote.MirrorHeads(t.Context(), created.ID)
	require.NoError(t, err)
	require.Empty(t, heads)
}
