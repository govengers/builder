package service_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// mirrorResets records the resets of a project's mirror and whether the boundary was held.
type mirrorResets struct {
	mutex  sync.Mutex
	held   bool
	resets []int64
	fail   error
}

func (m *mirrorResets) Hold(uuid.UUID) func() {
	m.mutex.Lock()
	m.held = true
	return func() { m.held = false; m.mutex.Unlock() }
}

func (m *mirrorResets) ResetMirror(_ context.Context, _ uuid.UUID, urlGeneration int64) error {
	if !m.held {
		return errors.New("reset outside the project's boundary")
	}
	if m.fail != nil {
		return m.fail
	}
	m.resets = append(m.resets, urlGeneration)
	return nil
}

func TestAChangeOfTheOriginResetsTheMirrorBeforeItCommits(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	mirror := &mirrorResets{}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: mirror})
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

// fetchRecorder records the projects a fetch was asked for.
type fetchRecorder struct {
	mutex     sync.Mutex
	requested []uuid.UUID
}

func (r *fetchRecorder) Request(project uuid.UUID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.requested = append(r.requested, project)
}

func TestACreatedOrChangedOriginIsFetched(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	fetches := &fetchRecorder{}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Fetches: fetches})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)

	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	_, err = projects.Create(ctx, model.NewProject{Name: "pushed", Image: "sandbox:1"})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{created.ID}, fetches.requested, "a project without an origin fetches nothing")

	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{Image: new("sandbox:2")})
	require.NoError(t, err)
	require.Len(t, fetches.requested, 1, "the origin generation stayed")
	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{ProtectedBranches: []string{"main", "release/*"}})
	require.NoError(t, err)
	require.Len(t, fetches.requested, 2)

	_, err = projects.FetchOrigin(ctx, "mirrored")
	require.NoError(t, err)
	require.Len(t, fetches.requested, 3)
	_, err = projects.FetchOrigin(ctx, "pushed")
	require.ErrorIs(t, err, model.ErrInvalid)
	_, err = projects.FetchOrigin(ctx, "missing")
	require.ErrorIs(t, err, model.ErrNotFound)
}
