package controller_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// unlisting is a git that cannot list the refs for a push.
type unlisting struct{ *git.Repositories }

var errUnlisted = errors.New("the repository cannot be read")

func (unlisting) Advertise(context.Context, uuid.UUID, io.Writer) error { return errUnlisted }

func (unlisting) AdvertiseOwn(context.Context, uuid.UUID, uuid.UUID, io.Writer) error {
	return errUnlisted
}

// With standbys a discovery that failed is one to try again, not a 500, after three of which the
// client cancels its run. Without standbys its answer is the one it was.
func TestAFailedDiscoveryIsTriedAgainWithStandbys(t *testing.T) {
	t.Parallel()
	for name, keeps := range map[string]bool{"with standbys": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			options := testapplication.ExecutionOptions{Idle: true, IntakeRemote: func(remote *git.Repositories) service.Remote {
				return unlisting{remote}
			}}
			if keeps {
				options.PushedPacks = func(runs *repository.RunRepository) service.PushedPacks { return runs }
			}
			application := testapplication.NewWithExecution(t, postgres, options)
			client := application.Client(t, testapplication.AdminKey)
			_, err := client.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
				{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck},
			}}, nil)
			require.NoError(t, err)
			requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
			require.NoError(t, err)
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, application.Server.URL+"/git/builder.git/info/refs?service=git-receive-pack", nil)
			require.NoError(t, err)
			request.SetBasicAuth(requested.ID.String(), *requested.PushToken)

			response, err := application.Server.Client().Do(request)

			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			if keeps {
				require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
				require.Equal(t, "1", response.Header.Get("Retry-After"))
			} else {
				require.Equal(t, http.StatusOK, response.StatusCode)
			}

			// The discovery's authentication fails too: the database answers no read of a project.
			_, err = application.Pool.Exec(t.Context(), "ALTER TABLE projects RENAME TO projects_away")
			require.NoError(t, err)

			response, err = application.Server.Client().Do(request)

			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			if keeps {
				require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
				require.Equal(t, "1", response.Header.Get("Retry-After"))
				return
			}
			require.Equal(t, http.StatusInternalServerError, response.StatusCode)
		})
	}
}
