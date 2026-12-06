//go:build e2e

package e2e

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

func TestAStartWithoutTheKeysOfTheStoredSecretsIsRefused(t *testing.T) {
	t.Parallel()
	const (
		material = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
		other    = "ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA="
		token    = "t0ken-of-the-private-origin"
	)
	database, data := postgres.Database(t), t.TempDir()
	server := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: []string{"SEAL_KEYS=first:" + material}})
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "private", Image: "sandbox:1", OriginURL: new("https://example.com/private.git"), DefaultBranch: new("main"),
	}, nil)
	require.NoError(t, err)
	_, err = admin.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "private"}, api.UpdateProjectRequest{
		OriginCredential: &api.OriginCredential{User: "builder", Token: token},
	}, nil)
	require.NoError(t, err)
	server.stop(t)

	for keys, want := range map[string]string{
		"":                          "SEAL_KEYS is required: origin secrets are sealed under the keys first",
		"SEAL_KEYS=second:" + other: "SEAL_KEYS lacks the keys first",
		"SEAL_KEYS=first:" + other:  "the keys first of SEAL_KEYS do not open",
	} {
		command := serverCommand(t, launch{database: database, data: data, environment: []string{keys}})
		output, err := command.CombinedOutput()
		require.Error(t, err, "the server refuses to start: %s", keys)
		require.Contains(t, string(output), want)
		require.NotContains(t, string(output), material, "no key")
		require.NotContains(t, string(output), other, "no key")
		require.NotContains(t, string(output), token, "no secret")
	}

	restarted := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: []string{"SEAL_KEYS=second:" + other + ",first:" + material}})
	read, err := restarted.client(t, adminKey).GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "private"})
	require.NoError(t, err)
	require.True(t, read.OriginCredential.Set, "a ring that keeps the former key starts, and the credential stays set")

	_, err = restarted.client(t, adminKey).UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "private"}, api.UpdateProjectRequest{
		ClearOriginCredential: true, ClearOriginWebhookSecret: true,
	}, nil)
	require.NoError(t, err)
	restarted.stop(t)
	startWith(t, launch{database: database, data: data, until: "startup.lead", environment: []string{"SEAL_KEYS="}}) // no project holds a sealed value: the keys may go
}
