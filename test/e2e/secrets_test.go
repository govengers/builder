//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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
	database, data := maintained.Database(t), t.TempDir()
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
		output, err := refusedStart(t, launch{database: database, data: data, environment: []string{keys}})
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

// refusedStart runs a server that is to refuse its start and answers its output and exit; a server
// that starts instead fails the test within seconds, with its output, rather than hang.
func refusedStart(t *testing.T, options launch) ([]byte, error) {
	t.Helper()
	command := serverCommand(t, options)
	var output bytes.Buffer
	command.Stdout, command.Stderr = &output, &output
	require.NoError(t, command.Start())
	exited := make(chan error, 1)
	go func() { exited <- command.Wait() }()
	select {
	case err := <-exited:
		return output.Bytes(), err
	case <-time.After(20 * time.Second):
		_ = command.Process.Kill()
		t.Fatalf("the server did not refuse its start within 20 s (killed: %v):\n%s", <-exited, output.String())
		return nil, nil
	}
}

func TestAStopWhileTheStartReadsTheSealedSecretsIsNoFailedStart(t *testing.T) {
	t.Parallel()
	database, data := maintained.Database(t), t.TempDir()
	startWith(t, launch{database: database, data: data, until: "startup.lead"}).stop(t) // migrated
	holder, err := pgx.Connect(t.Context(), database)
	require.NoError(t, err)
	defer func() { _ = holder.Close(context.WithoutCancel(t.Context())) }()
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = locking.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = locking.Exec(t.Context(), "LOCK TABLE projects IN ACCESS EXCLUSIVE MODE") // the start's read of the sealed secrets waits
	require.NoError(t, err)
	observer, err := pgx.Connect(t.Context(), database)
	require.NoError(t, err)
	defer func() { _ = observer.Close(context.WithoutCancel(t.Context())) }()

	command := serverCommand(t, launch{database: database, data: data})
	var output bytes.Buffer
	command.Stdout, command.Stderr = &output, &output
	require.NoError(t, command.Start())
	exited := make(chan error, 1)
	go func() { exited <- command.Wait() }()
	require.Eventually(t, func() bool {
		var waiting int
		err := observer.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND query LIKE '%split_part(origin_credential%'`).Scan(&waiting)
		return err == nil && waiting > 0
	}, 30*time.Second, 50*time.Millisecond, "the start waits in its read of the sealed secrets:\n%s", &output)
	require.NoError(t, command.Process.Signal(syscall.SIGTERM))

	select {
	case err := <-exited:
		var exit *exec.ExitError
		if err != nil {
			require.ErrorAs(t, err, &exit)
		}
		require.NoError(t, err, "a stop during the start's reads ends the server cleanly, no failed start:\n%s", output.String())
		require.False(t, strings.Contains(output.String(), "sealed origin secrets"), "no error of the read:\n%s", output.String())
	case <-time.After(stopTimeout):
		_ = command.Process.Kill()
		t.Fatalf("the server did not stop:\n%s", output.String())
	}
}
