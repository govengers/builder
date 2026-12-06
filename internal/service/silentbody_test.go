package service_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// silentBody is a push's body whose client went silent: a read waits until it is interrupted.
type silentBody struct {
	once        sync.Once
	interrupted chan struct{}
}

func (b *silentBody) Read([]byte) (int, error) {
	<-b.interrupted
	return 0, errors.New("the read's deadline passed")
}

func (b *silentBody) interrupt() { b.once.Do(func() { close(b.interrupted) }) }

// A push whose context ends while its client is silent ends its body's read: the receive returns,
// and with it its hold of the objects and its refs lock, though the client sent nothing more.
func TestAReceiveEndsWithItsContextThoughItsBodyStaysSilent(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	body := &silentBody{interrupted: make(chan struct{})}
	t.Cleanup(body.interrupt) // a receive that was never interrupted ends with the test
	push := service.Push{Project: projectID, Run: requested.ID, Began: time.Now(), Deadline: time.Now().Add(time.Hour), InterruptInput: body.interrupt}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	received := make(chan error, 1)
	go func() { received <- application.Execution.Intake.Receive(ctx, push, body, io.Discard) }()
	select {
	case err := <-received:
		require.Error(t, err, "its context ended")
	case <-time.After(20 * time.Second):
		t.Fatal("the receive outlived its context while its body stayed silent")
	}
	select {
	case <-body.interrupted:
	default:
		t.Fatal("the body's read was not interrupted")
	}
}

// A push over HTTP whose client stalls mid-body ends when the server pauses (B81: a pause ends
// every request's fenced context), long before the push's budget: the read of its body is
// interrupted, and the push's event says so.
func TestAPushWithAStalledBodyEndsWhenTheServerPauses(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	// A git that says when receive-pack starts reading a push, so the pause meets it reading.
	started := filepath.Join(t.TempDir(), "receiving")
	program := filepath.Join(t.TempDir(), "git")
	script := `#!/bin/sh
receiving=""
for argument in "$@"; do
	case "$argument" in receive-pack) receiving=1 ;; --advertise-refs) receiving="" ; break ;; esac
done
[ -n "$receiving" ] && touch ` + started + `
exec git "$@"
`
	require.NoError(t, os.WriteFile(program, []byte(script), 0o700)) //nolint:gosec // G306: the test's own program, executed
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{GitProgram: program},
	})
	project(t, application)
	requested := requestPushed(t, application)
	body, client := io.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	request, err := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPost, application.Server.URL+"/git/builder.git/git-receive-pack", body)
	require.NoError(t, err)
	request.SetBasicAuth(requested.ID.String(), *requested.PushToken)
	request.Header.Set("Content-Type", "application/x-git-receive-pack-request")
	answered := make(chan error, 1)
	go func() {
		response, err := application.Server.Client().Do(request)
		if err == nil {
			_, err = io.Copy(io.Discard, response.Body)
			err = errors.Join(err, response.Body.Close())
		}
		answered <- err
	}()
	_, err = io.WriteString(client, "00a4") // a command's length, and then silence
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := os.Stat(started)
		return err == nil
	}, 30*time.Second, 10*time.Millisecond, "receive-pack reads the push") // and waits for the rest of the command

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	select {
	case err := <-answered:
		_ = err // the push's answer or a cut connection: either way it ended
	case <-time.After(30 * time.Second):
		t.Fatal("the stalled push outlived the pause")
	}
	event := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "git.input_interrupted": "true"})
	require.Equal(t, "/git/builder.git/git-receive-pack", event["request"].(map[string]any)["path"])
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
}
