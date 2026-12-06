package service_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
