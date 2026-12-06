package service

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// exitingRemote is a remote whose receive-pack ends at once, by itself, without reading its input
// to its end, as a receive-pack that crashed or was killed does.
type exitingRemote struct{ Remote }

func (exitingRemote) Receive(context.Context, uuid.UUID, uuid.UUID, io.Reader, io.Writer) error {
	return errors.New("receive-pack: exit status 137")
}

// stalledBody is a push's body whose client went silent: a read waits until it is interrupted.
type stalledBody struct {
	once        sync.Once
	interrupted chan struct{}
}

func (b *stalledBody) Read([]byte) (int, error) {
	<-b.interrupted
	return 0, errors.New("the read's deadline passed")
}

func (b *stalledBody) interrupt() { b.once.Do(func() { close(b.interrupted) }) }

// A receive-pack that ends by itself while its client is silent ends the read of the push's body:
// the receive returns with its context still alive, and nothing reads the body after it.
func TestAReceiveWhoseReceivePackEndedByItselfEndsItsBodysRead(t *testing.T) {
	t.Parallel()
	body := &stalledBody{interrupted: make(chan struct{})}
	t.Cleanup(body.interrupt)
	intake := &IntakeService{remote: exitingRemote{}}
	push := Push{Project: uuid.New(), Run: uuid.New(), InterruptInput: body.interrupt}

	received := make(chan error, 1)
	go func() { received <- intake.receive(t.Context(), push, body, io.Discard) }()
	select {
	case err := <-received:
		require.Error(t, err, "receive-pack's own end")
	case <-time.After(10 * time.Second):
		t.Fatal("the receive waited for the silent body after receive-pack ended")
	}
	select {
	case <-body.interrupted:
	default:
		t.Fatal("the body's read was not interrupted")
	}
}
