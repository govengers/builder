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

// endlessBody is a client that keeps sending.
type endlessBody struct{}

func (endlessBody) Read(buffer []byte) (int, error) { return len(buffer), nil }

// A receive-pack that is gone while its client still sends ends the copy too: its write into the
// pipe nobody reads any more fails once the pipe's reader is closed.
func TestAReceiveWhoseClientStillSendsEndsWithItsReceivePack(t *testing.T) {
	t.Parallel()
	intake := &IntakeService{remote: exitingRemote{}}
	received := make(chan error, 1)
	go func() {
		received <- intake.receive(t.Context(), Push{InterruptInput: func() {}}, endlessBody{}, io.Discard)
	}()
	select {
	case err := <-received:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the copy stayed blocked on the full pipe")
	}
}

// panickingRemote is a remote whose Receive panics.
type panickingRemote struct{ Remote }

func (panickingRemote) Receive(context.Context, uuid.UUID, uuid.UUID, io.Reader, io.Writer) error {
	panic("the remote broke")
}

// A receive whose remote panics still ends its copy: no read of the body outlives the handler,
// which the server's recovery keeps alive.
func TestAReceiveThatPanicsEndsItsBodysRead(t *testing.T) {
	t.Parallel()
	body := &stalledBody{interrupted: make(chan struct{})}
	t.Cleanup(body.interrupt)
	intake := &IntakeService{remote: panickingRemote{}}
	func() {
		defer func() { require.NotNil(t, recover()) }()
		_ = intake.receive(t.Context(), Push{InterruptInput: body.interrupt}, body, io.Discard)
	}()
	select {
	case <-body.interrupted:
	default:
		t.Fatal("the body's read outlived the receive")
	}
}
