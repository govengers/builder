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
	var gone <-chan struct{}
	go func() {
		endBody, err := intake.receive(t.Context(), push, body, io.Discard)
		gone, _ = intake.endBodyRead(t.Context(), func() {}, endBody, err == nil)
		received <- err
	}()
	select {
	case err := <-received:
		require.Error(t, err, "receive-pack's own end")
		require.NotNil(t, gone, "a receive-pack that failed: the request's end is taken as the client's")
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
		endBody, err := intake.receive(t.Context(), Push{InterruptInput: func() {}}, endlessBody{}, io.Discard)
		intake.endBodyRead(t.Context(), func() {}, endBody, err == nil)
		received <- err
	}()
	select {
	case err := <-received:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the copy stayed blocked on the full pipe")
	}
}

// takingRemote is a receive-pack that took the push well without reading its body to the end.
type takingRemote struct{ Remote }

func (takingRemote) Receive(context.Context, uuid.UUID, uuid.UUID, io.Reader, io.Writer) error {
	return nil
}

// After a push that went well the read of its body is waited for, and cut at once when the server
// stops or the request has ended; only a cut of a request that was still there is this server's.
func TestTheWaitForABodysEndEndsWithTheStopAndTheRequest(t *testing.T) {
	t.Parallel()
	for name, tested := range map[string]struct {
		stops, leaves, cutBySelf bool
	}{
		"the wait passes":       {cutBySelf: true},
		"the server stops":      {stops: true, cutBySelf: true},
		"the request has ended": {leaves: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			body := &stalledBody{interrupted: make(chan struct{})}
			t.Cleanup(body.interrupt)
			intake := &IntakeService{remote: takingRemote{}, stopping: make(chan struct{})}
			request, leave := context.WithCancel(t.Context())
			defer leave()
			endBody, err := intake.receive(request, Push{InterruptInput: body.interrupt}, body, io.Discard)
			require.NoError(t, err)
			if tested.stops {
				close(intake.stopping)
			}
			if tested.leaves {
				leave()
			}
			began := time.Now()

			released, heldTheWait := false, false
			gone, _ := intake.endBodyRead(request, func() {
				released = true
				select {
				case <-body.interrupted:
					heldTheWait = true
				default:
				}
			}, endBody, true)

			require.True(t, released)
			require.False(t, heldTheWait, "the hold is not kept while the body's end is waited for")
			require.Equal(t, tested.cutBySelf, gone == nil)

			require.Equal(t, !tested.stops && !tested.leaves, time.Since(began) >= bodyEndWait)
			select {
			case <-body.interrupted:
			default:
				t.Fatal("the body's read was not interrupted")
			}
		})
	}
}

// The client hears nothing from receive-pack's end on: the wait for the body's end and the
// recovery window behind it are together no longer than the window alone.
func TestTheWaitForABodysEndComesOutOfTheRecoveryWindow(t *testing.T) {
	t.Parallel()
	const window = 30 * time.Second
	body := &stalledBody{interrupted: make(chan struct{})}
	t.Cleanup(body.interrupt)
	intake := &IntakeService{remote: takingRemote{}, stopping: make(chan struct{}), recoveryTimeout: window, within: context.WithTimeout}
	endBody, err := intake.receive(t.Context(), Push{InterruptInput: body.interrupt}, body, io.Discard)
	require.NoError(t, err)
	ended := time.Now()

	_, waited := intake.endBodyRead(t.Context(), func() {}, endBody, true)
	recovering, stop := intake.recovery(t.Context(), waited)
	defer stop()

	require.Greater(t, waited, bodyEndWait/2) // measured from a moment after the wait's timer began
	deadline, bounded := recovering.Deadline()
	require.True(t, bounded)
	require.WithinDuration(t, ended.Add(window), deadline, bodyEndWait/2)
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
		_, _ = intake.receive(t.Context(), Push{InterruptInput: body.interrupt}, body, io.Discard)
	}()
	select {
	case <-body.interrupted:
	default:
		t.Fatal("the body's read outlived the receive")
	}
}
