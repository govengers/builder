package execute

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/govengers/builder/internal/runner/protocol"
)

// Session is the agent's side of one runner's socket (B87): it accepts the first connection only,
// then closes its listener and removes the socket's file, and reads the runner's frames in order.
type Session struct {
	listener *net.UnixListener
	path     string

	connection net.Conn
	writing    sync.Mutex
	messages   chan protocol.Message
	ended      chan struct{}
	done       chan struct{} // closed by Close: nobody reads Messages any more
	closing    sync.Once
	err        error // why the reading ended: nil before, io.EOF for a clean close
}

// Listen creates the runner's socket at path, open to every user: the runner runs under the
// sandbox's uid (B90). Its directory is mounted read-only into the sandbox at /run/builder.
func Listen(path string) (*Session, error) {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen for the runner at %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o666); err != nil { //nolint:gosec // G302: the sandbox's user connects to it
		return nil, errors.Join(fmt.Errorf("open the runner's socket: %w", err), listener.Close())
	}
	return &Session{listener: listener, path: path, messages: make(chan protocol.Message, 64), ended: make(chan struct{}), done: make(chan struct{})}, nil
}

// Accept takes the runner's first connection by deadline, closes the listener, which removes the
// socket's file, and answers the runner's hello; the frames that follow arrive on Messages.
func (s *Session) Accept(ctx context.Context, deadline time.Time) (protocol.Hello, error) {
	if err := s.listener.SetDeadline(deadline); err != nil {
		return protocol.Hello{}, err
	}
	stop := context.AfterFunc(ctx, func() { _ = s.listener.SetDeadline(time.Now()) })
	connection, err := s.listener.Accept()
	stop()
	closeErr := s.listener.Close()
	if err != nil {
		return protocol.Hello{}, fmt.Errorf("the runner did not connect: %w", err)
	}
	if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		_ = connection.Close()
		return protocol.Hello{}, closeErr
	}
	s.connection = connection
	frame, err := protocol.ReadFrame(connection)
	if err != nil {
		return protocol.Hello{}, fmt.Errorf("the runner's hello: %w", err)
	}
	message, err := protocol.DecodeFromRunner(frame)
	if err != nil {
		return protocol.Hello{}, fmt.Errorf("the runner's hello: %w", err)
	}
	hello, isHello := message.(protocol.Hello)
	if !isHello || hello.Version != protocol.Version {
		return protocol.Hello{}, fmt.Errorf("the runner's first frame is %s, not its hello of version %d: %w", frame.Type, protocol.Version, protocol.ErrBroken)
	}
	go s.read()
	return hello, nil
}

// read hands the runner's frames to Messages until the connection ends or a frame breaks the
// protocol; then Ended is closed with Err set.
func (s *Session) read() {
	defer close(s.ended)
	for {
		frame, err := protocol.ReadFrame(s.connection)
		if err != nil {
			s.err = err
			return
		}
		message, err := protocol.DecodeFromRunner(frame)
		if err != nil {
			s.err = err
			return
		}
		select {
		case s.messages <- message:
		case <-s.done:
			return
		}
	}
}

// Messages are the runner's frames after its hello, in order.
func (s *Session) Messages() <-chan protocol.Message { return s.messages }

// Ended is closed when the connection ended or broke the protocol; Err says why.
func (s *Session) Ended() <-chan struct{} { return s.ended }

// Err is why the reading ended, once Ended is closed.
func (s *Session) Err() error { return s.err }

// Send writes one message to the runner.
func (s *Session) Send(message protocol.Message) error {
	frame, err := protocol.Encode(message)
	if err != nil {
		return err
	}
	s.writing.Lock()
	defer s.writing.Unlock()
	if s.connection == nil {
		return errors.New("send to the runner: no connection")
	}
	return protocol.WriteFrame(s.connection, frame)
}

// Close ends the connection and the listener, if still open, and removes the socket's file.
func (s *Session) Close() error {
	s.closing.Do(func() { close(s.done) })
	var errs []error
	if s.connection != nil {
		errs = append(errs, s.connection.Close())
	}
	if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		errs = append(errs, err)
	}
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
