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
	connecting sync.Mutex // guards connection and closed: Accept publishes, Close ends
	closed     bool
	writing    sync.Mutex // one frame at a time
	messages   chan protocol.Message
	ended      chan struct{}
	done       chan struct{} // closed by Close: nobody reads Messages any more
	closing    sync.Once
	err        error // why the reading ended: nil before, io.EOF for a clean close

	decode   func(frame protocol.Frame) (protocol.Message, error) // protocol.DecodeFromRunner; a test's seam
	accepted func()                                               // runs before Accept publishes the connection; a test's seam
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
	return &Session{
		listener: listener, path: path, messages: make(chan protocol.Message, 64), ended: make(chan struct{}), done: make(chan struct{}),
		decode: protocol.DecodeFromRunner, accepted: func() {},
	}, nil
}

// Accept takes the runner's first connection and its hello by deadline, closes the listener,
// which removes the socket's file, and answers the hello; the frames that follow arrive on
// Messages. The context's end interrupts both waits.
func (s *Session) Accept(ctx context.Context, deadline time.Time) (protocol.Hello, error) {
	if err := s.listener.SetDeadline(deadline); err != nil {
		return protocol.Hello{}, err
	}
	stopListening := context.AfterFunc(ctx, func() { _ = s.listener.SetDeadline(time.Now()) })
	connection, err := s.listener.Accept()
	stopListening()
	closeErr := s.listener.Close()
	if err != nil {
		return protocol.Hello{}, fmt.Errorf("the runner did not connect: %w", err)
	}
	if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
		_ = connection.Close()
		return protocol.Hello{}, closeErr
	}
	s.accepted()
	s.connecting.Lock()
	if s.closed { // Close came first: it cannot close what it did not see
		s.connecting.Unlock()
		_ = connection.Close()
		return protocol.Hello{}, errors.New("the runner's session is closed")
	}
	s.connection = connection
	s.connecting.Unlock()
	if err := connection.SetReadDeadline(deadline); err != nil {
		return protocol.Hello{}, err
	}
	stopReading := context.AfterFunc(ctx, func() { _ = connection.SetReadDeadline(time.Now()) })
	frame, err := protocol.ReadFrame(connection)
	interrupted := !stopReading()
	if err != nil {
		return protocol.Hello{}, fmt.Errorf("the runner's hello: %w", err)
	}
	if interrupted { // the frame came, but the deadline set by the context's end must not stay
		return protocol.Hello{}, fmt.Errorf("the runner's hello: %w", ctx.Err())
	}
	if err := connection.SetReadDeadline(time.Time{}); err != nil { // the frames that follow wait as long as the command runs
		return protocol.Hello{}, err
	}
	message, err := s.decode(frame)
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
	defer func() { // a panic ends this connection's reading, never the agent (CON-001)
		if recovered := recover(); recovered != nil {
			s.err = fmt.Errorf("the runner's frames: %w: panic: %v", protocol.ErrBroken, recovered)
		}
	}()
	for {
		frame, err := protocol.ReadFrame(s.connection)
		if err != nil {
			s.err = err
			return
		}
		message, err := s.decode(frame)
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

// Send writes one message to the runner by deadline: a runner that stopped reading is a lost
// connection, never a blocked agent. Close interrupts a write.
func (s *Session) Send(message protocol.Message, deadline time.Time) error {
	frame, err := protocol.Encode(message)
	if err != nil {
		return err
	}
	s.writing.Lock()
	defer s.writing.Unlock()
	connection := s.current()
	if connection == nil {
		return errors.New("send to the runner: no connection")
	}
	if err := connection.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("send to the runner: %w", err)
	}
	if err := protocol.WriteFrame(connection, frame); err != nil {
		return fmt.Errorf("send to the runner: %w", err)
	}
	return nil
}

// Close ends the connection and the listener, if still open, and removes the socket's file.
func (s *Session) Close() error {
	s.closing.Do(func() { close(s.done) })
	var errs []error
	s.connecting.Lock()
	s.closed = true
	connection := s.connection
	s.connecting.Unlock()
	if connection != nil {
		errs = append(errs, connection.Close()) // a blocked write returns
	}
	if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		errs = append(errs, err)
	}
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// current is the runner's connection, nil before Accept took it. A blocked Send holds writing,
// so Close reads it through its own lock.
func (s *Session) current() net.Conn {
	s.connecting.Lock()
	defer s.connecting.Unlock()
	return s.connection
}
