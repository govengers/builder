package main

import (
	"io"
	"net"
	"net/http"
	"sync"
)

// acceptedConnections is a listener that knows the connections it accepted, so that a paused
// leader with standbys can let go of every one (B162): a follower of a log, a browser, an idle
// HTTP connection. Without that a leader cut off from its database but alive would go on
// answering them, and they would never look for the next one.
type acceptedConnections struct {
	net.Listener

	mutex sync.Mutex
	open  map[*acceptedConnection]struct{}
	// awaited are the connections a drain waits for, answeredAll closed once none is left.
	awaited     map[*acceptedConnection]struct{}
	answeredAll chan struct{}
}

func newAcceptedConnections(listener net.Listener) *acceptedConnections {
	return &acceptedConnections{Listener: listener, open: map[*acceptedConnection]struct{}{}}
}

// Accept implements net.Listener.
func (l *acceptedConnections) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	accepted := &acceptedConnection{Conn: connection, of: l}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.open[accepted] = struct{}{}
	return accepted, nil
}

// dismissable is listener as the server serves it: with standbys one whose open connections a
// dismissal can reset (B162), without them listener itself and nil.
func dismissable(listener net.Listener, standbys bool) (net.Listener, *acceptedConnections) {
	if !standbys {
		return listener, nil
	}
	accepted := newAcceptedConnections(listener)
	return accepted, accepted
}

// take takes every connection open now; reset closes those, and no later one, with a reset, so
// that no client takes a cut answer for a whole one. Each stays known until its reset is done, so
// that a drain's cut meanwhile resets it too, or waits for this reset of it.
func (l *acceptedConnections) take() (reset func()) {
	taken := l.matching(func(*acceptedConnection) bool { return true })
	return func() { l.reset(taken) }
}

// matching are the open connections that match, a snapshot; match runs under the mutex.
func (l *acceptedConnections) matching(match func(connection *acceptedConnection) bool) []*acceptedConnection {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	var matched []*acceptedConnection
	for connection := range l.open {
		if match(connection) {
			matched = append(matched, connection)
		}
	}
	return matched
}

// reset resets the connections; once it returned every one of them is reset, whoever did it.
func (l *acceptedConnections) reset(connections []*acceptedConnection) {
	for _, connection := range connections {
		connection.resetting.Do(func() { resetConnection(connection) })
		l.forget(connection)
	}
}

// forget drops a connection that is closed.
func (l *acceptedConnections) forget(connection *acceptedConnection) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.open, connection)
	l.done(connection)
}

type acceptedConnection struct {
	net.Conn
	of *acceptedConnections
	// state is the server's last word on it, guarded by the listener's mutex.
	state http.ConnState
	// spared are the requests under way on it that a drain neither waits for nor cuts.
	spared int
	// resetting makes one reset of it, which everybody else who resets it waits for.
	resetting sync.Once
}

// spare takes the connection of that remote address out of a drain's wait and cut until release:
// it carries a replica's request.
func (l *acceptedConnections) spare(remote string) (release func()) {
	found := l.matching(func(connection *acceptedConnection) bool { return connection.RemoteAddr().String() == remote })
	l.mutex.Lock()
	defer l.mutex.Unlock()
	for _, connection := range found {
		connection.spared++
		l.done(connection)
	}
	return func() {
		l.mutex.Lock()
		defer l.mutex.Unlock()
		for _, connection := range found {
			connection.spared--
		}
	}
}

// observe is the server's ConnState: it keeps which connections carry a request, and tells a
// waiting drain once those it waits for are answered.
func (l *acceptedConnections) observe(connection net.Conn, state http.ConnState) {
	accepted, ours := connection.(*acceptedConnection)
	if !ours {
		return
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	accepted.state = state
	if state != http.StateActive {
		l.done(accepted)
	}
}

// done takes connection off those a drain waits for; the caller holds the mutex.
func (l *acceptedConnections) done(connection *acceptedConnection) {
	if _, waited := l.awaited[connection]; !waited {
		return
	}
	delete(l.awaited, connection)
	if len(l.awaited) == 0 {
		close(l.answeredAll)
	}
}

// answered is closed once every request under way now is answered and its answer written out, or
// its connection gone or given to a socket. It may be asked once.
func (l *acceptedConnections) answered() <-chan struct{} {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.awaited, l.answeredAll = map[*acceptedConnection]struct{}{}, make(chan struct{})
	for connection := range l.open {
		if connection.state == http.StateActive && connection.spared == 0 {
			l.awaited[connection] = struct{}{}
		}
	}
	if len(l.awaited) == 0 {
		close(l.answeredAll)
	}
	return l.answeredAll
}

// cut resets every connection that carries something, a request under way or a socket, and is not
// spared, and answers how many; one that only waits for its next request is left to close in order, since a
// reset could take the last answer with it.
func (l *acceptedConnections) cut() int {
	busy := l.matching(func(connection *acceptedConnection) bool {
		return connection.state != http.StateIdle && connection.spared == 0
	})
	l.reset(busy)
	return len(busy)
}

// resetConnection closes connection with a reset, so that no client takes a cut answer for a whole one.
func resetConnection(connection *acceptedConnection) {
	if tcp, isTCP := connection.Conn.(*net.TCPConn); isTCP {
		_ = tcp.SetLinger(0) // a socket already closed has nothing to reset
	}
	_ = connection.Conn.Close()
}

// CloseWrite is the TCP connection's, which net/http asks for: the half close behind an answer to
// a request it did not read to its end.
func (c *acceptedConnection) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return nil
}

// ReadFrom implements io.ReaderFrom: the TCP connection's copies a file without reading it.
func (c *acceptedConnection) ReadFrom(source io.Reader) (int64, error) {
	return io.Copy(c.Conn, source)
}

// Close implements net.Conn.
func (c *acceptedConnection) Close() error {
	c.of.forget(c)
	return c.Conn.Close()
}
