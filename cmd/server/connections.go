package main

import (
	"net"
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

// take takes every connection open now; reset closes those, and no later one, with a reset, so
// that no client takes a cut answer for a whole one.
func (l *acceptedConnections) take() (reset func()) {
	l.mutex.Lock()
	open := l.open
	l.open = map[*acceptedConnection]struct{}{}
	l.mutex.Unlock()
	return func() {
		for connection := range open {
			if tcp, isTCP := connection.Conn.(*net.TCPConn); isTCP {
				_ = tcp.SetLinger(0) // a socket already closed has nothing to reset
			}
			_ = connection.Conn.Close()
		}
	}
}

type acceptedConnection struct {
	net.Conn
	of *acceptedConnections
}

// Close implements net.Conn.
func (c *acceptedConnection) Close() error {
	c.of.mutex.Lock()
	delete(c.of.open, c)
	c.of.mutex.Unlock()
	return c.Conn.Close()
}
