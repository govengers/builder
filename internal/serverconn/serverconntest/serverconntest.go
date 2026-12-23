//go:build linux || darwin

// Package serverconntest requires of a connection that serverconn dialed it.
package serverconntest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http/httptrace"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Connections are the connections the requests of a context got.
type Connections struct {
	mutex sync.Mutex
	got   []read
}

// read is a socket's options, taken while it was open.
type read struct {
	idle, interval, probes, unanswered int
	err                                error
}

// Watch answers ctx with the connections of its requests noted, those of WebSocket dials alike.
func Watch(ctx context.Context) (context.Context, *Connections) {
	connections := &Connections{}
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		options := optionsOf(info.Conn) // now: a request's end may close it
		connections.mutex.Lock()
		defer connections.mutex.Unlock()
		connections.got = append(connections.got, options)
	}}), connections
}

// Require requires that there were connections, each with the probes of a silent one and, where
// unanswered says so, the bound of unacknowledged bytes.
func (c *Connections) Require(test testing.TB, unanswered bool) {
	test.Helper()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	require.NotEmpty(test, c.got, "a request got a connection")
	for _, options := range c.got {
		options.require(test, unanswered)
	}
}

// Require is Connections.Require of one open connection.
func Require(test testing.TB, connection net.Conn, unanswered bool) {
	test.Helper()
	optionsOf(connection).require(test, unanswered)
}

func (r read) require(test testing.TB, unanswered bool) {
	test.Helper()
	require.NoError(test, r.err)
	assert.Equal(test, 5, r.idle, "seconds until a silent connection is probed")
	assert.Equal(test, 2, r.interval, "seconds between probes")
	assert.Equal(test, 3, r.probes, "probes")
	if unanswered {
		assert.Equal(test, unansweredValue, r.unanswered, "the bound of unacknowledged bytes")
	} else {
		assert.Zero(test, r.unanswered, "no bound of unacknowledged bytes")
	}
}

func optionsOf(connection net.Conn) (options read) {
	if wrapped, ok := connection.(interface{ NetConn() net.Conn }); ok {
		connection = wrapped.NetConn()
	}
	socket, ok := connection.(syscall.Conn)
	if !ok {
		return read{err: fmt.Errorf("no socket: %T", connection)}
	}
	raw, err := socket.SyscallConn()
	if err != nil {
		return read{err: err}
	}
	err = raw.Control(func(descriptor uintptr) {
		option := func(name int) int {
			value, failed := unix.GetsockoptInt(int(descriptor), unix.IPPROTO_TCP, name)
			options.err = errors.Join(options.err, failed)
			return value
		}
		options.idle, options.interval = option(idleOption), option(unix.TCP_KEEPINTVL)
		options.probes, options.unanswered = option(unix.TCP_KEEPCNT), option(unansweredOption)
	})
	options.err = errors.Join(options.err, err)
	return options
}
