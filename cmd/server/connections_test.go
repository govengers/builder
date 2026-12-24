package main

import (
	"io"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResetCutsEveryAcceptedConnectionSoThatNoAnswerLooksWhole(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := newAcceptedConnections(listener)
	release := make(chan struct{})
	server := newServer("", http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(writer, "first line\n")
		_ = http.NewResponseController(writer).Flush()
		<-release
	}))
	served := make(chan error, 1)
	go func() { served <- server.Serve(accepted) }()
	t.Cleanup(func() {
		close(release)
		_ = server.Close()
		require.ErrorIs(t, <-served, http.ErrServerClosed)
	})
	client := &http.Client{Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String(), nil)
	require.NoError(t, err)
	response, err := client.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	read := make([]byte, len("first line\n"))
	_, err = io.ReadFull(response.Body, read)
	require.NoError(t, err)

	// What is taken at the deadline is reset; a connection accepted after it, by a server that may
	// lead again by the time of the reset, stays.
	reset := accepted.take()
	later, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = later.Close() }()
	require.Eventually(t, func() bool {
		accepted.mutex.Lock()
		defer accepted.mutex.Unlock()
		for connection := range accepted.open {
			if connection.RemoteAddr().String() == later.LocalAddr().String() {
				return true
			}
		}
		return false
	}, time.Minute, time.Millisecond, "the later connection is accepted")
	reset()
	_, err = io.WriteString(later, "GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
	require.NoError(t, err)
	status := make([]byte, len("HTTP/1.1 200 OK"))
	_, err = io.ReadFull(later, status)
	require.NoError(t, err, "the later connection still serves")
	_, err = io.ReadAll(response.Body)
	require.ErrorIs(t, err, syscall.ECONNRESET, "reset, not closed: a followed answer ends with an error, never as complete")
}

// Without standbys nothing is wrapped; with them a connection still half closes and copies as its
// TCP connection does, which net/http asks each for.
func TestOnlyWithStandbysIsAConnectionWrappedAndItStaysATCPOne(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()
	plain, none := dismissable(listener, false)
	require.Same(t, listener, plain)
	require.Nil(t, none)

	wrapped, accepted := dismissable(listener, true)
	require.NotNil(t, accepted)
	client, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()
	server, err := wrapped.Accept()
	require.NoError(t, err)
	defer func() { require.NoError(t, server.Close()) }()
	require.Implements(t, (*io.ReaderFrom)(nil), server)
	half, ok := server.(interface{ CloseWrite() error })
	require.True(t, ok)
	_, err = io.Copy(server, strings.NewReader("answer"))
	require.NoError(t, err)
	require.NoError(t, half.CloseWrite())
	answered, err := io.ReadAll(client)
	require.NoError(t, err)
	require.Equal(t, "answer", string(answered))
	_, err = io.WriteString(client, "more")
	require.NoError(t, err, "the other direction stays open")
}

// A drain waits for the requests under way and no longer, and cuts what still carries one; a
// connection that waits for its next request is not reset.
func TestADrainWaitsForTheRequestsUnderWayAndCutsWhatIsLeft(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := newAcceptedConnections(listener)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	// the server says that a connection waits for more after its client has the answer
	idle := make(chan struct{}, 2)
	observe := func(connection net.Conn, state http.ConnState) {
		accepted.observe(connection, state)
		if state == http.StateIdle {
			idle <- struct{}{}
		}
	}
	server := &http.Server{ReadHeaderTimeout: time.Minute, ConnState: observe, Handler: http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/quick" {
			return
		}
		entered <- struct{}{}
		if request.URL.Path == "/slow" {
			<-release
			return
		}
		<-request.Context().Done() // until its connection is gone
	})}
	served := make(chan error, 1)
	go func() { served <- server.Serve(accepted) }()
	defer func() {
		require.NoError(t, server.Close())
		require.ErrorIs(t, <-served, http.ErrServerClosed)
	}()
	get := func(path string) <-chan error {
		done := make(chan error, 1)
		client := &http.Client{Transport: &http.Transport{}}
		t.Cleanup(client.CloseIdleConnections)
		go func() {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+listener.Addr().String()+path, http.NoBody)
			if err == nil {
				var response *http.Response
				if response, err = client.Do(request); err == nil {
					err = response.Body.Close()
				}
			}
			done <- err
		}()
		return done
	}
	require.NoError(t, <-get("/quick")) // leaves a connection that waits for more
	slow, endless := get("/slow"), get("/endless")
	<-entered
	<-entered

	answered := accepted.answered()
	select {
	case <-answered:
		t.Fatal("two requests are under way")
	default:
	}
	close(release)
	require.NoError(t, <-slow)
	<-idle
	<-idle // the quick one's and the slow one's
	select {
	case <-answered:
		t.Fatal("one request is still under way")
	default:
	}

	require.Equal(t, 1, accepted.cut(), "the endless one, neither of those that wait for more")
	require.Error(t, <-endless, "cut, never a clean answer")
	select {
	case <-answered:
	case <-time.After(time.Minute):
		t.Fatal("nothing is under way any more")
	}
}

// A connection a dismissal took stays one the drain's cut resets until its reset is done: a stop
// between the two must not leave a request under way to be answered.
func TestACutResetsWhatADismissalTookAndHasNotResetYet(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()
	accepted := newAcceptedConnections(listener)
	client, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	defer func() { require.NoError(t, client.Close()) }()
	server, err := accepted.Accept()
	require.NoError(t, err)

	letGo := accepted.take()
	require.Equal(t, 1, accepted.cut())
	_, err = client.Read(make([]byte, 1))
	require.ErrorIs(t, err, syscall.ECONNRESET, "reset by the cut, before the dismissal got to it")
	letGo()
	require.Zero(t, accepted.cut(), "and known no longer")
	require.Error(t, server.Close(), "already closed")
}
