package testapplication

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// SwallowingProxy stands between a pool and its database, so that a test can make the sessions
// open then hear nothing any more: what either side sends is dropped and no socket is closed, as
// with a database whose machine or disk stopped answering. A session opened later is forwarded.
type SwallowingProxy struct {
	listener net.Listener
	mutex    sync.Mutex
	network  string // the database's, as the first session would have dialled it
	target   string
	sessions []*swallowedSession
	sent     chan string
}

type swallowedSession struct {
	client, database net.Conn
	silent           atomic.Bool
}

// NewSwallowingProxy starts a proxy that lives as long as the test.
func NewSwallowingProxy(test testing.TB) *SwallowingProxy {
	test.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.WithoutCancel(test.Context()), "tcp", "127.0.0.1:0")
	require.NoError(test, err)
	proxy := &SwallowingProxy{listener: listener, sent: make(chan string, 1024)}
	var forwarding sync.WaitGroup
	forwarding.Go(func() { proxy.accept(&forwarding) })
	test.Cleanup(func() {
		require.NoError(test, listener.Close())
		proxy.Close()
		forwarding.Wait()
	})
	return proxy
}

// Redirect is dial with every session led through the proxy.
func (p *SwallowingProxy) Redirect(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		p.mutex.Lock()
		p.network, p.target = network, address
		p.mutex.Unlock()
		return dial(ctx, "tcp", p.listener.Addr().String())
	}
}

// Swallow drops from now on whatever the sessions open now send and are sent.
func (p *SwallowingProxy) Swallow() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	for _, session := range p.sessions {
		session.silent.Store(true)
	}
}

// Sent gives, for each piece a swallowed session's client sent, the client's address (its
// LocalAddr): the statement is out, and no answer to it will come.
func (p *SwallowingProxy) Sent() <-chan string { return p.sent }

func (p *SwallowingProxy) accept(forwarding *sync.WaitGroup) {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mutex.Lock()
		database, err := net.Dial(p.network, p.target) //nolint:noctx // a test's own database
		if err != nil {
			p.mutex.Unlock()
			_ = client.Close() // the client's next attempt says enough
			continue
		}
		session := &swallowedSession{client: client, database: database}
		p.sessions = append(p.sessions, session)
		p.mutex.Unlock()
		forwarding.Go(func() {
			address := client.RemoteAddr().String()
			p.forward(session, database, client, func() {
				select {
				case p.sent <- address:
				default: // nobody counts so many
				}
			})
			_ = database.Close() // the client left: its backend ends
		})
		forwarding.Go(func() {
			p.forward(session, client, database, func() {})
			if !session.silent.Load() {
				_ = client.Close()
			}
		})
	}
}

// forward copies source to destination until source ends; a silent session's pieces are dropped
// and told.
func (p *SwallowingProxy) forward(session *swallowedSession, destination io.Writer, source io.Reader, dropped func()) {
	buffer := make([]byte, 32<<10)
	for {
		read, err := source.Read(buffer)
		switch {
		case read > 0 && session.silent.Load():
			dropped()
		case read > 0:
			if _, failed := destination.Write(buffer[:read]); failed != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// Close ends every session through the proxy, so that whoever still waits for one ends.
func (p *SwallowingProxy) Close() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	for _, session := range p.sessions {
		_ = session.client.Close()
		_ = session.database.Close()
	}
}
