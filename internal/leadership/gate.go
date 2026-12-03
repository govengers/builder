package leadership

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/govengers/livewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotLeading is what a session, a statement or a request gets while this server does not
// lead: on standby, or paused without its database.
var ErrNotLeading = errors.New("the server does not lead its installation now: it waits for its database")

// ConfigurePool makes configuration's sessions this process's (B81): named by the
// application_name of the installation and the process; opened only while admitted, refused
// before the dial, so a pause creates no backend the drain would find (a pause discards the pool on
// the client's side: no new session, and no session taken from the pool, so no new statement starts
// on it); and watched: a statement whose current session broke under it pauses the server like
// the loss of the lock session. Every connection made from a copy of the configuration's
// ConnConfig, the change feeds' among them, carries the name and the admission.
func (l *Leader) ConfigurePool(configuration *pgxpool.Config) {
	configuration.ConnConfig.RuntimeParams["application_name"] = l.name
	dial := configuration.ConnConfig.DialFunc
	configuration.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		if !l.isAdmitted() {
			return nil, ErrNotLeading
		}
		return dial(ctx, network, address)
	}
	configuration.AfterConnect = l.register
	configuration.BeforeClose = l.forget
	configuration.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		if !l.isAdmitted() {
			return false, ErrNotLeading // destroyed: a session of before the pause is never used again
		}
		return true, nil
	}
}

func (l *Leader) isAdmitted() bool {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.admitted
}

// register notes the generation a pool's session opened in.
func (l *Leader) register(_ context.Context, connection *pgx.Conn) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if !l.admitted {
		return ErrNotLeading
	}
	l.sessions[connection] = l.generation
	return nil
}

func (l *Leader) forget(connection *pgx.Conn) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.sessions, connection)
}

// Lost is the pool's report of a statement whose session broke under it (database.PoolConfig):
// a session opened since the last pause pauses the server; one of before it was ended by the
// drain or by the database's loss that paused it already.
func (l *Leader) Lost(connection *pgx.Conn) {
	l.mutex.Lock()
	generation, known := l.sessions[connection]
	current := known && generation == l.generation && l.state == StateLeading
	l.mutex.Unlock()
	if !current {
		return
	}
	select {
	case l.lost <- struct{}{}:
	default: // a pause is due already
	}
}

// State answers the current state and a channel closed at its next change.
func (l *Leader) State() (State, <-chan struct{}) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.state, l.changed
}

// Await waits until the server leads, or answers ctx's error.
func (l *Leader) Await(ctx context.Context) error {
	for {
		state, changed := l.State()
		if state == StateLeading {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// Available answers ErrNotLeading unless the server leads.
func (l *Leader) Available() error {
	if state, _ := l.State(); state != StateLeading {
		return ErrNotLeading
	}
	return nil
}

// Ready is readiness's check: a server that does not lead is not ready, with its state as the
// reason (B81: a standby or paused server answers /api/ready with 503, its liveness stays).
func (l *Leader) Ready(context.Context) error {
	if state, _ := l.State(); state != StateLeading {
		return fmt.Errorf("%s: %w", state, ErrNotLeading)
	}
	return nil
}

// WhileLeading runs work while the server leads: it starts work when the server leads, ends its
// context when the server stops leading and starts it again when the server leads again, until
// ctx ends (nil) or work returns on its own (its error).
func (l *Leader) WhileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	for {
		if err := l.Await(ctx); err != nil {
			return nil //nolint:nilerr // ctx ended: the server stops
		}
		leading, stop, isLeading := l.leadingContext(ctx)
		if !isLeading {
			continue // paused again between the wait and here
		}
		err := work(leading)
		paused := leading.Err() != nil
		stop()
		switch {
		case ctx.Err() != nil:
			return nil //nolint:nilerr // ctx ended: the server stops, whatever work answered
		case !paused:
			return err // work ended on its own
		}
	}
}

// leadingContext is a child of ctx that ends when the server stops leading; isLeading is false,
// and nothing is made, when it does not lead now.
func (l *Leader) leadingContext(ctx context.Context) (context.Context, context.CancelFunc, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.state != StateLeading {
		return nil, nil, false
	}
	leading, stop := context.WithCancel(ctx)
	l.whileLeading = append(l.whileLeading, stop)
	return leading, stop, true
}

// Feed is a change feed that listens only while the server leads (B1, B81): a pause ends its
// connection, which the gate would refuse anyway, and the resume listens again at once and
// resynchronises, instead of a reconnect waiting out its backoff.
func (l *Leader) Feed(feed livewire.ChangeFeed) livewire.ChangeFeed {
	return leadingFeed{leader: l, feed: feed}
}

type leadingFeed struct {
	leader *Leader
	feed   livewire.ChangeFeed
}

// Run implements livewire.ChangeFeed: it answers ctx's error when ctx ends.
func (f leadingFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	err := f.leader.WhileLeading(ctx, func(leading context.Context) error {
		return f.feed.Run(leading, onChange, onResync)
	})
	if err != nil {
		return err
	}
	return ctx.Err()
}
