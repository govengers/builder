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
// a session of the current generation pauses the server; one of before the last loss was ended by
// the drain or by the loss itself.
func (l *Leader) Lost(connection *pgx.Conn) {
	l.mutex.Lock()
	generation, known := l.sessions[connection]
	current := known && generation == l.generation
	l.mutex.Unlock()
	if current {
		l.lose(causeStatement, nil)
	}
}

// Unsettled is a writer's report of a write whose outcome it does not know: it was sent, and it
// failed by a timeout or a lost connection, so it may still commit. Its generation is the one its
// Fence named. While that generation lasts the server pauses, and the drain of the resume ends
// the write's session: once Await returns, the record holds the write's outcome, and only then may
// the writer read it back. A refusal of the admission (ErrNotLeading), or a fence that a pause
// ended, sent nothing new.
func (l *Leader) Unsettled(generation uint64, err error) {
	if err == nil || errors.Is(err, ErrNotLeading) {
		return
	}
	l.mutex.Lock()
	current := l.admitted && l.generation == generation
	l.mutex.Unlock()
	if current {
		l.lose(causeUnsettled, err)
	}
}

// fence is a context that ends with the generation it began in.
type fence struct {
	cancel context.CancelCauseFunc
}

// Fence bounds one unit of database work by the leadership (B81): the returned context ends with
// ErrNotLeading at the next loss, so a statement of it in flight is cancelled (pgx sends the
// cancel request; what that misses, the drain ends) and none of it starts after the loss. It is
// ended at once when no session is admitted. generation names the work for Unsettled. Call
// release when the work is done.
func (l *Leader) Fence(ctx context.Context) (fenced context.Context, release context.CancelFunc, generation uint64) {
	fencedContext, cancel := context.WithCancelCause(ctx)
	held := &fence{cancel: cancel}
	l.mutex.Lock()
	generation = l.generation
	if !l.admitted {
		l.mutex.Unlock()
		cancel(ErrNotLeading)
		return fencedContext, func() {}, generation
	}
	l.fences[held] = struct{}{}
	l.mutex.Unlock()
	return fencedContext, func() {
		l.mutex.Lock()
		delete(l.fences, held)
		l.mutex.Unlock()
		cancel(nil)
	}, generation
}

// FenceContext is Fence without the generation, for work that reports nothing to Unsettled: the
// router's requests, the socket's units, the jobs.
func (l *Leader) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	fenced, release, _ := l.Fence(ctx)
	return fenced, release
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
		leading, release, isLeading := l.leadingContext(ctx)
		if !isLeading {
			continue // paused again between the wait and here
		}
		err := work(leading)
		paused := leading.Err() != nil
		release()
		switch {
		case ctx.Err() != nil:
			return nil //nolint:nilerr // ctx ended: the server stops, whatever work answered
		case !paused:
			return err // work ended on its own
		}
	}
}

// leadingContext is a fenced child of ctx; isLeading is false, and nothing is made, when the
// server does not lead now.
func (l *Leader) leadingContext(ctx context.Context) (context.Context, context.CancelFunc, bool) {
	if state, _ := l.State(); state != StateLeading {
		return nil, nil, false
	}
	fenced, release := l.FenceContext(ctx)
	if fenced.Err() != nil {
		release()
		return nil, nil, false
	}
	return fenced, release, true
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
