package leadership

import (
	"net"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/database"
)

// cutAfter is how long after a withdrawal the sockets of its sessions are closed: a commit that
// was sent before it keeps the whole of its bound.
const cutAfter = database.CommitTimeout

// fenced is connection as a session's socket of the admission generation, known to the cut.
func (l *Leader) fenced(connection net.Conn, generation uint64) *fencedConnection {
	socket := &fencedConnection{Conn: connection, leader: l, generation: generation}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.sockets[socket] = struct{}{}
	return socket
}

// Close closes the socket and forgets it.
func (c *fencedConnection) Close() error {
	c.leader.mutex.Lock()
	delete(c.leader.sockets, c)
	c.leader.mutex.Unlock()
	return c.Conn.Close()
}

// closeSocketsLocked orders the close, cutAfter from now, of every session's socket that is open
// now; one dialled later is not among them. Nothing else ends a statement that waits for the answer
// of a database that no longer gives one, on a context that neither its caller nor the fence ends
// (livewire's mutations): it holds its connection of the pool until TCP gives up, if ever. The
// session sends nothing since the withdrawal, so the close takes nothing from it but the wait. A
// stopping server cuts nothing: its own end does (B81, LAY-003). The caller holds the mutex.
func (l *Leader) closeSocketsLocked() {
	if len(l.sockets) == 0 || l.stopping() {
		return
	}
	withdrawn := l.sockets
	l.sockets = map[*fencedConnection]struct{}{}
	time.AfterFunc(cutAfter, func() { l.closeSockets(withdrawn) })
}

// closeSockets closes those of withdrawn that are still open, and says how many there were: a unit
// of work with its own wide event, none when every session ended by itself.
func (l *Leader) closeSockets(withdrawn map[*fencedConnection]struct{}) {
	open := 0
	for socket := range withdrawn {
		// an already closed one answers an error
		if socket.Conn.Close() == nil {
			open++
		}
	}
	if open == 0 {
		return
	}
	we := wideevent.Begin(l.options.Emitter, "leadership.sessions_cut")
	we.Int("leadership.sessions", open).Bool("degraded", true).Success()
	we.Emit()
}
