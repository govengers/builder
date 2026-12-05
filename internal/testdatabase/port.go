package testdatabase

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"syscall"
)

// The ports of restartable clusters lie below every operating system's ephemeral range (Linux's
// begins at 32768, macOS's at 49152): no listener on port 0 and no outgoing connection is ever
// given one, so only another cluster of the tests may want it, and the reservation keeps it out.
const (
	portLow  = 20000
	portHigh = 32000
)

// portReservation is a port a cluster holds for its whole life, across its stops and starts: an
// exclusive flock on a file of the port under os.TempDir(), which every test process of the
// repository respects. It is a lock on a file, not on the port: PostgreSQL binds the port freely.
type portReservation struct {
	port uint32
	lock *os.File // nil for a port a test hands over without a lock
}

// release gives the port back. The lock file stays: removing it would let a process that opened
// it before the removal and one that creates it again both hold "the" lock.
func (p *portReservation) release() {
	if p.lock == nil {
		return
	}
	_ = syscall.Flock(int(p.lock.Fd()), syscall.LOCK_UN)
	_ = p.lock.Close()
	p.lock = nil
}

// portPicker reserves the port of a cluster's first start; reservePort in use, a test's own in
// the package's tests.
type portPicker func() (*portReservation, error)

// errPortNotFree is a port another cluster holds or something listens on.
var errPortNotFree = errors.New("the port is not free")

// reservePort reserves a port of [portLow, portHigh) that no other cluster holds and nothing
// listens on now, beginning at a random one.
func reservePort() (*portReservation, error) {
	span := uint32(portHigh - portLow)
	first := rand.Uint32N(span) //nolint:gosec // G404: a spread over the range, no secret
	for offset := range span {
		reservation, err := tryReservePort(portLow + (first+offset)%span)
		if !errors.Is(err, errPortNotFree) {
			return reservation, err
		}
	}
	return nil, fmt.Errorf("no port of %d to %d is free for a cluster", portLow, portHigh)
}

// tryReservePort reserves port if no other cluster holds it and nothing listens on it, else
// errPortNotFree.
func tryReservePort(port uint32) (*portReservation, error) {
	path := filepath.Join(os.TempDir(), fmt.Sprintf("builder-testdatabase-port-%d.lock", port))
	lock, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // G304: a path of the port's own number
	if errors.Is(err, os.ErrPermission) {
		// Another user's lock file in a shared temporary directory: that user's port.
		return nil, fmt.Errorf("port %d's lock belongs to another user: %w", port, errPortNotFree)
	}
	if err != nil {
		return nil, fmt.Errorf("lock of port %d: %w", port, err)
	}
	err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, os.ErrPermission) {
		_ = lock.Close()
		return nil, fmt.Errorf("port %d is another cluster's: %w", port, errPortNotFree)
	}
	if err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("lock of port %d: %w", port, err)
	}
	reservation := &portReservation{port: port, lock: lock}
	if !listenable(port) {
		reservation.release()
		return nil, fmt.Errorf("something outside the tests listens on port %d: %w", port, errPortNotFree)
	}
	return reservation, nil
}

// listenable says whether a listener could take port on the loopback interface now.
func listenable(port uint32) bool {
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port)) //nolint:noctx // a probe of a moment
	if err != nil {
		return false
	}
	_ = listener.Close()
	return true
}
