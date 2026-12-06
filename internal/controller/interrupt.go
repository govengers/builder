package controller

import (
	"net/http"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// bodyInterrupter ends a waiting read of a request's body by setting the connection's read
// deadline to now, while it is armed: from the handler's start until disarm, which the handler
// defers. disarm waits for an interrupt that is running and keeps any later one from touching the
// connection, so no deadline lands on the next request of a kept-alive connection after the
// handler returned. A done interrupt is on the request's wide event.
type bodyInterrupter struct {
	mutex       sync.Mutex
	armed       bool
	interrupted bool
	deadline    func(time.Time) error
	we          *wideevent.Event
}

// newBodyInterrupter answers an armed interrupter and its disarm, which the handler defers: it is
// answered here so that a handler cannot take the one without the other.
func newBodyInterrupter(controller *http.ResponseController, we *wideevent.Event) (*bodyInterrupter, func()) {
	interrupter := &bodyInterrupter{armed: true, deadline: controller.SetReadDeadline, we: we}
	return interrupter, interrupter.disarm
}

// interrupt ends the body's read, once, while armed.
func (b *bodyInterrupter) interrupt() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if !b.armed || b.interrupted {
		return
	}
	b.interrupted = true
	if err := b.deadline(time.Now()); err != nil {
		b.we.Err("git.interrupt_error", err)
		return
	}
	b.we.Bool("git.input_interrupted", true)
}

// disarm ends the interrupter: an interrupt from now on does nothing.
func (b *bodyInterrupter) disarm() {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.armed = false
}
