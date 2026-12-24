package main

import (
	"io"
	"log"
	"os"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/server"
)

// newOutput is where the server writes, and what writes it out at the end: standard error itself,
// and with standbys a queue before it that never blocks (B173), for the leadership, the dispatch and
// the requests all write there, and a standby waits to take over from a server that hangs. The log
// package's lines, net/http's among them, take the same way. The queue is written out within a
// second.
func newOutput(standbys bool, registerer prometheus.Registerer) (io.Writer, func() error, error) {
	if !standbys {
		return os.Stderr, func() error { return nil }, nil // the file itself: the development logs colour a terminal
	}
	queued, err := server.NewQueuedOutput(&server.QueuedOutputOptions{Writer: os.Stderr, Registerer: registerer})
	if err != nil {
		return nil, nil, err
	}
	log.SetOutput(queued)
	return queued, queued.Close, nil
}

// exit writes the output out, within its bound, and ends the process: every forced end of a server
// that may have queued lines goes through it.
func exit(status int, closeOutput func() error) {
	writtenThen(closeOutput, os.Exit)(status)
}

// writtenThen ends a process by end once its output is written out, or given up on.
func writtenThen(closeOutput func() error, end func(status int)) func(status int) {
	return func(status int) {
		_ = closeOutput() // what did not go out within the bound is lost with the process
		end(status)
	}
}
