// Package serverconn connects the server's clients, the agent and the CLI, to it. A connection
// whose other end is gone, the leader's node or the one of the ingress in front of it, says
// nothing: without the bounds here a client keeps using it until TCP gives up, minutes later.
package serverconn

import (
	"errors"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"
)

const (
	// A connection with nothing in flight is asked whether its other end is there.
	idleAfter  = 5 * time.Second
	probeEvery = 2 * time.Second
	probes     = 3
	// unanswered ends a connection whose sent bytes nobody acknowledges, where the system can.
	unanswered = 10 * time.Second
	// An HTTP/2 connection carries every request at once and outlives the ones given up, so its
	// silence is asked after by HTTP/2 as well.
	pingAfter  = 5 * time.Second
	pingAnswer = 5 * time.Second
)

// Which dialer a connection takes: Dialer, with the bound of unacknowledged bytes, only where
// both hold, its requests are small and nothing else watches the connection: the CLI's, the relay's
// (upload-pack alone, never an upload), the log followers' and the address publisher's.
// KeepaliveDialer where one does not: file transfers send files, and their stall window watches
// them; the agent's socket sends logs and has a heartbeat of its own, and a server that stalls on
// its disk while logs fill the window must not lose all its agents at once. The bound counts a
// receiver that reads nothing as unacknowledged: over HTTP/1.1 it would cut such a send.

// Dialer dials connections that end once their other end is gone, unacknowledged bytes included.
// connect bounds the dial, 0 for no bound of its own.
func Dialer(connect time.Duration) *net.Dialer {
	dialer := KeepaliveDialer(connect)
	dialer.Control = bound
	return dialer
}

// KeepaliveDialer is Dialer without the bound of unacknowledged bytes: an idle connection whose
// other end is gone ends all the same.
func KeepaliveDialer(connect time.Duration) *net.Dialer {
	return &net.Dialer{
		Timeout:         connect,
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: idleAfter, Interval: probeEvery, Count: probes},
	}
}

// Transport has transport dial by dialer, one of this package's, and ping a silent connection
// where it speaks HTTP/2, and answers it.
func Transport(transport *http.Transport, dialer *net.Dialer) *http.Transport {
	transport.DialContext = dialer.DialContext
	transport.HTTP2 = &http.HTTP2Config{SendPingTimeout: pingAfter, PingTimeout: pingAnswer}
	return transport
}

// PingClientGo has the clusters' clients of client-go made from now on ping a silent HTTP/2
// connection as Transport does. They build their transports themselves and take the two waits
// from the environment, where a value already set stays.
func PingClientGo() error {
	var failed error
	for name, wait := range map[string]time.Duration{"HTTP2_READ_IDLE_TIMEOUT_SECONDS": pingAfter, "HTTP2_PING_TIMEOUT_SECONDS": pingAnswer} {
		if _, set := os.LookupEnv(name); !set {
			failed = errors.Join(failed, os.Setenv(name, strconv.Itoa(int(wait/time.Second))))
		}
	}
	return failed
}
