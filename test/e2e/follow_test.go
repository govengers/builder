//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/pkg/api"
)

// A log stream whose path goes silent after the first line, both ways and without a close (a
// forwarder that hangs, a lost pong), is given up at the client's idle deadline and resumed from
// the offset reached: the follower gets the whole log and the end frame.
func TestAFollowResumesALogStreamWhosePathWentSilent(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "sh", "-c", `echo first line; sleep 2; echo second line`),
	}}, nil)
	require.NoError(t, err)
	run := server.submit(t, admin, "green")
	proxy := silencingProxy(t, server.serverURL[len("http://"):], []byte("first line\n"))
	follower, err := follow.New(&follow.Options{ServerURL: proxy, APIKey: adminKey, IdleTimeout: time.Second, InitialBackoff: 10 * time.Millisecond})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var log bytes.Buffer
	var offsets []int64

	end, err := follower.Follow(ctx, run.ID.String(), 0, &log, func(offset int64, _ int) { offsets = append(offsets, offset) })

	require.NoError(t, err, "the log so far: %q", log.String())
	require.Equal(t, "first line\nsecond line\n", log.String())
	require.Equal(t, "green", end.Verdict)
	require.Equal(t, []int64{0, int64(len("first line\n"))}, offsets, "the silent connection was resumed where it stopped")
}

// silencingProxy forwards TCP to target. The first connection that carries marker from the server
// forwards nothing more in either direction from then on and stays open; every other connection
// passes. It answers the proxy's base URL.
func silencingProxy(t *testing.T, target string, marker []byte) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var silencedOnce atomic.Bool
	var mutex sync.Mutex
	var open []net.Conn
	t.Cleanup(func() {
		_ = listener.Close()
		mutex.Lock()
		defer mutex.Unlock()
		for _, connection := range open {
			_ = connection.Close() // the silenced ones too
		}
	})
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			backend, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			mutex.Lock()
			open = append(open, client, backend)
			mutex.Unlock()
			var silenced atomic.Bool
			go forward(client, backend, &silenced, nil)
			go forward(backend, client, &silenced, func(data []byte) {
				if bytes.Contains(data, marker) && silencedOnce.CompareAndSwap(false, true) {
					silenced.Store(true)
				}
			})
		}
	}()
	return "http://" + listener.Addr().String()
}

// forward copies source to destination until source ends or silenced is set; seen, when set, looks at each
// piece after it was forwarded. A silenced connection is left open, a passing one is closed with
// its peer.
func forward(source, destination net.Conn, silenced *atomic.Bool, seen func(data []byte)) {
	buffer := make([]byte, 64<<10)
	for {
		read, err := source.Read(buffer)
		if read > 0 && !silenced.Load() {
			_, _ = destination.Write(buffer[:read])
			if seen != nil {
				seen(buffer[:read])
			}
		}
		if err != nil {
			if !silenced.Load() {
				_ = destination.Close()
			}
			return
		}
	}
}
