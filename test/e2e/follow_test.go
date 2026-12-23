//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/patience"
	"github.com/govengers/builder/pkg/api"
)

// A log stream whose path goes silent after its first frame, both ways and without a close (a
// forwarder that hangs, a lost pong), is given up at the client's idle deadline and resumed from
// the offset reached: the follower gets the whole log and the end frame. A follower's real idle
// deadline (75 s) lies above the server's 30 s pings (B72), so a healthy stream is resumed only
// when scheduling or the network delays a ping beyond it; this one's 3 s lies below them, and on a
// loaded host a healthy stream can go 3 s without a frame, above all after the run's last line,
// while the run is still ending (its sandbox removed, its verdict written, B66). A resume costs no
// byte, since it begins at the offset reached; resumes that bring no byte, one after another, use
// up the follower's attempts (MaximumAttempts), so room is given for as many as load causes.
func TestAFollowResumesALogStreamWhosePathWentSilent(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "sh", "-c", `echo first line; for i in 1 2 3 4 5 6 7 8 9 10; do sleep 0.2; echo line $i; done`),
	}}, nil)
	require.NoError(t, err)
	run := server.submit(t, admin, "green")
	proxy := newSilencingProxy(t, server.serverURL[len("http://"):])
	// A resume at the log's end brings no byte: room for as many as the gap before the end frame takes.
	follower, err := follow.New(&follow.Options{ServerURL: proxy.url, APIKey: adminKey, IdleTimeout: 3 * time.Second, Limits: patience.Limits{InitialBackoff: 10 * time.Millisecond, MaximumAttempts: 100}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var log bytes.Buffer
	var offsets, received []int64 // each connection's offset, and the bytes received when it connected

	end, err := follower.Follow(ctx, run.ID.String(), 0, &log, follow.Events{Connected: func(offset int64, _ int) {
		offsets = append(offsets, offset)
		received = append(received, int64(log.Len()))
	}})

	require.NoError(t, err, "the log so far: %q", log.String())
	require.Equal(t, "first line\nline 1\nline 2\nline 3\nline 4\nline 5\nline 6\nline 7\nline 8\nline 9\nline 10\n", log.String())
	require.Equal(t, "green", end.Verdict)
	require.Positive(t, proxy.firstFrame.Load(), "the first log stream was silenced after its first frame")
	require.Positive(t, proxy.suppressed.Load(), "and the server's later bytes were held back")
	require.GreaterOrEqual(t, len(offsets), 2, "the silenced connection was resumed: %v", offsets)
	require.Equal(t, []int64{0, proxy.firstFrame.Load()}, offsets[:2], "the silenced connection was resumed, where it stopped")
	require.Equal(t, received, offsets, "every connection began at the bytes received so far")
}

// silencingProxy forwards TCP to a server. The first WebSocket it sees forwards the server's
// handshake answer and first binary frame, then nothing more in either direction, and stays
// open; every other connection passes unchanged.
type silencingProxy struct {
	url        string
	target     string
	claimed    atomic.Bool  // a WebSocket was chosen to be silenced
	firstFrame atomic.Int64 // the payload bytes of the silenced stream's first frame
	suppressed atomic.Int64 // the bytes held back once it was silenced
	mutex      sync.Mutex
	open       []net.Conn
}

func newSilencingProxy(t *testing.T, target string) *silencingProxy {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &silencingProxy{url: "http://" + listener.Addr().String(), target: target}
	t.Cleanup(func() {
		_ = listener.Close()
		proxy.mutex.Lock()
		defer proxy.mutex.Unlock()
		for _, connection := range proxy.open {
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
			proxy.mutex.Lock()
			proxy.open = append(proxy.open, client, backend)
			proxy.mutex.Unlock()
			var silenced atomic.Bool
			go proxy.toServer(client, backend, &silenced)
			go proxy.toClient(backend, client, &silenced)
		}
	}()
	return proxy
}

// toServer copies the client's bytes to the server until the connection is silenced.
func (p *silencingProxy) toServer(client, backend net.Conn, silenced *atomic.Bool) {
	buffer := make([]byte, 64<<10)
	for {
		read, err := client.Read(buffer)
		if silenced.Load() {
			p.suppressed.Add(int64(read))
		} else if read > 0 {
			_, _ = backend.Write(buffer[:read])
		}
		if err != nil {
			if !silenced.Load() {
				_ = backend.Close()
			}
			return
		}
	}
}

// toClient copies the server's answer to the client. The first WebSocket it sees is read frame
// by frame and silenced after its first binary frame: what the server sends afterwards is
// counted, never forwarded.
func (p *silencingProxy) toClient(backend, client net.Conn, silenced *atomic.Bool) {
	reader := bufio.NewReader(backend)
	header, err := readHTTPHeader(reader)
	_, _ = client.Write(header)
	if err != nil || !bytes.HasPrefix(header, []byte("HTTP/1.1 101 ")) || !p.claimed.CompareAndSwap(false, true) {
		_, _ = io.Copy(client, reader)
		_ = client.Close()
		return
	}
	for {
		frame, err := readServerFrame(reader)
		if err != nil {
			_ = client.Close()
			return
		}
		_, _ = client.Write(frame.bytes)
		if frame.opcode == websocket.BinaryMessage {
			p.firstFrame.Store(frame.payload)
			silenced.Store(true)
			_, _ = io.Copy(counter{&p.suppressed}, reader) // counts as the bytes come, until the test ends
			return
		}
	}
}

// counter counts the bytes written to it.
type counter struct{ total *atomic.Int64 }

func (c counter) Write(data []byte) (int, error) {
	c.total.Add(int64(len(data)))
	return len(data), nil
}

// readHTTPHeader reads an HTTP response's header, up to and with the empty line.
func readHTTPHeader(reader *bufio.Reader) ([]byte, error) {
	var header []byte
	for {
		line, err := reader.ReadBytes('\n')
		header = append(header, line...)
		if err != nil || bytes.Equal(line, []byte("\r\n")) {
			return header, err
		}
	}
}

// webSocketFrame is one frame as read: its bytes, its opcode and its payload's length.
type webSocketFrame struct {
	bytes   []byte
	opcode  int
	payload int64
}

// readServerFrame reads one WebSocket frame (RFC 6455 5.2).
func readServerFrame(reader *bufio.Reader) (webSocketFrame, error) {
	head := make([]byte, 2)
	if _, err := io.ReadFull(reader, head); err != nil {
		return webSocketFrame{}, err
	}
	frame := append([]byte(nil), head...)
	length := int64(head[1] & 0x7f)
	switch length {
	case 126, 127:
		extended := make([]byte, map[int64]int{126: 2, 127: 8}[length])
		if _, err := io.ReadFull(reader, extended); err != nil {
			return webSocketFrame{}, err
		}
		frame = append(frame, extended...)
		length = 0
		for _, octet := range extended {
			length = length<<8 | int64(octet)
		}
	}
	if head[1]&0x80 != 0 { // a server's frames are not masked, but read a mask key if one is there
		length += 4
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return webSocketFrame{}, err
	}
	if head[1]&0x80 != 0 {
		length -= 4
	}
	return webSocketFrame{bytes: append(frame, payload...), opcode: int(head[0] & 0x0f), payload: length}, nil
}
