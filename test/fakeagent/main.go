// Command fakeagent is an agent of the browser journeys, where no real agent runs: it dials the
// agents' socket of FAKEAGENT_URL with the key FAKEAGENT_KEY (design B82), says hello with two
// slots and limits of its own, prints "connected" once the welcome came, and then holds the
// connection, pinging and answering pings, until it is signalled; it takes no run. SIGUSR1 has it
// report no slot, as a draining agent does. Its end ends the connection, so the server records the
// agent as gone. With FAKEAGENT_PULLING set, it reports that it pulls that image (B145).
//
// With FAKEAGENT_UNITS_PROJECT (a project's id) it also takes that project's units runs
// (units.go); without it, it takes no run. It is a test double, not an agent: it compiles and
// runs nothing.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"

	"github.com/govengers/builder/internal/agent/protocol"
)

// pingInterval is how often the agent pings; the server ends a connection silent for 15 s (B82).
const pingInterval = 5 * time.Second

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fakeagent:", err)
		os.Exit(1)
	}
}

func run() error {
	base, key := os.Getenv("FAKEAGENT_URL"), os.Getenv("FAKEAGENT_KEY")
	if base == "" || key == "" {
		return errors.New("FAKEAGENT_URL and FAKEAGENT_KEY are required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	connection, err := dial(ctx, base, key)
	if err != nil {
		return err
	}
	defer func() { _ = connection.Close() }()
	worker, err := unitsWorkerFromEnvironment(base, key)
	if err != nil {
		return err
	}
	hello := protocol.Hello{
		Type: protocol.TypeHello, Session: uuid.New(), Version: "fakeagent", Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
		Limits:   protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512},
		Capacity: protocol.Capacity{Runs: 2}, Occupied: []uuid.UUID{}, Holding: []json.RawMessage{}, Abandoned: []protocol.AssignmentFence{},
		Capabilities: []string{protocol.CapabilityPartFiles},
	}
	if err := connection.WriteJSON(hello); err != nil {
		return fmt.Errorf("hello: %w", err)
	}
	var welcome protocol.Welcome
	if err := connection.ReadJSON(&welcome); err != nil {
		return fmt.Errorf("welcome: %w", err)
	}
	if worker != nil {
		if err := worker.offer(connection); err != nil {
			return err
		}
	}
	if err := reportPulling(connection, welcome.PoolGeneration); err != nil {
		return err
	}
	drain := make(chan os.Signal, 1)
	signal.Notify(drain, syscall.SIGUSR1) // before "connected": whoever reads it may drain at once
	fmt.Println("connected")
	return hold(ctx, connection, worker, drain)
}

// hold pings and reads until ctx ends, which closes the connection; a units worker takes the
// frames as they come, and an agent without one (nil) drops them.
func hold(ctx context.Context, connection *websocket.Conn, worker *unitsWorker, drain <-chan os.Signal) error {
	frames, ended := readFrames(ctx, connection)
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = connection.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "stopped"), time.Now().Add(time.Second))
			return nil
		case <-drain:
			report := protocol.CapacityReport{Type: protocol.TypeCapacity, Occupied: []uuid.UUID{}, Draining: true}
			if err := connection.WriteJSON(report); err != nil {
				return fmt.Errorf("capacity: %w", err)
			}
		case err := <-ended:
			return fmt.Errorf("the server ended the connection: %w", err)
		case frame := <-frames:
			if worker == nil {
				continue
			}
			if err := worker.take(ctx, connection, frame); err != nil {
				return err
			}
		case <-ticker.C:
			if err := connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
				return fmt.Errorf("ping: %w", err)
			}
		}
	}
}

// readFrames reads the server's frames until the connection ends, whose error comes last. The
// default ping handler answers the server's pings while frames are read.
func readFrames(ctx context.Context, connection *websocket.Conn) (<-chan []byte, <-chan error) {
	frames, ended := make(chan []byte), make(chan error, 1)
	go func() {
		for {
			_, frame, err := connection.ReadMessage()
			if err != nil {
				ended <- err
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()
	return frames, ended
}

// reportPulling says that the agent pulls the image of FAKEAGENT_PULLING, if one is set.
func reportPulling(connection *websocket.Conn, generation int64) error {
	if image := os.Getenv("FAKEAGENT_PULLING"); image != "" {
		if err := connection.WriteJSON(protocol.Pool{
			Type: protocol.TypePool, Generation: generation, Projects: []protocol.PoolProject{},
			Pulls: []protocol.PoolPull{{Image: image, State: protocol.PullPulling}},
		}); err != nil {
			return fmt.Errorf("pool report: %w", err)
		}
	}
	return nil
}

// dial connects to the agents' socket of the server at base with the key.
func dial(ctx context.Context, base, key string) (*websocket.Conn, error) {
	dialer := websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}, HandshakeTimeout: 5 * time.Second}
	url := "ws" + strings.TrimPrefix(base, "http") + protocol.Route
	connection, response, err := dialer.DialContext(ctx, url, http.Header{"Authorization": {"Bearer " + key}})
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", url, err)
	}
	return connection, nil
}
