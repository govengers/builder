package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/model"
	pusher "github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/snapshot"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
)

// `builder log` against the server itself: every field of the frames it acts on comes from the
// server, none from a test (B124, B128, B132).
func TestTheCLIReadsUnitAndBuildLogsFromTheServer(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	build, assign := builtWithAUnit(t, agent)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	_, err := application.Pool.Exec(t.Context(), "UPDATE assignments SET verdict = 'red', timed_out = true WHERE id = $1", build.Assignment)
	require.NoError(t, err)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1"), model.NewRunUnit(run, "example.com/shop/later", "later")}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) {
		_, err := units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, change)
		require.NoError(t, err)
	}
	take := func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) }
	move(take)
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("first take\n")})

	proxy := newCuttableProxy(t, application.Server.Listener.Addr().String())
	// dropped reads through a connection that is cut while the unit is taken again, connected stays
	dropped := startCLI(t.Context(), t, proxy.url(), "log", setup.run.String(), "--unit", "u1", "--json")
	connected := startCLI(t.Context(), t, application.Server.URL, "log", setup.run.String(), "--unit", "u1", "--json")
	dropped.awaitOutput(t, "first take")
	connected.awaitOutput(t, "first take")

	proxy.cut(true)
	var between, later *runningCLI
	retake(t, application, setup.run, assign.Assignment, func() {
		// the dropped one comes back while the unit still waits, and waits too. The cut ends first:
		// the CLI gives up after some six seconds of connections refused.
		opened := proxy.opened()
		proxy.cut(false)
		// one that comes while the unit waits for its next agent waits, as one of a unit no agent took yet
		between = startCLI(t.Context(), t, proxy.url(), "log", setup.run.String(), "--unit", "u1", "--json")
		later = startCLI(t.Context(), t, proxy.url(), "log", setup.run.String(), "--unit", "later", "--json")
		require.Eventually(t, func() bool { return proxy.opened() >= opened+3 }, testapplication.AwaitDeadline, 10*time.Millisecond)
		// The server looks at a waiting unit again on its own timer, first after about 1 s, and no
		// event says what a later look will not do: real time, long for a look a loaded host delays.
		testwait.Never(t, func() bool {
			return strings.Contains(dropped.stdout.String()+between.stdout.String(), `"event":"unitEnd"`)
		}, 5*time.Second, 50*time.Millisecond)
	})
	assign.Fence = 2
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("second take\n")})
	// every one of them goes on with the next agent's log by itself
	for _, reader := range []*runningCLI{dropped, connected, between} {
		reader.awaitOutput(t, "second take")
	}
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: 12, Outcome: protocol.Outcome{Verdict: "red", TimedOut: true}})
	// the unit is forgotten before its log's end arrives: that end is still this fence's (B143)
	var settled protocol.Settled
	for settled.Fence != assign.Fence {
		agent.Read(protocol.TypeSettled, &settled)
	}
	move(func(unit model.RunUnit) (model.RunUnit, error) {
		return unit.Executed(assign.Assignment, model.UnitDecision{Outcome: model.VerdictRed})
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 12})
	require.Contains(t, connected.stdout.String(), "the unit was taken back from its agent")
	for _, reader := range []*runningCLI{dropped, connected, between} {
		code, events := reader.events(t)
		require.Equal(t, cli.ExitTimedOut, code, "%s%s", reader.stdout.String(), reader.stderr.String())
		require.Equal(t, map[string]any{
			"event": "unitEnd", "run": setup.run.String(), "unit": "u1", "state": "finished", "verdict": "red",
			"timedOut": true, "exit": float64(cli.ExitTimedOut), "attempt": float64(1), "generation": float64(2),
		}, events[len(events)-1])
	}
	_, err = units.Move(t.Context(), setup.run, "example.com/shop/later", 1, func(unit model.RunUnit) (model.RunUnit, error) {
		return unit.Decided(model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitBuild, Log: "later.go:1: undefined: x"})
	})
	require.NoError(t, err)
	code, events := later.events(t)
	require.Equal(t, cli.ExitRed, code)
	require.Contains(t, later.stdout.String(), "later.go:1: undefined: x")
	require.Equal(t, "finished", events[len(events)-1]["state"])

	code, events = startCLI(t.Context(), t, application.Server.URL, "log", setup.run.String(), "--build", "--json").events(t)
	require.Equal(t, cli.ExitTimedOut, code)
	require.Equal(t, map[string]any{
		"event": "buildEnd", "run": setup.run.String(), "state": "finished", "verdict": "red",
		"timedOut": true, "exit": float64(cli.ExitTimedOut), "generation": float64(1),
	}, events[len(events)-1])

	// the run's log is still followed: the failure is said as soon as the run names it
	following, stop := context.WithCancel(t.Context())
	defer stop()
	whole := startCLI(following, t, application.Server.URL, "log", setup.run.String())
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	require.NoError(t, runs.SetFirstFailure(t.Context(), setup.run, model.FirstFailure{Unit: "example.com/shop/u1", Attempt: 1, Tests: []string{"TestA"}}))
	require.Eventually(t, func() bool { return strings.Contains(whole.stderr.String(), "TestA") }, 20*time.Second, 20*time.Millisecond)
	stop()
	<-whole.done
	require.NotContains(t, application.UnusedExemptions(), testapplication.LogStreamDetacher, "the log's stream reads on a context of its own")
}

// runningCLI is one `builder` command on a goroutine of its own, its output readable meanwhile.
type runningCLI struct {
	stdout, stderr lockedBuffer
	done           chan struct{}
	code           cli.ExitCode
}

func startCLI(ctx context.Context, t *testing.T, server string, arguments ...string) *runningCLI {
	t.Helper()
	return startCLIIn(ctx, t, t.TempDir(), server, arguments...)
}

// startCLIIn is startCLI from that working directory.
func startCLIIn(ctx context.Context, t *testing.T, directory, server string, arguments ...string) *runningCLI {
	t.Helper()
	running := &runningCLI{done: make(chan struct{})}
	pushing, err := pusher.New(&pusher.Options{})
	require.NoError(t, err)
	application, err := cli.New(&cli.Options{
		Version:          "test",
		Environment:      map[string]string{"BUILDER_URL": server, "BUILDER_API_KEY": testapplication.AdminKey},
		HomeDirectory:    t.TempDir(),
		WorkingDirectory: directory,
		Stdout:           &running.stdout,
		Stderr:           &running.stderr,
		NewAPI: func(connection cli.Connection) (cli.API, error) {
			return cli.NewAPIClient(&cli.APIClientOptions{ServerURL: connection.ServerURL, APIKey: connection.APIKey})
		},
		NewFollower: func(connection cli.Connection) (cli.LogFollower, error) {
			return follow.New(&follow.Options{ServerURL: connection.ServerURL, APIKey: connection.APIKey, Unit: connection.Unit})
		},
		TakeSnapshot:   snapshot.Take,
		Line:           snapshot.Line,
		SnapshotCommit: snapshot.OfCommit,
		PushSnapshot:   pushing.Push,
	})
	require.NoError(t, err)
	bounded, cancel := context.WithTimeout(ctx, 60*time.Second)
	go func() {
		defer close(running.done)
		defer cancel()
		running.code = application.Run(bounded, append([]string{"builder"}, arguments...))
	}()
	return running
}

func (r *runningCLI) awaitOutput(t *testing.T, part string) {
	t.Helper()
	require.Eventually(t, func() bool { return strings.Contains(r.stdout.String(), part) }, 20*time.Second, 10*time.Millisecond, "%s", part)
}

// events waits for the command's end and answers its exit code and JSON events.
func (r *runningCLI) events(t *testing.T) (cli.ExitCode, []map[string]any) {
	t.Helper()
	<-r.done
	var events []map[string]any
	decoder := json.NewDecoder(strings.NewReader(r.stdout.String()))
	for decoder.More() {
		var event map[string]any
		require.NoError(t, decoder.Decode(&event))
		events = append(events, event)
	}
	require.NotEmpty(t, events, r.stderr.String())
	return r.code, events
}

type lockedBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

// cuttableProxy stands between a client and the server so that a test can drop its connections.
type cuttableProxy struct {
	listener    net.Listener
	mutex       sync.Mutex
	refusing    bool
	connections []net.Conn
	upgraded    atomic.Int64
}

func newCuttableProxy(t *testing.T, server string) *cuttableProxy {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	proxy := &cuttableProxy{listener: listener}
	t.Cleanup(func() {
		require.NoError(t, listener.Close())
		proxy.cut(true)
	})
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			proxy.forward(client, server)
		}
	}()
	return proxy
}

func (p *cuttableProxy) url() string { return "http://" + p.listener.Addr().String() }

func (p *cuttableProxy) forward(client net.Conn, server string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	upstream, err := net.Dial("tcp", server) //nolint:noctx // a test's loopback
	if p.refusing || err != nil {
		_ = client.Close() // the client's next attempt says enough
		return
	}
	p.connections = append(p.connections, client, upstream)
	// each ends when either side is closed
	go func() {
		_, _ = io.Copy(upstream, client)
		_ = upstream.Close()
	}()
	go func() {
		_, _ = io.Copy(client, &upgrades{Reader: upstream, seen: &p.upgraded})
		_ = client.Close()
	}()
}

// opened is how many streams the server has opened through the proxy.
func (p *cuttableProxy) opened() int64 { return p.upgraded.Load() }

// upgrades counts a connection whose server answers with the switch to a stream.
type upgrades struct {
	io.Reader
	seen    *atomic.Int64
	decided bool
}

func (u *upgrades) Read(into []byte) (int, error) {
	read, err := u.Reader.Read(into)
	if !u.decided && read > 0 {
		u.decided = true
		if bytes.HasPrefix(into[:read], []byte("HTTP/1.1 101")) {
			u.seen.Add(1)
		}
	}
	return read, err
}

// cut drops every connection and, refusing, each new one until cut(false).
func (p *cuttableProxy) cut(refusing bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.refusing = refusing
	if !refusing {
		return
	}
	for _, connection := range p.connections {
		_ = connection.Close()
	}
	p.connections = nil
}
