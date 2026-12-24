// Command fakeengine is the Engine API of the end-to-end suite's real agent, where no Docker
// exists: it serves the calls internal/agent/engine makes on the socket FAKEENGINE_SOCKET and
// runs a "container" as a process on this host, `fakeengine sandbox`, which is the runner loop
// of production on the host's side of the container's mounts. A running container has the two
// cgroup files the agent reads (B88) below FAKEENGINE_CGROUPS. Every image exists; its id is the
// SHA-256 of its name. Linux only, as the runner is.
//
// FAKEENGINE_SLOW_CREATE, a duration, has the creation of every sandbox answer that late, as a
// host whose disk is busy does; a caller that left by then gets no container.
//
// It is a test double, not a sandbox: nothing is isolated or limited.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

// apiVersion is the Engine API's version the fake answers the negotiation with.
const apiVersion = "1.47"

func main() {
	var err error
	if len(os.Args) == 2 && os.Args[1] == "sandbox" {
		err = runSandbox()
	} else {
		err = serve()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "fakeengine:", err)
		os.Exit(1)
	}
}

func serve() error {
	socket, cgroups := os.Getenv("FAKEENGINE_SOCKET"), os.Getenv("FAKEENGINE_CGROUPS")
	if socket == "" || cgroups == "" {
		return errors.New("FAKEENGINE_SOCKET and FAKEENGINE_CGROUPS are required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "unix", socket)
	if err != nil {
		return err
	}
	var slow time.Duration
	if value := os.Getenv("FAKEENGINE_SLOW_CREATE"); value != "" {
		if slow, err = time.ParseDuration(value); err != nil {
			return fmt.Errorf("FAKEENGINE_SLOW_CREATE: %w", err)
		}
	}
	engine := &engine{slowCreate: slow, cgroups: cgroups, containers: map[string]*container{}, events: make(chan event, 256)}
	server := &http.Server{Handler: engine.routes(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = server.Close()
	}()
	fmt.Println("listening")
	defer engine.removeAll()
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) { // the signal's close
		err = nil
	}
	return err
}

// spec is what the fake reads of a container's creation.
type spec struct {
	Env        []string          `json:"Env"`
	Entrypoint []string          `json:"Entrypoint"`
	Labels     map[string]string `json:"Labels"`
	HostConfig struct {
		Mounts []struct {
			Source string `json:"Source"`
			Target string `json:"Target"`
		} `json:"Mounts"`
	} `json:"HostConfig"`
}

type container struct {
	id, name string
	spec     spec
	process  *os.Process   // nil before the start
	ended    chan struct{} // closed once the process ended, at finished
	finished time.Time
}

// isSandbox says whether the container is a run's sandbox: it mounts a workspace.
func (c *container) isSandbox() bool {
	for _, mount := range c.spec.HostConfig.Mounts {
		if mount.Target == "/workspace" {
			return true
		}
	}
	return false
}

func (c *container) running() bool { return c.process != nil && c.finished.IsZero() }

// event is one report of the event stream.
type event struct {
	Type   string `json:"Type"`
	Action string `json:"Action"`
	Actor  struct {
		ID         string            `json:"ID"`
		Attributes map[string]string `json:"Attributes"`
	} `json:"Actor"`
}

type engine struct {
	cgroups    string
	slowCreate time.Duration
	mutex      sync.Mutex
	containers map[string]*container // by id
	events     chan event
}

func (e *engine) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/_ping", func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte("OK")) })
	mux.HandleFunc("GET /info", func(writer http.ResponseWriter, _ *http.Request) {
		answer(writer, http.StatusOK, map[string]any{"CgroupDriver": "systemd", "CgroupVersion": "2"})
	})
	mux.HandleFunc("GET /images/{reference...}", func(writer http.ResponseWriter, request *http.Request) {
		reference := strings.TrimSuffix(request.PathValue("reference"), "/json")
		if !strings.HasPrefix(reference, "sha256:") {
			reference = fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(reference)))
		}
		answer(writer, http.StatusOK, map[string]any{"Id": reference, "Config": map[string]any{}})
	})
	mux.HandleFunc("POST /networks/create", func(writer http.ResponseWriter, _ *http.Request) {
		answer(writer, http.StatusCreated, map[string]any{"Id": newID()})
	})
	mux.HandleFunc("GET /networks", func(writer http.ResponseWriter, _ *http.Request) { answer(writer, http.StatusOK, []any{}) })
	mux.HandleFunc("DELETE /networks/{name}", func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /containers/create", e.create)
	mux.HandleFunc("GET /containers/json", e.list)
	mux.HandleFunc("POST /containers/{id}/start", e.withContainer(e.start))
	mux.HandleFunc("POST /containers/{id}/kill", e.withContainer(e.kill))
	mux.HandleFunc("GET /containers/{id}/json", e.withContainer(e.inspect))
	mux.HandleFunc("DELETE /containers/{id}", e.withContainer(e.remove))
	mux.HandleFunc("GET /events", e.stream)
	prefix := regexp.MustCompile(`^/v[0-9.]+/`) // the negotiated version's
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Api-Version", apiVersion)
		request.URL.Path, request.URL.RawPath = prefix.ReplaceAllString(request.URL.Path, "/"), ""
		mux.ServeHTTP(writer, request)
	})
}

func answer(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body) // a caller that left needs no answer
}

func refuse(writer http.ResponseWriter, status int, message string) {
	answer(writer, status, map[string]string{"message": message})
}

func newID() string {
	random := make([]byte, 32)
	_, _ = rand.Read(random) // never fails
	return hex.EncodeToString(random)
}

func (e *engine) create(writer http.ResponseWriter, request *http.Request) {
	created := &container{id: newID(), name: request.URL.Query().Get("name"), ended: make(chan struct{})}
	if err := json.NewDecoder(request.Body).Decode(&created.spec); err != nil {
		refuse(writer, http.StatusBadRequest, err.Error())
		return
	}
	if e.slowCreate > 0 && created.isSandbox() { // the start check's probe is none
		select {
		case <-time.After(e.slowCreate):
		case <-request.Context().Done():
			return
		}
	}
	e.mutex.Lock()
	e.containers[created.id] = created
	e.mutex.Unlock()
	answer(writer, http.StatusCreated, map[string]any{"Id": created.id})
}

// withContainer finds the container by its id or its name and holds the fake's lock for work.
func (e *engine) withContainer(work func(http.ResponseWriter, *container)) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		key := request.PathValue("id")
		e.mutex.Lock()
		defer e.mutex.Unlock()
		for _, found := range e.containers {
			if found.id == key || found.name == key {
				work(writer, found)
				return
			}
		}
		refuse(writer, http.StatusNotFound, "No such container: "+key)
	}
}

func (e *engine) start(writer http.ResponseWriter, started *container) {
	// Every mount is the host's directory in place of the container's path.
	mounts := map[string]string{}
	for _, mount := range started.spec.HostConfig.Mounts {
		mounts[mount.Target] = mount.Source
	}
	environment := []string{"PATH=" + os.Getenv("PATH")}
	for _, variable := range started.spec.Env {
		name, value, _ := strings.Cut(variable, "=")
		if source, found := mounts[value]; found {
			value = source
		}
		environment = append(environment, name+"="+value)
	}
	cgroup := e.cgroup(started)
	if err := os.MkdirAll(cgroup, 0o750); err != nil {
		refuse(writer, http.StatusInternalServerError, err.Error())
		return
	}
	for name, content := range map[string]string{"cgroup.procs": "1\n", "memory.events": "oom 0\noom_kill 0\n"} {
		if err := os.WriteFile(filepath.Join(cgroup, name), []byte(content), 0o600); err != nil {
			refuse(writer, http.StatusInternalServerError, err.Error())
			return
		}
	}
	workspace := mounts["/workspace"]
	if workspace == "" { // the start check's probe mounts no workspace
		workspace = os.TempDir()
	}
	command := exec.CommandContext(context.Background(), os.Args[0], "sandbox") //nolint:gosec // G204: the fake's own executable
	environment = append(environment,
		"FAKESANDBOX_SOCKET="+filepath.Join(mounts["/run/builder"], "agent.sock"), "FAKESANDBOX_DIRECTORY="+workspace)
	command.Env = environment
	command.Stderr = os.Stderr
	dieWithEngine(command)
	if err := command.Start(); err != nil {
		refuse(writer, http.StatusInternalServerError, err.Error())
		return
	}
	started.process = command.Process
	go e.await(command, started)
	writer.WriteHeader(http.StatusNoContent)
}

// await reaps the sandbox's process: the container ended.
func (e *engine) await(command *exec.Cmd, ended *container) {
	_ = command.Wait() // how it ended is the runner's word to the agent
	e.mutex.Lock()
	ended.finished = time.Now()
	_ = os.RemoveAll(e.cgroup(ended))
	close(ended.ended)
	e.mutex.Unlock()
	died := event{Type: "container", Action: "die"}
	died.Actor.ID, died.Actor.Attributes = ended.id, ended.spec.Labels
	select {
	case e.events <- died:
	default: // nobody reads: the agent inspects what it waits for
	}
}

// cgroup is where Docker's systemd driver keeps the container's (B88).
func (e *engine) cgroup(of *container) string {
	return filepath.Join(e.cgroups, "system.slice", "docker-"+of.id+".scope")
}

func (e *engine) kill(writer http.ResponseWriter, killed *container) {
	if !killed.running() {
		refuse(writer, http.StatusConflict, "container is not running")
		return
	}
	end(killed)
	writer.WriteHeader(http.StatusNoContent)
}

// end has the sandbox's process kill all it started and end; SIGKILL would leave the command,
// which runs in a process group of its own.
func end(running *container) { _ = running.process.Signal(syscall.SIGTERM) }

func (e *engine) inspect(writer http.ResponseWriter, inspected *container) {
	state := map[string]any{"Running": inspected.running(), "OOMKilled": false}
	if !inspected.finished.IsZero() {
		state["FinishedAt"] = inspected.finished.Format(time.RFC3339Nano)
	}
	answer(writer, http.StatusOK, map[string]any{"Id": inspected.id, "State": state})
}

// remove answers once the sandbox's processes are gone: the agent deletes its directories next.
func (e *engine) remove(writer http.ResponseWriter, removed *container) {
	if removed.running() {
		end(removed)
		e.mutex.Unlock()
		<-removed.ended
		e.mutex.Lock()
	}
	delete(e.containers, removed.id)
	writer.WriteHeader(http.StatusNoContent)
}

func (e *engine) removeAll() {
	e.mutex.Lock()
	var running []*container
	for _, found := range e.containers {
		if found.running() {
			end(found)
			running = append(running, found)
		}
	}
	e.mutex.Unlock()
	for _, found := range running {
		<-found.ended
	}
}

func (e *engine) list(writer http.ResponseWriter, _ *http.Request) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	listed := []map[string]any{}
	for _, found := range e.containers {
		listed = append(listed, map[string]any{"Id": found.id, "Names": []string{"/" + found.name}, "Labels": found.spec.Labels})
	}
	answer(writer, http.StatusOK, listed)
}

// stream serves the one event stream the agent keeps.
func (e *engine) stream(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	flusher := http.NewResponseController(writer)
	_ = flusher.Flush()
	encoder := json.NewEncoder(writer)
	for {
		select {
		case message := <-e.events:
			_ = encoder.Encode(message)
			_ = flusher.Flush()
		case <-request.Context().Done():
			return
		}
	}
}
