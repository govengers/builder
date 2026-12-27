package engine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

// sandboxRuntime answers the sandbox calls as a daemon does, and keeps what it was asked.
type sandboxRuntime struct {
	mutex    sync.Mutex
	requests []string // method and path
	created  map[string]any
	queries  map[string]string // path: raw query
	status   map[string]int    // path: a failing answer's status
	inspect  map[string]any
	listed   []map[string]any
	networks []map[string]any
	hangs    string // the path that is answered only once its caller gave up
	info     map[string]any
	// engine holds the images and the volumes they declare.
	engine *fakeEngine
}

func (s *sandboxRuntime) serve(writer http.ResponseWriter, request *http.Request, path string) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.requests = append(s.requests, request.Method+" "+path)
	if path == s.hangs {
		s.mutex.Unlock()
		<-request.Context().Done()
		s.mutex.Lock()
	}
	s.queries[path] = request.URL.RawQuery
	writer.Header().Set("Content-Type", "application/json")
	if status, failing := s.status[path]; failing {
		writer.WriteHeader(status)
		_ = json.NewEncoder(writer).Encode(map[string]string{"message": "no"})
		return true
	}
	switch {
	case path == "/containers/create":
		body, _ := io.ReadAll(request.Body)
		s.created = map[string]any{}
		_ = json.Unmarshal(body, &s.created)
		writer.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(writer).Encode(map[string]any{"Id": "c0ffee", "Warnings": []string{}})
	case path == "/networks/create":
		writer.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(writer).Encode(map[string]any{"Id": "n1"})
	case path == "/containers/json":
		_ = json.NewEncoder(writer).Encode(s.listed)
	case strings.HasPrefix(path, "/containers/") && strings.HasSuffix(path, "/json"):
		_ = json.NewEncoder(writer).Encode(s.inspect)
	case path == "/networks" && request.Method == http.MethodGet:
		_ = json.NewEncoder(writer).Encode(s.networks)
	case path == "/info":
		_ = json.NewEncoder(writer).Encode(s.info)
	case request.Method == http.MethodPost || request.Method == http.MethodDelete:
		writer.WriteHeader(http.StatusNoContent)
	default:
		return false
	}
	return true
}

// image is an image's id as Digest answers it.
var image = "sha256:" + strings.Repeat("ab", 32)

func sandboxEngine(t *testing.T) (*Engine, *sandboxRuntime) {
	t.Helper()
	fake := newFakeEngine(t)
	runtime := &sandboxRuntime{queries: map[string]string{}, status: map[string]int{}}
	fake.sandboxes = runtime.serve
	fake.images[image] = image
	runtime.engine = fake
	engine, err := New(&Options{
		Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(), Namespace: "builder",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	return engine, runtime
}

// A sandbox's container is created from the image's id with B90's bounds: no capability, no new
// privileges, no health check, bind mounts, memory and swap the same bound, a tmpfs at /tmp.
func TestASandboxIsCreatedAsB90Says(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	id, err := engine.CreateContainer(t.Context(), containers.ContainerSpec{
		Name: "builder-sandbox-1", Image: image, Labels: map[string]string{containers.AgentLabel: "instance-1"}, User: "1000:1000",
		Entrypoint: []string{"/opt/builder/builder", "runner"}, Env: []string{"HOME=/workspace"},
		Mounts:  []containers.Mount{{Source: "/data/agent/bin/builder-1", Target: "/opt/builder/builder", ReadOnly: true}},
		Network: "builder-sandbox-1", CPUs: 1.5, Memory: 1 << 30, Processes: 512, Tmpfs: 256 << 20,
	})
	require.NoError(t, err)
	require.Equal(t, "c0ffee", id)
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Contains(t, runtime.queries["/containers/create"], "name=builder-sandbox-1")
	var created struct {
		container.Config
		HostConfig container.HostConfig
	}
	raw, err := json.Marshal(runtime.created)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &created))
	require.Equal(t, image, created.Image, "the image's id, never its reference")
	require.Equal(t, []string{"NONE"}, created.Healthcheck.Test)
	require.Equal(t, "1000:1000", created.User)
	require.Equal(t, "/workspace", created.WorkingDir, "never the image's own, which the runtime would make in the workspace")
	host := created.HostConfig
	require.Equal(t, []string{"ALL"}, host.CapDrop)
	require.Equal(t, []string{"no-new-privileges"}, host.SecurityOpt)
	require.Equal(t, model.AgentSandboxCapabilitiesDropped(), host.CapDrop, "what the agent's runs' policy names (B74)")
	require.Equal(t, model.AgentSandboxSecurityOptions(), host.SecurityOpt)
	require.Equal(t, int64(1_500_000_000), host.NanoCPUs)
	require.Equal(t, int64(1<<30), host.Memory)
	require.Equal(t, int64(1<<30), host.MemorySwap)
	require.Equal(t, int64(512), *host.PidsLimit)
	require.Equal(t, "builder-sandbox-1", string(host.NetworkMode))
	require.Equal(t, map[string]string{"/tmp": "rw,exec,nosuid,nodev,size=268435456,mode=1777"}, host.Tmpfs, "/tmp in memory, within it")
	require.Len(t, host.Mounts, 1)
	require.True(t, host.Mounts[0].ReadOnly)
	require.InDelta(t, 1, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(callContainerCreate, containers.OutcomeOK)), 0)
}

// An image whose declared volume lies over a mount of the sandbox or the kernel's file systems
// is refused before a container is made of it; a volume elsewhere is the image's own.
func TestAnImageWithAVolumeInTheWayIsNotMadeAContainer(t *testing.T) {
	t.Parallel()
	spec := containers.ContainerSpec{Name: "x", Image: image, Mounts: []containers.Mount{{Source: "/data", Target: "/workspace"}}}
	for _, volume := range []string{"/sys/fs/cgroup", "/workspace/out"} {
		engine, runtime := sandboxEngine(t) // an image's volumes never change under its id
		runtime.engine.declare(volume)
		_, err := engine.CreateContainer(t.Context(), spec)
		require.ErrorIs(t, err, containers.ErrVolumeInTheWay, volume)
		require.NotContains(t, runtime.requests, "POST /containers/create")
	}

	engine, runtime := sandboxEngine(t)
	runtime.engine.declare("/var/lib/data")
	_, err := engine.CreateContainer(t.Context(), spec)
	require.NoError(t, err)
}

// Docker makes no volume where a mount or the tmpfs lies, so one at exactly such a path passes;
// a path that reaches it only through a link does not (B90).
func TestAVolumeAtExactlyAMountPasses(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	spec := containers.ContainerSpec{
		Name: "x", Image: image, Tmpfs: 1, Mounts: []containers.Mount{{Source: "/data", Target: "/workspace"}, {Source: "/socket", Target: "/run/builder"}},
	}
	runtime.engine.declare("/tmp", "/workspace/")
	_, err := engine.CreateContainer(t.Context(), spec)
	require.NoError(t, err)
	for _, volume := range []string{"/tmp/x", "/run", "/var/run/builder"} {
		engine, runtime := sandboxEngine(t)
		runtime.engine.declare(volume)
		_, err := engine.CreateContainer(t.Context(), spec)
		require.ErrorIs(t, err, containers.ErrVolumeInTheWay, volume)
	}
}

// A creation takes the volumes from the image's lookup, and an image gone since is a missing
// image and no failed call (B90, B91).
func TestACreationUsesTheLookupAndAVanishedImageIsNoFailure(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	spec := containers.ContainerSpec{Name: "x", Image: image}
	_, err := engine.Digest(t.Context(), image)
	require.NoError(t, err)
	_, err = engine.CreateContainer(t.Context(), spec)
	require.NoError(t, err)
	require.EqualValues(t, 1, runtime.engine.inspects.Load(), "one inspection, the lookup's")

	runtime.engine.removeImage(image)
	runtime.status["/containers/create"] = http.StatusNotFound
	_, err = engine.CreateContainer(t.Context(), spec)
	require.ErrorIs(t, err, model.ErrImageMissing)
	for _, call := range []string{callContainerCreate, callImageInspect} {
		require.InDelta(t, 0, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(call, containers.OutcomeError)), 0, call)
	}
}

// A start the daemon did not answer within its bound is judged by the container's state, and never
// asked for twice (B90).
func TestAStartWithoutAnAnswerIsJudgedByTheContainer(t *testing.T) {
	t.Parallel()
	const start, inspect = "POST /containers/x/start", "GET /containers/x/json"
	late := func(t *testing.T, bound time.Duration, state map[string]any) (*Engine, *sandboxRuntime) {
		t.Helper()
		engine, runtime := sandboxEngine(t)
		require.Equal(t, time.Minute, engine.startTimeout)
		require.NoError(t, engine.Ping(t.Context())) // the API's version is settled before the bound runs
		engine.startTimeout = bound
		runtime.hangs, runtime.inspect = "/containers/x/start", map[string]any{"Id": "x", "State": state}
		return engine, runtime
	}
	asked := func(runtime *sandboxRuntime, request string) int {
		runtime.mutex.Lock()
		defer runtime.mutex.Unlock()
		return len(slices.DeleteFunc(slices.Clone(runtime.requests), func(made string) bool { return made != request }))
	}
	// a loaded host may use the bound up before the request is out, so none is no fault
	askedOnce := func(t *testing.T, runtime *sandboxRuntime) {
		t.Helper()
		require.Equal(t, 1, asked(runtime, inspect), "one look at the container")
		require.LessOrEqual(t, asked(runtime, start), 1, "no second start")
	}

	t.Run("it runs", func(t *testing.T) {
		t.Parallel()
		engine, runtime := late(t, 50*time.Millisecond, map[string]any{"Running": true})
		require.NoError(t, engine.StartContainer(t.Context(), "x"))
		askedOnce(t, runtime)
	})
	t.Run("it does not run", func(t *testing.T) {
		t.Parallel()
		engine, runtime := late(t, 50*time.Millisecond, map[string]any{"Running": false})
		err := engine.StartContainer(t.Context(), "x")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "container start")
		askedOnce(t, runtime)
	})
	t.Run("its state is not known", func(t *testing.T) {
		t.Parallel()
		engine, runtime := late(t, 50*time.Millisecond, nil)
		runtime.status["/containers/x/json"] = http.StatusInternalServerError
		err := engine.StartContainer(t.Context(), "x")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "container inspect")
		askedOnce(t, runtime)
	})
	t.Run("its caller gave up first", func(t *testing.T) {
		t.Parallel()
		engine, runtime := late(t, startTimeout, map[string]any{"Running": true})
		ending, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, engine.StartContainer(ending, "x"), context.DeadlineExceeded)
		require.Zero(t, asked(runtime, inspect), "the run's own end is no question")
	})
}

// Killing or removing a container that is gone, or a network that is gone, is done: the agent's
// cleanup runs again after a crash (B86).
func TestKillingAndRemovingWhatIsGoneIsDone(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.status["/containers/x/kill"] = http.StatusNotFound
	runtime.status["/containers/y/kill"] = http.StatusConflict // not running
	runtime.status["/containers/x"] = http.StatusNotFound
	runtime.status["/networks/x"] = http.StatusNotFound
	require.NoError(t, engine.KillContainer(t.Context(), "x"))
	require.NoError(t, engine.KillContainer(t.Context(), "y"))
	require.NoError(t, engine.RemoveContainer(t.Context(), "x"))
	require.NoError(t, engine.RemoveNetwork(t.Context(), "x"))
	require.InDelta(t, 0, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(callContainerKill, containers.OutcomeError)), 0, "an answer, not a failure")
	require.InDelta(t, 2, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(callContainerKill, containers.OutcomeOK)), 0)
	runtime.status["/containers/z/start"] = http.StatusInternalServerError
	err := engine.StartContainer(t.Context(), "z")
	require.ErrorContains(t, err, "container start")
	require.InDelta(t, 1, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(callContainerStart, containers.OutcomeError)), 0)
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Contains(t, runtime.queries["/containers/x/kill"], "signal=KILL")
	require.Contains(t, runtime.queries["/containers/x"], "force=1")
	require.Contains(t, runtime.queries["/containers/x"], "v=1")
}

// An inspection answers whether the kernel killed the container for memory, and when it ended
// (B88's slow path).
func TestAnInspectionAnswersTheContainersEnd(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.inspect = map[string]any{"Id": "c0ffee", "State": map[string]any{
		"Running": false, "OOMKilled": true, "FinishedAt": "2026-12-05T10:00:00.5Z",
	}}
	state, err := engine.InspectContainer(t.Context(), "c0ffee")
	require.NoError(t, err)
	require.True(t, state.OOMKilled)
	require.False(t, state.Running)
	require.Equal(t, int64(500), state.FinishedAt.UnixMilli()%1000)
}

// A listing asks for every container of the agent's instance, running or not; the start check reads
// the cgroup driver (B88).
func TestAListingNamesTheAgentsOwnContainers(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.listed = []map[string]any{{"Id": "c0ffee", "Names": []string{"/builder-sandbox-1"}, "Labels": map[string]string{containers.AgentLabel: "instance-1"}, "State": "exited"}}
	runtime.info = map[string]any{"CgroupDriver": "systemd", "CgroupVersion": "2"}
	listed, err := engine.ListOwnContainers(t.Context())
	require.NoError(t, err)
	require.Equal(t, []containers.ContainerSummary{{ID: "c0ffee", Name: "builder-sandbox-1", Labels: map[string]string{containers.AgentLabel: "instance-1"}}}, listed)
	runtime.mutex.Lock()
	query := runtime.queries["/containers/json"]
	runtime.mutex.Unlock()
	require.Contains(t, query, "all=1")
	require.Contains(t, query, "builder.agent%3Dinstance-1")
	driver, version, err := engine.CgroupDriver(t.Context())
	require.NoError(t, err)
	require.Equal(t, "systemd", driver)
	require.Equal(t, "2", version)
}

// A container is created only from an image's id: a reference is refused before the runtime is
// asked (B74).
func TestAContainerIsCreatedOnlyFromAnImagesID(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	for _, reference := range []string{"example.com/sandbox:1", "sha256:abc", "sha256:" + strings.Repeat("AB", 32)} {
		_, err := engine.CreateContainer(t.Context(), containers.ContainerSpec{Name: "x", Image: reference})
		require.ErrorContains(t, err, "is not an image's id", reference)
	}
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Empty(t, runtime.requests)
}

// A container the runtime does not have is containers.ErrNotFound, an answer counted ok; the agent's own
// networks are listed by its label (B86).
func TestAMissingContainerAndTheOwnNetworks(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.status["/containers/gone/json"] = http.StatusNotFound
	_, err := engine.InspectContainer(t.Context(), "gone")
	require.ErrorIs(t, err, containers.ErrNotFound)
	require.InDelta(t, 0, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(callContainerInspect, containers.OutcomeError)), 0)
	runtime.networks = []map[string]any{{"Id": "n1", "Name": "builder-sandbox-1", "Labels": map[string]string{containers.AgentLabel: "instance-1"}}}
	networks, err := engine.ListOwnNetworks(t.Context())
	require.NoError(t, err)
	require.Equal(t, []containers.NetworkSummary{{Name: "builder-sandbox-1", Labels: map[string]string{containers.AgentLabel: "instance-1"}}}, networks)
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Contains(t, runtime.queries["/networks"], "builder.agent%3Dinstance-1")
}
