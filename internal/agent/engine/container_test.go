package engine

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/events"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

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
	info     map[string]any
	volume   map[string]any   // the last volume create's body
	volumes  []map[string]any // what a volume listing answers
	exit     int64            // a one-shot container's exit code
}

func (s *sandboxRuntime) serve(writer http.ResponseWriter, request *http.Request, path string) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.requests = append(s.requests, request.Method+" "+path)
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
	case path == "/volumes/create":
		body, _ := io.ReadAll(request.Body)
		s.volume = map[string]any{}
		_ = json.Unmarshal(body, &s.volume)
		writer.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(writer).Encode(s.volume)
	case path == "/volumes" && request.Method == http.MethodGet:
		_ = json.NewEncoder(writer).Encode(map[string]any{"Volumes": s.volumes})
	case strings.HasSuffix(path, "/wait"):
		_ = json.NewEncoder(writer).Encode(map[string]any{"StatusCode": s.exit})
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
	engine, err := New(&Options{
		Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(), Namespace: "builder",
		ContainerEvent: func(events.Message) {}, Opened: func(bool) {},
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
	id, err := engine.CreateContainer(t.Context(), ContainerSpec{
		Name: "builder-sandbox-1", Image: image, Labels: map[string]string{AgentLabel: "instance-1"}, User: "1000:1000",
		Entrypoint: []string{"/opt/builder/builder", "runner"}, Env: []string{"HOME=/workspace"},
		Mounts:  []Mount{{Source: "/data/agent/bin/builder-1", Target: "/opt/builder/builder", ReadOnly: true}},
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
	require.InDelta(t, 1, testutil.ToFloat64(engine.metrics.calls.WithLabelValues(callContainerCreate, outcomeOK)), 0)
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
	require.InDelta(t, 0, testutil.ToFloat64(engine.metrics.calls.WithLabelValues(callContainerKill, outcomeError)), 0, "an answer, not a failure")
	require.InDelta(t, 2, testutil.ToFloat64(engine.metrics.calls.WithLabelValues(callContainerKill, outcomeOK)), 0)
	runtime.status["/containers/z/start"] = http.StatusInternalServerError
	err := engine.StartContainer(t.Context(), "z")
	require.ErrorContains(t, err, "container start")
	require.InDelta(t, 1, testutil.ToFloat64(engine.metrics.calls.WithLabelValues(callContainerStart, outcomeError)), 0)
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
	runtime.listed = []map[string]any{{"Id": "c0ffee", "Names": []string{"/builder-sandbox-1"}, "Labels": map[string]string{AgentLabel: "instance-1"}, "State": "exited"}}
	runtime.info = map[string]any{"CgroupDriver": "systemd", "CgroupVersion": "2"}
	listed, err := engine.ListOwnContainers(t.Context())
	require.NoError(t, err)
	require.Equal(t, []ContainerSummary{{ID: "c0ffee", Name: "builder-sandbox-1", Labels: map[string]string{AgentLabel: "instance-1"}, State: "exited"}}, listed)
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
		_, err := engine.CreateContainer(t.Context(), ContainerSpec{Name: "x", Image: reference})
		require.ErrorContains(t, err, "is not an image's id", reference)
	}
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Empty(t, runtime.requests)
}

// A container the runtime does not have is ErrNotFound, an answer counted ok; the agent's own
// networks are listed by its label (B86).
func TestAMissingContainerAndTheOwnNetworks(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.status["/containers/gone/json"] = http.StatusNotFound
	_, err := engine.InspectContainer(t.Context(), "gone")
	require.ErrorIs(t, err, ErrNotFound)
	require.InDelta(t, 0, testutil.ToFloat64(engine.metrics.calls.WithLabelValues(callContainerInspect, outcomeError)), 0)
	runtime.networks = []map[string]any{{"Id": "n1", "Name": "builder-sandbox-1", "Labels": map[string]string{AgentLabel: "instance-1"}}}
	networks, err := engine.ListOwnNetworks(t.Context())
	require.NoError(t, err)
	require.Equal(t, []NetworkSummary{{ID: "n1", Name: "builder-sandbox-1", Labels: map[string]string{AgentLabel: "instance-1"}}}, networks)
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Contains(t, runtime.queries["/networks"], "builder.agent%3Dinstance-1")
}

// A cache's overlay is a local volume of the runtime with the overlay's options, labelled as its
// sandbox; a container mounts it by name; a path with a comma or a colon is refused (B94).
func TestAnOverlayIsAVolumeTheRuntimeMounts(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	overlay := Overlay{Lower: "/data/agent/layers/.empty", Upper: "/data/agent/sandboxes/s/upper/go-mod", Work: "/data/agent/sandboxes/s/work/go-mod"}
	require.NoError(t, engine.CreateOverlayVolume(t.Context(), "builder-sandbox-s-go-mod", map[string]string{AgentLabel: "instance-1"}, overlay))
	runtime.mutex.Lock()
	require.Equal(t, "local", runtime.volume["Driver"])
	require.Equal(t, map[string]any{
		"type": "overlay", "device": "overlay",
		"o": "lowerdir=/data/agent/layers/.empty,upperdir=/data/agent/sandboxes/s/upper/go-mod,workdir=/data/agent/sandboxes/s/work/go-mod",
	}, runtime.volume["DriverOpts"])
	require.Equal(t, map[string]any{AgentLabel: "instance-1"}, runtime.volume["Labels"])
	runtime.mutex.Unlock()
	require.Error(t, engine.CreateOverlayVolume(t.Context(), "v", nil, Overlay{Lower: "/a,b", Upper: "/u", Work: "/w"}))
	require.Error(t, engine.CreateOverlayVolume(t.Context(), "v", nil, Overlay{Lower: "/l", Upper: "/u:x", Work: "/w"}))

	_, err := engine.CreateContainer(t.Context(), ContainerSpec{
		Name: "builder-sandbox-s", Image: image, Mounts: []Mount{{Source: "builder-sandbox-s-go-mod", Target: "/cache/go-mod", Volume: true}},
	})
	require.NoError(t, err)
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	mounts := runtime.created["HostConfig"].(map[string]any)["Mounts"].([]any)
	require.Equal(t, "volume", mounts[0].(map[string]any)["Type"])
	require.Equal(t, "builder-sandbox-s-go-mod", mounts[0].(map[string]any)["Source"])
}

// A volume that is gone is removed, and the listing names the agent's own volumes (B86).
func TestTheOwnVolumesAreListedAndRemoved(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.status["/volumes/gone"] = http.StatusNotFound
	require.NoError(t, engine.RemoveVolume(t.Context(), "gone"))
	runtime.volumes = []map[string]any{{"Name": "builder-sandbox-s-bun", "Labels": map[string]string{AgentLabel: "instance-1", "builder.sandbox": "s"}}}
	listed, err := engine.ListOwnVolumes(t.Context())
	require.NoError(t, err)
	require.Equal(t, []VolumeSummary{{Name: "builder-sandbox-s-bun", Labels: map[string]string{AgentLabel: "instance-1", "builder.sandbox": "s"}}}, listed)
	require.Contains(t, runtime.queries["/volumes"], "builder.agent")
}

// A one-shot container runs as uid 0 with no capability but the ones it names, no network, a
// read-only root and its binds at the host's paths; its exit code is answered and it is removed (B101).
func TestAOneShotContainerRunsWithItsCapabilitiesAlone(t *testing.T) {
	t.Parallel()
	engine, runtime := sandboxEngine(t)
	runtime.exit = 3
	code, err := engine.RunOneShot(t.Context(), OneShot{
		Name: "builder-trash-1", Image: image, Capabilities: []string{"CAP_DAC_OVERRIDE"}, Binds: []string{"/data/agent/trash"},
		Entrypoint: []string{"/builder", "agent", "empty-trash", "/data/agent/trash"},
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), code)
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	var created struct {
		container.Config
		HostConfig container.HostConfig
	}
	raw, err := json.Marshal(runtime.created)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &created))
	require.Equal(t, "0:0", created.User)
	host := created.HostConfig
	require.Equal(t, []string{"ALL"}, host.CapDrop)
	require.Equal(t, []string{"CAP_DAC_OVERRIDE"}, host.CapAdd)
	require.Equal(t, []string{"no-new-privileges"}, host.SecurityOpt)
	require.True(t, host.ReadonlyRootfs)
	require.Equal(t, "none", string(host.NetworkMode))
	require.Len(t, host.Mounts, 1)
	require.Equal(t, "/data/agent/trash", host.Mounts[0].Source)
	require.Equal(t, "/data/agent/trash", host.Mounts[0].Target)
	require.Contains(t, runtime.requests, "DELETE /containers/c0ffee", "removed after its end")
	_, err = engine.RunOneShot(t.Context(), OneShot{Image: "alpine"})
	require.Error(t, err, "an image's id only")
}
