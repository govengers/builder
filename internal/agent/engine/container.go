package engine

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"

	"github.com/govengers/builder/internal/model"
)

// The calls of sandboxes the metrics name (W8f).
const (
	callContainerCreate  = "container_create"
	callContainerStart   = "container_start"
	callContainerKill    = "container_kill"
	callContainerRemove  = "container_remove"
	callContainerInspect = "container_inspect"
	callContainerList    = "container_list"
	callNetworkList      = "network_list"
	callNetworkCreate    = "network_create"
	callNetworkRemove    = "network_remove"
	callInfo             = "info"
)

// sandboxCalls are every call of this file, for the metrics' label set.
var sandboxCalls = []string{
	callContainerCreate, callContainerStart, callContainerKill, callContainerRemove, callContainerInspect, callContainerList,
	callNetworkCreate, callNetworkRemove, callNetworkList, callInfo, callVolumeCreate, callVolumeRemove, callVolumeList, callContainerWait,
}

// removeTimeout bounds a container's removal: its writable layer may take longer than callTimeout
// to delete (B86, B90).
const removeTimeout = 2 * time.Minute

// ErrNotFound is an inspection of a container the runtime does not have (any more): an answer.
var ErrNotFound = errors.New("no such container")

// imageID is the form of an image's id as Digest answers it (B74).
var imageID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ContainerSpec is a sandbox's container (B90): created from the image's id Digest answered, never
// its reference (B74, B91), with no capability, no new privileges and no health check.
type ContainerSpec struct {
	Name       string
	Image      string // the image's id Digest returned (sha256:...), never a reference (B74)
	Labels     map[string]string
	User       string
	Entrypoint []string
	Env        []string
	Mounts     []Mount
	Network    string
	CPUs       float64
	Memory     int64 // and its swap: the same bound
	Processes  int64
	// Tmpfs is the size of the tmpfs at /tmp, 0 for none (B90).
	Tmpfs int64
}

// Mount is a bind mount of a host path below the data directory (B80: the agent mounts its paths
// at the host's paths).
type Mount struct {
	Source   string
	Target   string
	ReadOnly bool
	// Volume says Source names a volume of the runtime (an overlay cache, B94), not a host path.
	Volume bool
}

// ContainerState is what the runtime says of a container: whether it runs, whether the kernel
// killed it for memory, and when it ended.
type ContainerState struct {
	Running    bool
	OOMKilled  bool
	FinishedAt time.Time
}

// NetworkSummary is one of the agent's own networks, as a listing names it.
type NetworkSummary struct {
	ID     string
	Name   string
	Labels map[string]string
}

// ContainerSummary is one of the agent's own containers, as a listing names it.
type ContainerSummary struct {
	ID     string
	Name   string
	Labels map[string]string
	State  string
}

// CreateNetwork creates a sandbox's network (B90), bridged, under its name.
func (e *Engine) CreateNetwork(ctx context.Context, name string, labels map[string]string) error {
	return e.call(ctx, callNetworkCreate, callTimeout, func(calling context.Context) error {
		_, err := e.client.NetworkCreate(calling, name, client.NetworkCreateOptions{Driver: "bridge", Labels: labels})
		return err
	})
}

// RemoveNetwork removes a network; one that is gone already is removed.
func (e *Engine) RemoveNetwork(ctx context.Context, name string) error {
	return e.call(ctx, callNetworkRemove, callTimeout, func(calling context.Context) error {
		_, err := e.client.NetworkRemove(calling, name, client.NetworkRemoveOptions{})
		return gone(err, cerrdefs.IsNotFound)
	})
}

// CreateContainer creates a sandbox's container and answers its full id (B90). An image that is
// not an id is refused: a reference would let the run's key and what ran diverge (B74).
func (e *Engine) CreateContainer(ctx context.Context, spec ContainerSpec) (string, error) {
	if !imageID.MatchString(spec.Image) {
		return "", fmt.Errorf("container create: the image %q is not an image's id (sha256:<64 hex>)", spec.Image)
	}
	mounts := make([]mount.Mount, 0, len(spec.Mounts))
	for _, bind := range spec.Mounts {
		kind := mount.TypeBind
		if bind.Volume {
			kind = mount.TypeVolume
		}
		mounts = append(mounts, mount.Mount{Type: kind, Source: bind.Source, Target: bind.Target, ReadOnly: bind.ReadOnly})
	}
	processes := spec.Processes
	var tmpfs map[string]string
	if spec.Tmpfs > 0 {
		tmpfs = map[string]string{model.SandboxTmpfsPath: model.SandboxTmpfsOptions(spec.Tmpfs)}
	}
	options := client.ContainerCreateOptions{
		Name: spec.Name,
		Config: &container.Config{
			Image: spec.Image, User: spec.User, Env: spec.Env, Entrypoint: spec.Entrypoint, Labels: spec.Labels,
			Healthcheck: &container.HealthConfig{Test: []string{"NONE"}},
		},
		HostConfig: &container.HostConfig{
			// the agent's runs' execution policy names both (model.AgentSandboxPolicy, B74)
			Mounts: mounts, Tmpfs: tmpfs, NetworkMode: container.NetworkMode(spec.Network), CapDrop: model.AgentSandboxCapabilitiesDropped(),
			SecurityOpt: model.AgentSandboxSecurityOptions(),
			Resources: container.Resources{
				NanoCPUs: int64(spec.CPUs * 1e9), Memory: spec.Memory, MemorySwap: spec.Memory, PidsLimit: &processes,
			},
		},
		NetworkingConfig: &network.NetworkingConfig{},
	}
	var id string
	err := e.call(ctx, callContainerCreate, callTimeout, func(calling context.Context) error {
		created, err := e.client.ContainerCreate(calling, options)
		id = created.ID
		return err
	})
	return id, err
}

// StartContainer starts a container.
func (e *Engine) StartContainer(ctx context.Context, id string) error {
	return e.call(ctx, callContainerStart, callTimeout, func(calling context.Context) error {
		_, err := e.client.ContainerStart(calling, id, client.ContainerStartOptions{})
		return err
	})
}

// KillContainer sends the container SIGKILL; one that ended already is killed.
func (e *Engine) KillContainer(ctx context.Context, id string) error {
	return e.call(ctx, callContainerKill, callTimeout, func(calling context.Context) error {
		_, err := e.client.ContainerKill(calling, id, client.ContainerKillOptions{Signal: "KILL"})
		return gone(err, cerrdefs.IsNotFound, cerrdefs.IsConflict) // gone, or not running: nothing left to kill
	})
}

// RemoveContainer removes a container, by its id or its name, with its anonymous volumes, running
// or not, within removeTimeout; one that is gone already is removed.
func (e *Engine) RemoveContainer(ctx context.Context, id string) error {
	return e.call(ctx, callContainerRemove, removeTimeout, func(calling context.Context) error {
		_, err := e.client.ContainerRemove(calling, id, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
		return gone(err, cerrdefs.IsNotFound)
	})
}

// InspectContainer answers the container's state as the runtime keeps it (B88's slow path);
// ErrNotFound for a container it does not have.
func (e *Engine) InspectContainer(ctx context.Context, id string) (ContainerState, error) {
	var state ContainerState
	missing := false
	err := e.call(ctx, callContainerInspect, callTimeout, func(calling context.Context) error {
		inspected, err := e.client.ContainerInspect(calling, id, client.ContainerInspectOptions{})
		if cerrdefs.IsNotFound(err) {
			missing = true
			return nil // an answer, not a failed call
		}
		if err != nil {
			return err
		}
		if current := inspected.Container.State; current != nil {
			state.Running, state.OOMKilled = current.Running, current.OOMKilled
			if finished, parseErr := time.Parse(time.RFC3339Nano, current.FinishedAt); parseErr == nil {
				state.FinishedAt = finished
			}
		}
		return nil
	})
	if err == nil && missing {
		return state, fmt.Errorf("container inspect %s: %w", id, ErrNotFound)
	}
	return state, err
}

// ListOwnContainers lists every container of the agent's instance, running or not: what a
// reopened event stream may have missed, and the leftovers at the agent's start (B86, B88).
func (e *Engine) ListOwnContainers(ctx context.Context) ([]ContainerSummary, error) {
	var summaries []ContainerSummary
	err := e.call(ctx, callContainerList, callTimeout, func(calling context.Context) error {
		listed, err := e.client.ContainerList(calling, client.ContainerListOptions{
			All: true, Filters: client.Filters{}.Add("label", AgentLabel+"="+e.instance),
		})
		if err != nil {
			return err
		}
		for _, item := range listed.Items {
			name := ""
			if len(item.Names) > 0 {
				name = strings.TrimPrefix(item.Names[0], "/")
			}
			summaries = append(summaries, ContainerSummary{ID: item.ID, Name: name, Labels: item.Labels, State: string(item.State)})
		}
		return nil
	})
	return summaries, err
}

// ListOwnNetworks lists every network of the agent's instance: the leftovers of a crashed agent,
// which would exhaust the runtime's address pools (B86).
func (e *Engine) ListOwnNetworks(ctx context.Context) ([]NetworkSummary, error) {
	var summaries []NetworkSummary
	err := e.call(ctx, callNetworkList, callTimeout, func(calling context.Context) error {
		listed, err := e.client.NetworkList(calling, client.NetworkListOptions{
			Filters: client.Filters{}.Add("label", AgentLabel+"="+e.instance),
		})
		if err != nil {
			return err
		}
		for _, item := range listed.Items {
			summaries = append(summaries, NetworkSummary{ID: item.ID, Name: item.Name, Labels: item.Labels})
		}
		return nil
	})
	return summaries, err
}

// CgroupDriver answers the runtime's cgroup driver and version (B88: the agent starts only on
// cgroup v2 with the systemd driver).
func (e *Engine) CgroupDriver(ctx context.Context) (driver, version string, err error) {
	err = e.call(ctx, callInfo, callTimeout, func(calling context.Context) error {
		info, infoErr := e.client.Info(calling, client.InfoOptions{})
		if infoErr != nil {
			return infoErr
		}
		driver, version = info.Info.CgroupDriver, info.Info.CgroupVersion
		return nil
	})
	return driver, version, err
}

// gone answers nil for an error that says the object is in the state asked for already: an answer,
// observed as ok like Digest's missing image, not a failed call.
func gone(err error, answers ...func(error) bool) error {
	for _, answer := range answers {
		if err != nil && answer(err) {
			return nil
		}
	}
	return err
}

// call runs one call of the runtime within its bound and observes it.
func (e *Engine) call(ctx context.Context, name string, bound time.Duration, work func(calling context.Context) error) error {
	calling, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	began := time.Now()
	err := work(calling)
	e.metrics.observe(name, began, err)
	if err != nil {
		return fmt.Errorf("%s: %w", strings.ReplaceAll(name, "_", " "), err)
	}
	return nil
}
