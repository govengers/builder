package engine

import (
	"context"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"

	"github.com/govengers/builder/internal/agent/containers"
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
	callNetworkCreate, callNetworkRemove, callNetworkList, callInfo,
}

// removeTimeout bounds a container's removal: its writable layer may take longer than callTimeout
// to delete (B86, B90).
const removeTimeout = 2 * time.Minute

// startTimeout bounds a container's start: a loaded daemon has taken 30 s for one (B90).
const startTimeout = time.Minute

// imageID is the form of an image's id as Digest answers it (B74).
var imageID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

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

// checkImageVolumes refuses an image that declares a volume in the sandbox's way: the runtime
// makes an anonymous volume of each, writable and filled from the image. It makes none where a
// mount or a tmpfs of the sandbox lies already, so a volume at exactly such a path passes. The
// paths are compared cleaned, no link followed: beside a mount at /run/x the runtime makes a
// volume at /var/run/x.
func (e *Engine) checkImageVolumes(ctx context.Context, spec containers.ContainerSpec) error {
	var declared []string
	if known, found := e.volumes.Load(spec.Image); found {
		declared, _ = known.([]string)
	} else {
		var err error
		if _, declared, err = e.lookUp(ctx, spec.Image); err != nil {
			return err
		}
	}
	var mounted []string
	for _, bind := range spec.Mounts {
		mounted = append(mounted, path.Clean(bind.Target))
	}
	if spec.Tmpfs > 0 {
		mounted = append(mounted, model.SandboxTmpfsPath)
	}
	declared = slices.DeleteFunc(slices.Clone(declared), func(volume string) bool { return slices.Contains(mounted, path.Clean(volume)) })
	return containers.CheckImageVolumes(declared, spec)
}

// CreateContainer creates a sandbox's container and answers its full id (B90). An image that is
// not an id is refused: a reference would let the run's key and what ran diverge (B74).
func (e *Engine) CreateContainer(ctx context.Context, spec containers.ContainerSpec) (string, error) {
	if !imageID.MatchString(spec.Image) {
		return "", fmt.Errorf("container create: the image %q is not an image's id (sha256:<64 hex>)", spec.Image)
	}
	mounts := make([]mount.Mount, 0, len(spec.Mounts))
	for _, bind := range spec.Mounts {
		mounts = append(mounts, mount.Mount{Type: mount.TypeBind, Source: bind.Source, Target: bind.Target, ReadOnly: bind.ReadOnly})
	}
	if err := e.checkImageVolumes(ctx, spec); err != nil {
		return "", fmt.Errorf("container create: %w", err)
	}
	processes := spec.Processes
	var tmpfs map[string]string
	if spec.Tmpfs > 0 {
		tmpfs = map[string]string{model.SandboxTmpfsPath: model.SandboxTmpfsOptions(spec.Tmpfs)}
	}
	options := client.ContainerCreateOptions{
		Name: spec.Name,
		Config: &container.Config{
			Image: spec.Image, User: spec.User, WorkingDir: model.SandboxWorkspace, Env: spec.Env, Entrypoint: spec.Entrypoint, Labels: spec.Labels,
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
	return e.create(ctx, spec, options)
}

// create makes the container. An image that vanished since its lookup is model.ErrImageMissing,
// an answer and no failed call.
func (e *Engine) create(ctx context.Context, spec containers.ContainerSpec, options client.ContainerCreateOptions) (string, error) {
	var id string
	var vanished error
	err := e.call(ctx, callContainerCreate, callTimeout, func(calling context.Context) error {
		created, err := e.client.ContainerCreate(calling, options)
		id = created.ID
		if cerrdefs.IsNotFound(err) { // the image's, or something else's: the lookup says
			if _, _, looked := e.lookUp(calling, spec.Image); errors.Is(looked, model.ErrImageMissing) {
				vanished = fmt.Errorf("container create: image %s: %w", spec.Reference, model.ErrImageMissing)
				return nil
			}
		}
		return err
	})
	if vanished != nil {
		return "", vanished
	}
	return id, err
}

// StartContainer starts a container, within startTimeout. The daemon goes on with a start whose
// caller gave up, so a start that ran into that bound, but not one ctx ended, is judged by the
// container's state: one that runs is started. It is never started a second time.
func (e *Engine) StartContainer(ctx context.Context, id string) error {
	err := e.call(ctx, callContainerStart, e.startTimeout, func(calling context.Context) error {
		_, err := e.client.ContainerStart(calling, id, client.ContainerStartOptions{})
		return err
	})
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		return err
	}
	state, inspectErr := e.InspectContainer(ctx, id)
	if inspectErr == nil && state.Running {
		return nil
	}
	return errors.Join(err, inspectErr)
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
func (e *Engine) InspectContainer(ctx context.Context, id string) (containers.ContainerState, error) {
	var state containers.ContainerState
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
		return state, fmt.Errorf("container inspect %s: %w", id, containers.ErrNotFound)
	}
	return state, err
}

// ListOwnContainers lists every container of the agent's instance, running or not: what a
// reopened event stream may have missed, and the leftovers at the agent's start (B86, B88).
func (e *Engine) ListOwnContainers(ctx context.Context) ([]containers.ContainerSummary, error) {
	var summaries []containers.ContainerSummary
	err := e.call(ctx, callContainerList, callTimeout, func(calling context.Context) error {
		listed, err := e.client.ContainerList(calling, client.ContainerListOptions{
			All: true, Filters: client.Filters{}.Add("label", containers.AgentLabel+"="+e.instance),
		})
		if err != nil {
			return err
		}
		for _, item := range listed.Items {
			name := ""
			if len(item.Names) > 0 {
				name = strings.TrimPrefix(item.Names[0], "/")
			}
			summaries = append(summaries, containers.ContainerSummary{ID: item.ID, Name: name, Labels: item.Labels})
		}
		return nil
	})
	return summaries, err
}

// ListOwnNetworks lists every network of the agent's instance: the leftovers of a crashed agent,
// which would exhaust the runtime's address pools (B86).
func (e *Engine) ListOwnNetworks(ctx context.Context) ([]containers.NetworkSummary, error) {
	var summaries []containers.NetworkSummary
	err := e.call(ctx, callNetworkList, callTimeout, func(calling context.Context) error {
		listed, err := e.client.NetworkList(calling, client.NetworkListOptions{
			Filters: client.Filters{}.Add("label", containers.AgentLabel+"="+e.instance),
		})
		if err != nil {
			return err
		}
		for _, item := range listed.Items {
			summaries = append(summaries, containers.NetworkSummary{Name: item.Name, Labels: item.Labels})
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

// RootDirectory answers the directory the runtime keeps its data in, as its host names it.
func (e *Engine) RootDirectory(ctx context.Context) (root string, err error) {
	err = e.call(ctx, callInfo, callTimeout, func(calling context.Context) error {
		info, infoErr := e.client.Info(calling, client.InfoOptions{})
		if infoErr != nil {
			return infoErr
		}
		root = info.Info.DockerRootDir
		return nil
	})
	return root, err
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
	e.metrics.Observe(name, began, err)
	if err != nil {
		return fmt.Errorf("%s: %w", strings.ReplaceAll(name, "_", " "), err)
	}
	return nil
}
