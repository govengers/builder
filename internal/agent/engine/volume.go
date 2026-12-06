package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// The calls of volumes and one-shot containers the metrics name (W9c).
const (
	callVolumeCreate  = "volume_create"
	callVolumeRemove  = "volume_remove"
	callVolumeList    = "volume_list"
	callContainerWait = "container_wait"
)

// Overlay is an overlay mount a sandbox's cache is (B94): the lower layer read-only, the upper and
// the work directory the sandbox's own, every path a host path below the data directory (B80).
type Overlay struct {
	Lower, Upper, Work string
}

// options are the local driver's options of the overlay: the runtime mounts it, so the agent needs
// no capability (B94). A path with a comma or a colon would break them, and is refused.
func (o Overlay) options() (map[string]string, error) {
	for _, path := range []string{o.Lower, o.Upper, o.Work} {
		if path == "" || strings.ContainsAny(path, ",:") {
			return nil, fmt.Errorf("an overlay's path %q is empty or holds a comma or a colon", path)
		}
	}
	return map[string]string{
		"type": "overlay", "device": "overlay", "o": "lowerdir=" + o.Lower + ",upperdir=" + o.Upper + ",workdir=" + o.Work,
	}, nil
}

// CreateOverlayVolume creates a local volume of the runtime that mounts overlay, labelled as the
// sandbox is (B94); the container mounts it by name, the runtime mounts it at the container's start.
func (e *Engine) CreateOverlayVolume(ctx context.Context, name string, labels map[string]string, overlay Overlay) error {
	options, err := overlay.options()
	if err != nil {
		return err
	}
	return e.call(ctx, callVolumeCreate, callTimeout, func(calling context.Context) error {
		_, err := e.client.VolumeCreate(calling, client.VolumeCreateOptions{Name: name, Driver: "local", DriverOpts: options, Labels: labels})
		return err
	})
}

// RemoveVolume removes a volume once no container uses it; one that is gone already is removed.
func (e *Engine) RemoveVolume(ctx context.Context, name string) error {
	return e.call(ctx, callVolumeRemove, callTimeout, func(calling context.Context) error {
		_, err := e.client.VolumeRemove(calling, name, client.VolumeRemoveOptions{})
		return gone(err, cerrdefs.IsNotFound)
	})
}

// VolumeSummary is one of the agent's own volumes, as a listing names it.
type VolumeSummary struct {
	Name   string
	Labels map[string]string
}

// ListOwnVolumes lists every volume of the agent's instance: the leftovers of a crashed agent (B86).
func (e *Engine) ListOwnVolumes(ctx context.Context) ([]VolumeSummary, error) {
	var summaries []VolumeSummary
	err := e.call(ctx, callVolumeList, callTimeout, func(calling context.Context) error {
		listed, err := e.client.VolumeList(calling, client.VolumeListOptions{Filters: client.Filters{}.Add("label", AgentLabel+"="+e.instance)})
		if err != nil {
			return err
		}
		for _, item := range listed.Items {
			summaries = append(summaries, VolumeSummary{Name: item.Name, Labels: item.Labels})
		}
		return nil
	})
	return summaries, err
}

// OneShot is a short container of the agent's own image that does one thing and ends (B101): the
// trash's emptying, as uid 0 with only the capabilities Capabilities names, no network, a read-only
// root, and the host paths Binds mounts read-write at the same paths.
type OneShot struct {
	Name         string
	Image        string // the image's id (sha256:...), never a reference (B74)
	Labels       map[string]string
	Capabilities []string
	Binds        []string
	Entrypoint   []string
}

// oneShotBound bounds a one-shot container from its create to its end.
const oneShotBound = 10 * time.Minute

// RunOneShot creates, starts and waits for the one-shot container, then removes it whatever came,
// and answers its exit code; it ends at oneShotBound.
func (e *Engine) RunOneShot(ctx context.Context, shot OneShot) (int64, error) {
	if !imageID.MatchString(shot.Image) {
		return 0, fmt.Errorf("one-shot create: the image %q is not an image's id (sha256:<64 hex>)", shot.Image)
	}
	bounded, cancel := context.WithTimeout(ctx, oneShotBound)
	defer cancel()
	mounts := make([]mount.Mount, 0, len(shot.Binds))
	for _, bind := range shot.Binds {
		mounts = append(mounts, mount.Mount{Type: mount.TypeBind, Source: bind, Target: bind})
	}
	var id string
	err := e.call(bounded, callContainerCreate, callTimeout, func(calling context.Context) error {
		created, err := e.client.ContainerCreate(calling, client.ContainerCreateOptions{
			Name: shot.Name,
			Config: &container.Config{
				Image: shot.Image, User: "0:0", Entrypoint: shot.Entrypoint, Labels: shot.Labels,
				Healthcheck: &container.HealthConfig{Test: []string{"NONE"}},
			},
			HostConfig: &container.HostConfig{
				Mounts: mounts, NetworkMode: "none", ReadonlyRootfs: true, CapDrop: []string{"ALL"}, CapAdd: shot.Capabilities,
				SecurityOpt: []string{"no-new-privileges"},
			},
			NetworkingConfig: &network.NetworkingConfig{},
		})
		id = created.ID
		return err
	})
	if err != nil {
		return 0, err
	}
	defer func() { _ = e.RemoveContainer(context.WithoutCancel(ctx), id) }()
	waited := e.client.ContainerWait(bounded, id, client.ContainerWaitOptions{Condition: container.WaitConditionNextExit})
	if err := e.StartContainer(bounded, id); err != nil {
		return 0, err
	}
	began := time.Now()
	select {
	case result := <-waited.Result:
		e.metrics.observe(callContainerWait, began, nil)
		if result.Error != nil {
			return result.StatusCode, fmt.Errorf("the one-shot container: %s", result.Error.Message)
		}
		return result.StatusCode, nil
	case err := <-waited.Error:
		e.metrics.observe(callContainerWait, began, err)
		return 0, fmt.Errorf("wait for the one-shot container: %w", err)
	}
}
