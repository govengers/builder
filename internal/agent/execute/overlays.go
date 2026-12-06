package execute

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/model"
)

// The overlay caches (B94): every cache of model.SandboxCaches is an overlay volume of the runtime,
// its lower layer read-only, its upper and work directories the sandbox's own,
// `<sandbox>/{upper,work}/<name>`. Until a promotion publishes a generation (W9c's next slice)
// every lower is the agent's one empty directory, `<data>/agent/layers/.empty`: the first
// generation starts empty, nothing M1's caches admitted is carried over.
const (
	upperDirectory = "upper"
	workDirectory  = "work"
)

// emptyLower is the lower layer of a project without a generation.
func (e *Executor) emptyLower() string {
	return filepath.Join(e.options.DataDirectory, "agent", "layers", ".empty")
}

// volumeName is the name of a sandbox's volume of one cache: the sandbox's id, never reused (B90).
func volumeName(sandbox uuid.UUID, cache model.Cache) string {
	return sandboxName(sandbox) + "-" + cache.Name
}

// layOutCaches makes the sandbox's upper and work directory of each cache and the empty lower.
func (e *Executor) layOutCaches(box *sandbox) error {
	if err := os.MkdirAll(e.emptyLower(), 0o755); err != nil { //nolint:gosec // G301: the runtime reads it as the lower layer
		return fmt.Errorf("the empty lower layer: %w", err)
	}
	for _, cache := range model.SandboxCaches {
		for _, directory := range []string{upperDirectory, workDirectory} {
			// the sandbox's user writes the upper, as M1's caches (B70); the work directory is the kernel's
			if err := os.MkdirAll(filepath.Join(box.directory, directory, cache.Name), 0o755); err != nil { //nolint:gosec // G301: see above
				return fmt.Errorf("the cache %s: %w", cache.Name, err)
			}
		}
	}
	return nil
}

// createVolumes creates the sandbox's overlay volume of each cache; each name is recorded before
// its create, so a create whose answer was lost is still removed by name.
func (e *Executor) createVolumes(ctx context.Context, box *sandbox, labels map[string]string) error {
	for _, cache := range model.SandboxCaches {
		name := volumeName(box.sandbox, cache)
		box.volumes = append(box.volumes, name)
		overlay := engine.Overlay{
			Lower: e.emptyLower(), Upper: filepath.Join(box.directory, upperDirectory, cache.Name), Work: filepath.Join(box.directory, workDirectory, cache.Name),
		}
		if err := e.options.Runtime.CreateOverlayVolume(ctx, name, labels, overlay); err != nil {
			return fmt.Errorf("create the cache %s's overlay: %w", cache.Name, err)
		}
	}
	return nil
}

// cacheMounts mount the sandbox's overlay volumes at /cache/<name> (B70, B94).
func cacheMounts(box *sandbox) []engine.Mount {
	mounts := make([]engine.Mount, 0, len(model.SandboxCaches))
	for _, cache := range model.SandboxCaches {
		mounts = append(mounts, engine.Mount{Source: volumeName(box.sandbox, cache), Target: "/cache/" + cache.Name, Volume: true})
	}
	return mounts
}

// removeVolumes removes the sandbox's volumes not removed yet; the container is gone first.
func (e *Executor) removeVolumes(ctx context.Context, box *sandbox) error {
	for len(box.volumes) > 0 {
		if err := e.options.Runtime.RemoveVolume(ctx, box.volumes[0]); err != nil {
			return fmt.Errorf("remove the sandbox's volume %s: %w", box.volumes[0], err)
		}
		box.volumes = box.volumes[1:]
	}
	return nil
}

// The trash (B101): an overlay's `work/work` is made by the kernel as root with mode 000 and stays
// non-empty after a run that deleted a lower file, which the agent's uid cannot remove. The agent
// keeps no capability: a sandbox's `work/` is renamed into `<data>/agent/trash/` (its own directory,
// so the rename needs none), and a one-shot container of the agent's image, uid 0 with only
// CAP_DAC_OVERRIDE, mounting the trash alone, empties it when it holds trashThreshold entries and
// at the agent's start.
const trashThreshold = 100

// trashDirectory is the agent's trash.
func (e *Executor) trashDirectory() string {
	return filepath.Join(e.options.DataDirectory, "agent", "trash")
}

// trashWork renames the sandbox directory's `work/` into the trash under the sandbox's id; a
// directory without one is done.
func (e *Executor) trashWork(directory string) error {
	if err := os.MkdirAll(e.trashDirectory(), 0o750); err != nil {
		return fmt.Errorf("the trash: %w", err)
	}
	err := os.Rename(filepath.Join(directory, workDirectory), filepath.Join(e.trashDirectory(), filepath.Base(directory)+"-"+uuid.NewString()))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("move the sandbox's work directory into the trash: %w", err)
	}
	if entries, err := os.ReadDir(e.trashDirectory()); err == nil && len(entries) >= trashThreshold {
		e.EmptyTrashSoon()
	}
	return nil
}

// EmptyTrashSoon empties the trash on a goroutine of its own, one at a time, on the agent's
// shutdown context: a release never waits for it, and a failure is said on its wide event and
// retried at the next threshold or start.
func (e *Executor) EmptyTrashSoon() {
	e.mutex.Lock()
	if e.emptying {
		e.mutex.Unlock()
		return
	}
	e.emptying = true
	e.mutex.Unlock()
	go func() {
		defer func() {
			e.mutex.Lock()
			e.emptying = false
			e.mutex.Unlock()
		}()
		_ = e.EmptyTrash(e.options.Shutdown)
	}()
}

// EmptyTrash runs the one-shot container that empties the trash and waits for it; nothing to do
// without the agent's image (a test's executor) or with an empty trash.
func (e *Executor) EmptyTrash(ctx context.Context) error {
	entries, err := os.ReadDir(e.trashDirectory())
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(entries) == 0) || e.options.AgentImage == "" {
		return nil
	}
	we := wideevent.Begin(e.emitter(), "execute.trash")
	defer we.Emit()
	we.Int("execute.trash.entries", len(entries))
	err = e.emptyTrash(ctx)
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		return err
	}
	we.Success()
	return nil
}

func (e *Executor) emptyTrash(ctx context.Context) error {
	image, err := e.options.Runtime.Digest(ctx, e.options.AgentImage)
	if err != nil {
		return fmt.Errorf("look the agent's image %s up: %w", e.options.AgentImage, err)
	}
	labels := e.labels(Assignment{Sandbox: uuid.New()})
	delete(labels, "builder.project") // of no project
	code, err := e.options.Runtime.RunOneShot(ctx, engine.OneShot{
		Name: "builder-trash-" + uuid.NewString(), Image: image, Labels: labels, Capabilities: []string{"CAP_DAC_OVERRIDE"},
		Binds: []string{e.trashDirectory()}, Entrypoint: []string{"/builder", "agent", "empty-trash", e.trashDirectory()},
	})
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("the trash's one-shot container exited %d", code)
	}
	return nil
}

// emitter is the options' emitter, or one that drops every event.
func (e *Executor) emitter() wideevent.Emitter {
	if e.options.Emitter != nil {
		return e.options.Emitter
	}
	return wideevent.EmitterFunc(func(*wideevent.Event) {})
}
