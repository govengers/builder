package execute

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/containers"
)

// The runtime's cgroup setup the agent's memory evidence was proven on (B88).
const (
	provenDriver  = "systemd"
	provenVersion = "2"
)

// Prove is the agent's start check: one sandbox of the agent's own image (reference, and its id,
// B74), its runner as PID 1, is made and removed again. A failure refuses the agent's start,
// never a run that would be `errored` for what the runtime cannot do. Where the evidence is read
// from the host's cgroups the runtime's cgroup setup is proven (B88); where it is the runner's
// word (B148), a sandbox with limits, mounted as a run's, is proven by running a command in it
// (B152).
func (e *Executor) Prove(ctx context.Context, reference, image string, limits Limits) error {
	if _, ofThisHost := e.options.Evidence.(hostEvidence); ofThisHost {
		return e.proveCgroups(ctx, reference, image)
	}
	return e.proveSandbox(ctx, reference, image, limits)
}

// proveCgroups is the check of B88: the runtime runs the systemd cgroup driver on cgroup v2, and
// a probe container's cgroup is where the evidence is read. The probe has no capability and no
// network; the agent reads `cgroup.procs` and `memory.events` while the runner waits for a job,
// then releases it.
func (e *Executor) proveCgroups(ctx context.Context, reference, image string) (err error) {
	host, ok := e.options.Runtime.(CgroupHost)
	if !ok {
		return errors.New("the runtime names no cgroup driver; the agent's memory evidence is read from the host's cgroups (B88)")
	}
	driver, version, err := host.CgroupDriver(ctx)
	if err != nil {
		return fmt.Errorf("the runtime's cgroup driver: %w", err)
	}
	if driver != provenDriver || version != provenVersion {
		return fmt.Errorf("the runtime runs the %s cgroup driver on cgroup v%s; the agent's memory evidence is proven only for the %s driver on cgroup v%s (B88)",
			driver, version, provenDriver, provenVersion)
	}
	box, err := e.startProbe(ctx, func(box *sandbox, labels map[string]string) containers.ContainerSpec {
		return containers.ContainerSpec{
			Image: image, Reference: reference, Labels: labels,
			User: "1000:1000", Entrypoint: []string{"/opt/builder/builder", "runner"}, Network: "none",
			Mounts: []containers.Mount{
				{Source: filepath.Join(box.directory, "socket"), Target: "/run/builder", ReadOnly: true},
				{Source: e.options.RunnerBinary, Target: "/opt/builder/builder", ReadOnly: true},
			},
			CPUs: 1, Memory: probeMemory, Processes: probeProcesses,
		}
	})
	if box != nil {
		defer func() { err = errors.Join(err, e.release(ctx, box)) }() // the probe is never left behind
	}
	if err != nil {
		return err
	}
	path := e.options.Cgroups.Path(box.container)
	if _, err := e.options.Cgroups.Processes(box.container); err != nil {
		return fmt.Errorf("the sandbox's cgroup is not at %s: %w", path, err)
	}
	if _, err := e.options.Cgroups.OOMKills(box.container); err != nil {
		return fmt.Errorf("the sandbox's cgroup is not at %s: %w", path, err)
	}
	return nil // the release lets the runner go
}

// startProbe starts the probe's container, specified by spec, and returns once its runner
// connected. A returned sandbox is the caller's to release, also beside an error.
func (e *Executor) startProbe(
	ctx context.Context, spec func(box *sandbox, labels map[string]string) containers.ContainerSpec,
) (*sandbox, error) {
	id := uuid.New()
	box := e.newSandbox(id)
	labels := e.labels(Assignment{Sandbox: id})
	delete(labels, "builder.project") // of no project
	for _, directory := range []string{"socket", "workspace", inputsDirectory, outputsDirectory} {
		if err := os.MkdirAll(filepath.Join(box.directory, directory), 0o755); err != nil { //nolint:gosec // G301: the probe's user reads them
			return box, err
		}
	}
	var err error
	if box.session, err = Listen(filepath.Join(box.directory, "socket", "agent.sock")); err != nil {
		return box, err
	}
	box.containerName = sandboxName(id)
	wanted := spec(box, labels)
	wanted.Name = box.containerName
	if box.container, err = e.options.Runtime.CreateContainer(ctx, wanted); err != nil {
		return box, fmt.Errorf("create the probe: %w", err)
	}
	if err := e.options.Runtime.StartContainer(ctx, box.container); err != nil {
		return box, fmt.Errorf("start the probe: %w", err)
	}
	if _, err := box.session.Accept(ctx, time.Now().Add(connectTimeout)); err != nil {
		return box, fmt.Errorf("the probe's runner: %w", err)
	}
	return box, nil
}

// The probe's limits: the runner waiting for a job, nothing else.
const (
	probeMemory    = 64 << 20
	probeProcesses = 16
)
