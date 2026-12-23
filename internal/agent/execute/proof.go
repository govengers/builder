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

// ProveCgroups is the agent's start check of B88: the runtime runs the systemd cgroup driver on
// cgroup v2, and a probe container's cgroup is where the evidence is read. The probe runs the
// agent's own image (reference, and its id, B74) with no capability and no network, its runner as PID 1; the
// agent reads `cgroup.procs` and `memory.events` while the runner waits for a job, then releases
// it. A failure refuses the agent's start, never a run that would be `errored` for missing evidence.
// Where the evidence is not the host's cgroups (Options.Evidence, B148) there is nothing to prove.
func (e *Executor) ProveCgroups(ctx context.Context, reference, image string) (err error) {
	if _, ofThisHost := e.options.Evidence.(hostEvidence); !ofThisHost {
		return nil
	}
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
	id := uuid.New()
	box := e.newSandbox(id)
	defer func() { err = errors.Join(err, e.release(ctx, box)) }() // the probe is never left behind
	labels := e.labels(Assignment{Sandbox: id})
	delete(labels, "builder.project")                                                  // of no project
	if err := os.MkdirAll(filepath.Join(box.directory, "socket"), 0o755); err != nil { //nolint:gosec // G301: the probe's user reads it
		return err
	}
	if box.session, err = Listen(filepath.Join(box.directory, "socket", "agent.sock")); err != nil {
		return err
	}
	box.containerName = sandboxName(id)
	if box.container, err = e.options.Runtime.CreateContainer(ctx, containers.ContainerSpec{
		Name: box.containerName, Image: image, Reference: reference, Labels: labels,
		User: "1000:1000", Entrypoint: []string{"/opt/builder/builder", "runner"}, Network: "none",
		Mounts: []containers.Mount{
			{Source: filepath.Join(box.directory, "socket"), Target: "/run/builder", ReadOnly: true},
			{Source: e.options.RunnerBinary, Target: "/opt/builder/builder", ReadOnly: true},
		},
		CPUs: 1, Memory: probeMemory, Processes: probeProcesses,
	}); err != nil {
		return fmt.Errorf("create the cgroup probe: %w", err)
	}
	if err := e.options.Runtime.StartContainer(ctx, box.container); err != nil {
		return fmt.Errorf("start the cgroup probe: %w", err)
	}
	if _, err := box.session.Accept(ctx, time.Now().Add(connectTimeout)); err != nil {
		return fmt.Errorf("the cgroup probe's runner: %w", err)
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

// The probe's limits: the runner waiting for a job, nothing else.
const (
	probeMemory    = 64 << 20
	probeProcesses = 16
)
