package execute

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runner/protocol"
)

// probeAnswer bounds the probe's command, from its job to its end.
const probeAnswer = 30 * time.Second

// proveSandbox starts a sandbox as a run gets one, without a project's caches, and runs one
// command in it. The runner's connection shows that the socket is shared, the user map that root
// of the sandbox is not the node's, and the evidence that the runner reads its own cgroup.
func (e *Executor) proveSandbox(ctx context.Context, reference, image string, limits Limits) (err error) {
	box, err := e.startProbe(ctx, func(box *sandbox, labels map[string]string) containers.ContainerSpec {
		box.image, box.network = image, "none"
		assignment := Assignment{Image: reference, Limits: limits}
		spec := e.spec(assignment, box, labels)
		spec.Mounts = spec.Mounts[:len(spec.Mounts)-len(model.SandboxCaches)] // of no project
		return spec
	})
	if box != nil {
		defer func() { err = errors.Join(err, e.release(ctx, box)) }() // the probe is never left behind
	}
	if err != nil {
		return err
	}
	output, exited, err := runProbe(ctx, box.session, []string{"cat", "/proc/self/uid_map"})
	if err != nil {
		return err
	}
	if exited.Status != 0 {
		return fmt.Errorf("the probe's command ended with status %d: %s", exited.Status, output)
	}
	if err := unprivileged(output); err != nil {
		return err
	}
	if _, err := e.options.Evidence.Processes(box.container, exited.Evidence); err != nil {
		return fmt.Errorf("the sandbox's processes: %w", err)
	}
	if _, err := e.options.Evidence.OOMKills(box.container, exited.Evidence); err != nil {
		return fmt.Errorf("the sandbox's memory kills: %w", err)
	}
	return nil
}

// runProbe has the runner run command and returns what it wrote and how it ended.
func runProbe(ctx context.Context, session *Session, command []string) (string, protocol.Exited, error) {
	deadline := time.Now().Add(probeAnswer)
	if err := session.Send(protocol.Job{Command: command, Environment: model.SandboxEnvironment()}, deadline); err != nil {
		return "", protocol.Exited{}, fmt.Errorf("send the probe's command: %w", err)
	}
	bound := time.NewTimer(probeAnswer)
	defer bound.Stop()
	var output strings.Builder
	for {
		select {
		case message := <-session.Messages():
			switch typed := message.(type) {
			case protocol.Output:
				output.Write(typed)
			case protocol.Failed:
				return "", protocol.Exited{}, fmt.Errorf("the probe's command: %s", typed.Reason)
			case protocol.Exited:
				return output.String(), typed, nil
			}
		case <-session.Ended():
			return "", protocol.Exited{}, errors.New("the probe's runner ended before its command did")
		case <-bound.C:
			return "", protocol.Exited{}, fmt.Errorf("the probe's command did not end within %s", probeAnswer)
		case <-ctx.Done():
			return "", protocol.Exited{}, ctx.Err()
		}
	}
}

// unprivileged reads a user map (`inside outside count` per line) and refuses one in which the
// sandbox's root is the node's, or that is not a map at all.
func unprivileged(userMap string) error {
	fields := strings.Fields(userMap)
	if len(fields) >= 3 && fields[0] == "0" {
		if outside, err := strconv.ParseUint(fields[1], 10, 32); err == nil && outside != 0 {
			return nil
		}
	}
	return fmt.Errorf("the sandbox has no user namespace of its own: its user map is %q", strings.TrimSpace(userMap))
}
