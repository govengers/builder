package pods

import (
	"errors"
	"fmt"
	"slices"

	wideevent "github.com/govengers/wide-event-logger"
	corev1 "k8s.io/api/core/v1"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/homecopy"
)

// A pod's own layer may lie on storage of the network, the agent's claim does not: so what a
// sandbox writes at its home goes to the claim (design B178). The claim's directory is empty, and a
// mount over the home would hide what the image has there, so an init container copies that first.
const (
	seedContainer = "seed-home"
	// seedPath is where the init container sees the sandbox's home directory.
	seedPath = "/opt/builder/home"
)

// withHome is spec with its home among its mounts, which the sandbox's container gets and the
// image's volumes are judged against.
func withHome(spec containers.ContainerSpec) containers.ContainerSpec {
	if spec.Home.Source != "" {
		spec.Mounts = append(slices.Clone(spec.Mounts), spec.Home)
	}
	return spec
}

// errHomeNotMounted is a spec whose init container would lack what it copies with or into.
var errHomeNotMounted = errors.New("the sandbox's home or its entrypoint's program is not among its mounts")

// seeding is the init container that fills the home: the sandbox's image, security and resources,
// so that a namespace's quota is charged no more (a pod counts the larger of its init container and
// its containers), running the sandbox's own program.
func seeding(spec containers.ContainerSpec, sandbox corev1.Container) (corev1.Container, error) {
	program := spec.Entrypoint[0]
	var mounts []corev1.VolumeMount
	for _, mount := range sandbox.VolumeMounts {
		switch mount.MountPath {
		case program:
			mounts = append(mounts, mount)
		case spec.Home.Target:
			mount.MountPath = seedPath
			mounts = append(mounts, mount)
		}
	}
	if len(mounts) != 2 {
		return corev1.Container{}, errHomeNotMounted
	}
	seed := sandbox
	seed.Name, seed.Env, seed.VolumeMounts = seedContainer, nil, mounts
	seed.Command = []string{literal(program), "seed-home", literal(spec.Home.Target), seedPath}
	seed.TerminationMessagePolicy = corev1.TerminationMessageFallbackToLogsOnError // the copy's own words
	return seed, nil
}

// leftOut is what the init container says it did not copy, "" for nothing.
func leftOut(pod *corev1.Pod) string {
	for _, status := range pod.Status.InitContainerStatuses {
		if ended := status.State.Terminated; ended != nil && ended.ExitCode == 0 {
			return redacted(ended.Message)
		}
	}
	return ""
}

// sayLeftOut emits one event for a sandbox whose home lacks something its image has there, so that
// whoever misses a file finds out why.
func (p *Pods) sayLeftOut(sandbox, said string) {
	if said == "" || p.options.Emitter == nil {
		return
	}
	we := wideevent.Begin(p.options.Emitter, "agent.sandbox_home")
	defer we.Emit()
	we.String("sandbox.container", sandbox).String("sandbox.home.left_out", said).Success()
}

// notSeeded is the init container's failure: the sandbox never ran (neverRan). An image whose home
// is too large is told apart, since every node would fail on it.
func notSeeded(pod *corev1.Pod) error {
	for _, status := range pod.Status.InitContainerStatuses {
		ended := status.State.Terminated
		switch {
		case ended == nil || ended.ExitCode == 0:
		case ended.ExitCode == homecopy.ExitTooLarge:
			return fmt.Errorf("%s: %w", redacted(ended.Message), containers.ErrImageHome)
		case pod.Status.Phase == corev1.PodFailed && pod.Status.Reason != "":
			// the pod's own end, an eviction for one, not the copy's doing
			return fmt.Errorf("the image's home was not copied: %s: %s: %w", pod.Status.Reason, redacted(pod.Status.Message), errNotExecuted)
		default:
			return fmt.Errorf("the image's home was not copied: %s: %s%s: %w", ended.Reason, redacted(ended.Message), unmappable(ended.Message), errNotExecuted)
		}
	}
	return nil
}
