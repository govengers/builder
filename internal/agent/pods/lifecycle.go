package pods

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

// Opening the gate lets the scheduler take the pod. A deadline of one second, long passed for a
// running pod, has the kubelet end its processes and keep the object with its status.
const (
	openGate    = `{"spec":{"schedulingGates":null}}`
	endDeadline = `{"spec":{"activeDeadlineSeconds":1}}`
)

// CreateContainer creates the pod behind its scheduling gate. Its name is the id.
func (p *Pods) CreateContainer(ctx context.Context, spec containers.ContainerSpec) (string, error) {
	pod, err := p.pod(spec)
	if err != nil {
		return "", fmt.Errorf("container create: %w", err)
	}
	err = p.call(ctx, callCreate, callTimeout, func(calling context.Context) error {
		if err := p.checkImageVolumes(calling, spec); err != nil {
			return err
		}
		_, err := p.pods.Create(calling, pod, metav1.CreateOptions{})
		return err
	})
	if err != nil {
		return "", err
	}
	return spec.Name, nil
}

// StartContainer lifts the gate and waits for the kubelet to run the process, for startBound at
// most: a node may have to pull the image first. A pull that cannot succeed ends the wait early.
// Otherwise the error at the bound quotes what the cluster last said about the pod.
func (p *Pods) StartContainer(ctx context.Context, id string) error {
	return p.call(ctx, callStart, p.startBound, func(starting context.Context) error {
		if err := p.patch(starting, id, openGate); err != nil {
			return err
		}
		held := "nothing was heard of the pod"
		err := p.await(starting, id, func(pod *corev1.Pod) (bool, error) {
			if pod == nil {
				return false, containers.ErrNotFound
			}
			if err := neverRan(pod); err != nil {
				return false, err
			}
			if state := stateOf(pod); state.Running || !state.FinishedAt.IsZero() {
				return true, nil
			}
			held = heldBy(pod)
			return false, refusedImage(pod)
		})
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("the pod did not start: %s: %w", held, err)
		}
		return err
	})
}

// KillContainer uses the deadline rather than a deletion, because B88 reads the pod's status
// after the kill. A pod bound to no node is the exception: nothing of it ran and no kubelet would
// ever act on a deadline, so it is deleted, and the kill returns once it is gone.
func (p *Pods) KillContainer(ctx context.Context, id string) error {
	return p.call(ctx, callKill, killBound, func(killing context.Context) error {
		pod, err := p.get(killing, id)
		if pod == nil || err != nil {
			return err
		}
		switch {
		case !stateOf(pod).FinishedAt.IsZero():
			return nil
		case pod.Spec.NodeName == "":
			if err := p.delete(killing, id); err != nil {
				return err
			}
		default:
			if err := p.patch(killing, id, endDeadline); err != nil {
				return ignoreNotFound(err)
			}
		}
		return p.await(killing, id, func(pod *corev1.Pod) (bool, error) {
			return pod == nil || !stateOf(pod).FinishedAt.IsZero(), nil
		})
	})
}

// RemoveContainer deletes the pod and waits until the API server no longer has it: the kubelet
// releases the object after the processes are gone, unless the grace is zero, so it never is.
func (p *Pods) RemoveContainer(ctx context.Context, id string) error {
	return p.call(ctx, callRemove, removeBound, func(removing context.Context) error {
		if err := p.delete(removing, id); err != nil {
			return err
		}
		return p.await(removing, id, func(pod *corev1.Pod) (bool, error) { return pod == nil, nil })
	})
}

// InspectContainer reads the pod's status.
func (p *Pods) InspectContainer(ctx context.Context, id string) (containers.ContainerState, error) {
	var pod *corev1.Pod
	err := p.call(ctx, callInspect, callTimeout, func(calling context.Context) (err error) {
		pod, err = p.get(calling, id)
		return err
	})
	switch {
	case err != nil:
		return containers.ContainerState{}, err
	case pod == nil:
		return containers.ContainerState{}, fmt.Errorf("container inspect %s: %w", id, containers.ErrNotFound)
	}
	return stateOf(pod), nil
}

// get returns the pod, or nil without an error if the API server has none of that name.
func (p *Pods) get(ctx context.Context, name string) (*corev1.Pod, error) {
	pod, err := p.pods.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil //nolint:nilnil // an answer: there is no such pod
	}
	if err != nil {
		return nil, err
	}
	return pod, nil
}

func (p *Pods) patch(ctx context.Context, name, patch string) error {
	_, err := p.pods.Patch(ctx, name, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// delete requests the deletion; an absent pod needs none.
func (p *Pods) delete(ctx context.Context, name string) error {
	return ignoreNotFound(p.pods.Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: new(int64(1))}))
}

func ignoreNotFound(err error) error {
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// rewatch is the wait before a watch that ended is opened again.
const rewatch = 200 * time.Millisecond

// await calls done with each new state of the pod, nil for no pod, until done returns true or an
// error. A list or watch that fails is tried again until ctx ends, since the API server restarts
// and throttles; only a refusal of the agent's rights ends the wait at once.
func (p *Pods) await(ctx context.Context, name string, done func(pod *corev1.Pod) (bool, error)) error {
	byName := fields.OneTermEqualSelector("metadata.name", name).String()
	var failed error // the latest failed list or watch, told when ctx ends
	for {
		finished, err, transient := p.awaitOnce(ctx, name, byName, done)
		switch {
		case transient == nil && (finished || err != nil):
			return err
		case apierrors.IsForbidden(transient) || apierrors.IsUnauthorized(transient):
			return transient
		case transient != nil:
			failed = transient
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), failed)
		case <-time.After(rewatch):
		}
	}
}

// awaitOnce lists the pod and watches from the list's version, which closes the gap between both,
// until done is finished or the watch ends. transient is the API server's failure, err done's.
func (p *Pods) awaitOnce(ctx context.Context, name, byName string, done func(pod *corev1.Pod) (bool, error)) (finished bool, err, transient error) {
	listed, err := p.pods.List(ctx, metav1.ListOptions{FieldSelector: byName})
	if err != nil {
		return false, nil, err
	}
	var pod *corev1.Pod
	for index := range listed.Items {
		if listed.Items[index].Name == name {
			pod = &listed.Items[index]
		}
	}
	if finished, err := done(pod); finished || err != nil {
		return finished, err, nil
	}
	watching, err := p.pods.Watch(ctx, metav1.ListOptions{FieldSelector: byName, ResourceVersion: listed.ResourceVersion})
	if err != nil {
		return false, nil, err
	}
	defer watching.Stop()
	finished, err = follow(ctx, watching, name, done)
	if ctx.Err() != nil {
		return false, nil, nil
	}
	return finished, err, nil
}

// follow drains one watch into done.
func follow(ctx context.Context, watching watch.Interface, name string, done func(pod *corev1.Pod) (bool, error)) (bool, error) {
	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case event, open := <-watching.ResultChan():
			if !open || event.Type == watch.Error {
				return false, nil
			}
			pod, ok := event.Object.(*corev1.Pod)
			if !ok || pod.Name != name {
				continue
			}
			if event.Type == watch.Deleted {
				pod = nil
			}
			if finished, err := done(pod); finished || err != nil {
				return finished, err
			}
		}
	}
}

// stateOf reads the sandbox's state from the pod's status. The container's state counts before
// the pod's phase, which only decides for a pod whose container never got a state.
func stateOf(pod *corev1.Pod) containers.ContainerState {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != sandboxContainer {
			continue
		}
		if status.State.Running != nil {
			return containers.ContainerState{Running: true}
		}
		if ended := status.State.Terminated; ended != nil {
			return containers.ContainerState{OOMKilled: ended.Reason == "OOMKilled", FinishedAt: finishedAt(ended.FinishedAt)}
		}
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return containers.ContainerState{FinishedAt: finishedAt(metav1.Time{})}
	}
	return containers.ContainerState{}
}

// finishedAt fills in the present for a status without a time: callers take a zero FinishedAt as
// "not finished".
func finishedAt(named metav1.Time) time.Time {
	if named.IsZero() {
		return time.Now()
	}
	return named.Time
}

// heldBy quotes the cluster on why the pod does not run.
func heldBy(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if waiting := status.State.Waiting; waiting != nil && waiting.Reason != "" {
			held := strings.TrimSuffix(waiting.Reason+": "+waiting.Message, ": ")
			if waiting.Reason == containerCreating {
				held += creatingHint + unmet(pod)
			}
			return held
		}
	}
	return cmp.Or(strings.TrimPrefix(unmet(pod), "; "), "phase "+string(pod.Status.Phase))
}

// The kubelet's waiting reason while it makes a container, and what a start that ends in it says:
// the reason itself is only told by the pod's events, which the agent has no right to.
const (
	containerCreating = "ContainerCreating"
	creatingHint      = ": the node has not made the container, the pod's events say why (a node without an uncovered " +
		"mount of /sys and /proc holds every pod with a user namespace of its own here)"
)

// unmet is the first condition of the pod that does not hold, after "; ", or nothing.
func unmet(pod *corev1.Pod) string {
	for _, condition := range pod.Status.Conditions {
		if condition.Status == corev1.ConditionFalse && condition.Reason != "" {
			return "; " + strings.TrimSuffix(condition.Reason+": "+condition.Message, ": ")
		}
	}
	return ""
}

// errNotExecuted is a start after which no process of the sandbox is known to have run.
var errNotExecuted = errors.New("the container's first process could not be executed")

// unstartedReasons are how a container's end reads when its process never ran, or nobody can say
// that it did; the exit code beside them is the kubelet's own.
var unstartedReasons = []string{"StartError", "ContainerCannotRun", "ContainerStatusUnknown"}

// neverRan recognizes a pod that is over without its process having run: the node could not
// execute it, or turned the pod away, evicted it or let its deadline pass before the container
// had any state. Docker refuses such a start, and so does this runtime, in the cluster's words.
func neverRan(pod *corev1.Pod) error {
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Running != nil {
			return nil
		}
		if ended := status.State.Terminated; ended != nil {
			if !slices.Contains(unstartedReasons, ended.Reason) {
				return nil
			}
			return fmt.Errorf("%s: %s: %w", ended.Reason, ended.Message, errNotExecuted)
		}
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return fmt.Errorf("%s: %s: %w", cmp.Or(pod.Status.Reason, string(pod.Status.Phase)), pod.Status.Message, errNotExecuted)
	}
	return nil
}

// errPullForbidden is a pull the node has no right to.
var errPullForbidden = errors.New("the node is not allowed to pull the image")

// refusedImage recognizes, by the kubelet's message, a pull that retrying will not repair.
func refusedImage(pod *corev1.Pod) error {
	for _, status := range pod.Status.ContainerStatuses {
		waiting := status.State.Waiting
		if waiting == nil {
			continue
		}
		message := strings.ToLower(waiting.Message)
		switch {
		case waiting.Reason == "InvalidImageName":
			return fmt.Errorf("%s: %w", waiting.Message, model.ErrImageMissing)
		case waiting.Reason != "ErrImagePull" && waiting.Reason != "ImagePullBackOff":
		case strings.Contains(message, "not found"):
			return fmt.Errorf("%s: %w", waiting.Message, model.ErrImageMissing)
		case strings.Contains(message, "unauthorized"), strings.Contains(message, "authorization failed"), strings.Contains(message, "403 forbidden"):
			return fmt.Errorf("%s: %w", waiting.Message, errPullForbidden)
		}
	}
	return nil
}
