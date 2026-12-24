package pods

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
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

// Opening the gate lets the scheduler take the pod; only this package's gate is lifted, another
// controller's keeps holding it. A deadline of one second, long passed for a
// running pod, has the kubelet end its processes and keep the object with its status.
const (
	openGate    = `{"spec":{"schedulingGates":[{"$patch":"delete","name":"` + startGate + `"}]}}`
	endDeadline = `{"spec":{"activeDeadlineSeconds":1}}`
)

// CreateContainer creates the pod behind its scheduling gate. Its name is the id.
func (p *Pods) CreateContainer(ctx context.Context, spec containers.ContainerSpec) (string, error) {
	spec = withHome(spec)
	pod, err := p.pod(spec)
	if err != nil {
		return "", fmt.Errorf("container create: %w", err)
	}
	err = p.call(ctx, callCreate, lookupBound+callTimeout, func(calling context.Context) error {
		reading, read := context.WithTimeout(calling, lookupBound) // the registry's tries take no time of the API's
		defer read()
		judged, err := p.checkImageVolumes(reading, spec)
		if err != nil {
			return err
		}
		repository, _, _ := strings.Cut(pod.Spec.Containers[0].Image, "@")
		pod.Spec.Containers[0].Image = repository + "@" + judged
		for index := range pod.Spec.InitContainers {
			pod.Spec.InitContainers[index].Image = repository + "@" + judged
		}
		creating, created := context.WithTimeout(calling, callTimeout)
		defer created()
		_, err = p.pods.Create(creating, pod, metav1.CreateOptions{})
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
		if err := p.patch(starting, id, types.StrategicMergePatchType, openGate); err != nil {
			return err
		}
		held, lacking := "nothing was heard of the pod", ""
		err := p.await(starting, id, func(pod *corev1.Pod) (bool, error) {
			if pod == nil {
				return false, containers.ErrNotFound
			}
			if err := neverRan(pod); err != nil {
				return false, err
			}
			if state := stateOf(pod); state.Running || !state.FinishedAt.IsZero() {
				lacking = leftOut(pod)
				return true, nil
			}
			held = heldBy(pod)
			return false, refusedImage(pod)
		})
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("the pod did not start: %s: %w", held, err)
		}
		p.sayLeftOut(id, lacking)
		return err
	})
}

// KillContainer uses the deadline rather than a deletion, because B88 reads the pod's status
// after the kill. A pod bound to no node is the exception: nothing of it ran and no kubelet would
// ever act on a deadline, so it is deleted, and the kill returns once it is gone.
func (p *Pods) KillContainer(ctx context.Context, id string) error {
	return p.call(ctx, callKill, killBound, func(killing context.Context) error {
		asked, err := p.end(killing, id)
		if !asked || err != nil {
			return err
		}
		return p.await(killing, id, func(pod *corev1.Pod) (bool, error) {
			return pod == nil || !stateOf(pod).FinishedAt.IsZero(), nil
		})
	})
}

// end asks for the pod's end: asked is false for a pod that is gone or over already. A pod is
// deleted only as it was seen on no node: one the scheduler bound meanwhile may have run, and is
// looked at again.
func (p *Pods) end(ctx context.Context, id string) (asked bool, err error) {
	for {
		pod, err := p.get(ctx, id)
		switch {
		case pod == nil || err != nil:
			return false, err
		case !stateOf(pod).FinishedAt.IsZero():
			return false, nil
		case pod.Spec.NodeName != "":
			err := p.patch(ctx, id, types.MergePatchType, endDeadline)
			return err == nil, ignoreNotFound(err)
		}
		err = p.delete(ctx, id, &metav1.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion})
		if !apierrors.IsConflict(err) {
			return err == nil, err
		}
	}
}

// RemoveContainer deletes the pod and waits until the API server no longer has it: the kubelet
// releases the object after the processes are gone, unless the grace is zero, so it never is.
func (p *Pods) RemoveContainer(ctx context.Context, id string) error {
	return p.call(ctx, callRemove, removeBound, func(removing context.Context) error {
		if err := p.delete(removing, id, nil); err != nil {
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

func (p *Pods) patch(ctx context.Context, name string, kind types.PatchType, patch string) error {
	_, err := p.pods.Patch(ctx, name, kind, []byte(patch), metav1.PatchOptions{})
	return err
}

// delete requests the deletion, only of the pod that meets the preconditions where they are
// given; an absent pod needs none.
func (p *Pods) delete(ctx context.Context, name string, unchanged *metav1.Preconditions) error {
	return ignoreNotFound(p.pods.Delete(ctx, name, metav1.DeleteOptions{GracePeriodSeconds: new(int64(1)), Preconditions: unchanged}))
}

func ignoreNotFound(err error) error {
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// The wait before a watch that ended is opened again, and the bound it doubles up to while the
// API server fails (RES-003).
const (
	rewatch    = 200 * time.Millisecond
	rewatchCap = 5 * time.Second
)

// await calls done with each new state of the pod, nil for no pod, until done returns true or an
// error. A list or watch that may pass if asked again is tried again, after a wait that grows,
// until ctx ends, since the API server restarts and throttles; another refusal ends the wait.
func (p *Pods) await(ctx context.Context, name string, done func(pod *corev1.Pod) (bool, error)) error {
	byName := fields.OneTermEqualSelector("metadata.name", name).String()
	var failed error // the latest failed list or watch, told when ctx ends
	wait := rewatch
	for {
		finished, err, refused := p.awaitOnce(ctx, name, byName, done)
		switch {
		case refused == nil && (finished || err != nil):
			return err
		case refused == nil:
			wait = rewatch
		case !passing(refused):
			return refused
		default:
			failed = refused
		}
		pause := wait
		if seconds, suggested := apierrors.SuggestsClientDelay(refused); suggested {
			pause = max(pause, time.Duration(seconds)*time.Second)
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), failed)
		case <-time.After(pause + rand.N(pause/5+1)): //nolint:gosec // G404: jitter needs no cryptographic randomness
		}
		if refused != nil {
			wait = min(2*wait, rewatchCap)
		}
	}
}

// passing says whether a failed request may succeed if it is sent again: the API server failed,
// throttles or no longer has the version asked from, or no answer of its came at all.
func passing(err error) bool {
	var answered apierrors.APIStatus
	if !errors.As(err, &answered) {
		return true
	}
	code := answered.Status().Code
	return code >= http.StatusInternalServerError || code == http.StatusTooManyRequests ||
		code == http.StatusRequestTimeout || code == http.StatusGone
}

// awaitOnce lists the pod and watches from the list's version, which closes the gap between both,
// until done is finished or the watch ends. refused is the API server's failure, err done's.
func (p *Pods) awaitOnce(ctx context.Context, name, byName string, done func(pod *corev1.Pod) (bool, error)) (finished bool, err, refused error) {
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
	finished, err, refused = follow(ctx, watching, name, done)
	if ctx.Err() != nil {
		return false, nil, nil
	}
	return finished, err, refused
}

// follow drains one watch into done, until the watch ends or reports a failure, refused.
func follow(ctx context.Context, watching watch.Interface, name string, done func(pod *corev1.Pod) (bool, error)) (finished bool, err, refused error) {
	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err(), nil
		case event, open := <-watching.ResultChan():
			switch {
			case !open:
				return false, nil, nil
			case event.Type == watch.Error:
				return false, nil, apierrors.FromObject(event.Object)
			}
			pod, ok := event.Object.(*corev1.Pod)
			if !ok || pod.Name != name {
				continue
			}
			if event.Type == watch.Deleted {
				pod = nil
			}
			if finished, err := done(pod); finished || err != nil {
				return finished, err, nil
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

// statuses are the pod's containers' in the order they run: the one that fills the home (B178)
// before the sandbox's.
func statuses(pod *corev1.Pod) []corev1.ContainerStatus {
	return slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses)
}

// heldBy quotes the cluster on why the pod does not run.
func heldBy(pod *corev1.Pod) string {
	for _, status := range pod.Status.InitContainerStatuses {
		if status.State.Running != nil {
			return "the image's home is still being copied"
		}
	}
	// the one that is next to run says it: an init container that ended well is behind
	for _, status := range statuses(pod) {
		if ended := status.State.Terminated; ended != nil && ended.ExitCode == 0 {
			continue
		}
		if waiting := status.State.Waiting; waiting != nil && waiting.Reason != "" {
			held := strings.TrimSuffix(waiting.Reason+": "+redacted(waiting.Message), ": ")
			// the node is still making the container: ContainerCreating, and PodInitializing in a pod
			// with an init container
			if waiting.Reason == containerCreating || waiting.Reason == podInitializing {
				held += creatingHint + unmet(pod)
			}
			return held
		}
		break
	}
	return cmp.Or(strings.TrimPrefix(unmet(pod), "; "), "phase "+string(pod.Status.Phase))
}

// The kubelet's waiting reason while it makes a container, and what a start that ends in it says:
// the reason itself is only told by the pod's events, which the agent has no right to.
const (
	containerCreating = "ContainerCreating"
	podInitializing   = "PodInitializing"
	creatingHint      = ": the node has not made the container, the pod's events say why (a node without an uncovered " +
		"mount of /sys and /proc holds every pod with a user namespace of its own here)"
)

// unmet is the first condition of the pod that does not hold, after "; ", or nothing.
func unmet(pod *corev1.Pod) string {
	for _, condition := range pod.Status.Conditions {
		if condition.Status == corev1.ConditionFalse && condition.Reason != "" {
			return "; " + strings.TrimSuffix(condition.Reason+": "+redacted(condition.Message), ": ")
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
	if err := notSeeded(pod); err != nil {
		return err
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Running != nil {
			return nil
		}
		if ended := status.State.Terminated; ended != nil {
			if !slices.Contains(unstartedReasons, ended.Reason) {
				return nil
			}
			return fmt.Errorf("%s: %s%s: %w", ended.Reason, redacted(ended.Message), unmappable(ended.Message), errNotExecuted)
		}
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return fmt.Errorf("%s: %s: %w", cmp.Or(pod.Status.Reason, string(pod.Status.Phase)), redacted(pod.Status.Message), errNotExecuted)
	}
	return nil
}

// unmappable says in plain words what the runtime's message of a failed idmapped mount means for
// whoever set the agent up, "" for any other message.
func unmappable(message string) string {
	if !strings.Contains(message, "MOUNT_ATTR_IDMAP") {
		return ""
	}
	return " (the file system of the agent's claim cannot be mounted into a user namespace, as overlayfs and NFS cannot: " +
		"give the claim a storage class on a file system such as ext4, xfs or btrfs)"
}

// errPullForbidden is a pull the node has no right to.
var errPullForbidden = errors.New("the node is not allowed to pull the image")

// refusedImage recognizes, by the kubelet's message, a pull that retrying will not repair.
func refusedImage(pod *corev1.Pod) error {
	for _, status := range statuses(pod) {
		waiting := status.State.Waiting
		if waiting == nil {
			continue
		}
		message, said := strings.ToLower(waiting.Message), redacted(waiting.Message)
		switch {
		case waiting.Reason == "InvalidImageName":
			return fmt.Errorf("%s: %w", said, model.ErrImageMissing)
		case waiting.Reason != "ErrImagePull" && waiting.Reason != "ImagePullBackOff":
		case strings.Contains(message, "not found"):
			return fmt.Errorf("%s: %w", said, model.ErrImageMissing)
		case strings.Contains(message, "unauthorized"), strings.Contains(message, "authorization failed"), strings.Contains(message, "403 forbidden"):
			return fmt.Errorf("%s: %w", said, errPullForbidden)
		}
	}
	return nil
}
