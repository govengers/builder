package pods

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/govengers/builder/internal/agent/containers"
)

// Watch follows the pods of the agent's instance. The API server closes a watch every few
// minutes; containers.KeepOpen opens the next one, and each opening reports ActivityMissed.
func (p *Pods) Watch(ctx context.Context, tell func(containers.Event)) error {
	return containers.KeepOpen(ctx, p.metrics, func(ctx context.Context) time.Time { return p.stream(ctx, tell) })
}

// stream runs one watch to its end and returns the time it was established, zero if it never was.
func (p *Pods) stream(ctx context.Context, tell func(containers.Event)) time.Time {
	began := time.Now()
	// Only the opening is bounded: the watch itself lasts as long as ctx.
	streaming, cancel := context.WithCancel(ctx)
	defer cancel()
	opening := time.AfterFunc(callTimeout, cancel)
	defer opening.Stop()
	var watching watch.Interface
	listed, err := p.pods.List(streaming, metav1.ListOptions{LabelSelector: p.ownSelector()})
	if err == nil {
		watching, err = p.pods.Watch(streaming, metav1.ListOptions{LabelSelector: p.ownSelector(), ResourceVersion: listed.ResourceVersion})
	}
	opening.Stop()
	p.metrics.Observe(callEvents, began, err)
	if err != nil {
		return time.Time{}
	}
	defer watching.Stop()
	openedAt := time.Now()
	tell(containers.Event{Kind: containers.ActivityMissed})
	for {
		select {
		case <-streaming.Done():
			return openedAt
		case event, open := <-watching.ResultChan():
			if !open || event.Type == watch.Error {
				return openedAt
			}
			if pod, ok := event.Object.(*corev1.Pod); ok && pod.Labels[containers.AgentLabel] == p.options.Instance {
				p.say(pod, event.Type == watch.Deleted, tell)
			}
		}
	}
}

// say reports one pod event. The memory kill goes first, so the execution knows of it when it
// learns of the exit (B88). Later events of a finished pod repeat both, which is harmless.
func (p *Pods) say(pod *corev1.Pod, deleted bool, tell func(containers.Event)) {
	state := stateOf(pod)
	if state.OOMKilled {
		tell(containers.Event{Kind: containers.MemoryKill, Container: pod.Name})
	}
	if deleted || !state.FinishedAt.IsZero() {
		tell(containers.Event{Kind: containers.ContainerExited, Container: pod.Name})
	}
}
