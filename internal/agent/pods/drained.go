package pods

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// DrainedAnnotation marks the pod of an agent that drains ("false") or is drained and stays
// ("true"), until the pod goes (B153).
const DrainedAnnotation = "builder.drained"

var (
	// ErrForbidden is the agent's account lacking a right on its own pod.
	ErrForbidden = errors.New("pods: the agent's Role does not allow it on its pod")
	// ErrReplaced is another pod under the name of the agent's own, which is gone.
	ErrReplaced = errors.New("pods: another pod has the name of the agent's")
)

// SayDrained puts DrainedAnnotation on the agent's own pod: "true" is what `kubectl wait` waits
// for. The patch names the pod's UID, so an agent whose pod was replaced marks nothing
// (ErrReplaced). Without an Owner there is no pod to mark.
func (p *Pods) SayDrained(ctx context.Context, drained bool) error {
	if p.options.Owner == nil {
		return nil
	}
	metadata := map[string]any{"annotations": map[string]string{DrainedAnnotation: strconv.FormatBool(drained)}}
	if p.options.Owner.UID != "" {
		metadata["uid"] = p.options.Owner.UID
	}
	patch, err := json.Marshal(map[string]any{"metadata": metadata})
	if err != nil {
		return err
	}
	err = p.call(ctx, callSayDrained, callTimeout, func(calling context.Context) error {
		return p.patch(calling, p.options.Owner.Name, types.MergePatchType, string(patch))
	})
	// A foreign UID is refused as a change of the field (422), and so is what an admission policy or a
	// limit refuses: only the pod itself says whether it was replaced.
	if (apierrors.IsConflict(err) || apierrors.IsInvalid(err)) && p.replaced(ctx) {
		return fmt.Errorf("%w: %w", ErrReplaced, err)
	}
	return ownPodError("patch", err)
}

// replaced says whether the pod under the agent's name is read and is not its own.
func (p *Pods) replaced(ctx context.Context) bool {
	_, err := p.DrainAsked(ctx)
	return errors.Is(err, ErrReplaced)
}

// DrainAsked says whether the agent's own pod has DrainedAnnotation, which a container started
// again in the same pod finds. Without an Owner there is no pod to read.
func (p *Pods) DrainAsked(ctx context.Context) (asked bool, err error) {
	if p.options.Owner == nil {
		return false, nil
	}
	err = p.call(ctx, callDrainRead, callTimeout, func(calling context.Context) error {
		pod, err := p.options.Client.CoreV1().Pods(p.options.Namespace).Get(calling, p.options.Owner.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}
		if p.options.Owner.UID != "" && pod.UID != p.options.Owner.UID {
			return ErrReplaced
		}
		_, asked = pod.Annotations[DrainedAnnotation]
		return nil
	})
	return asked, ownPodError("get", err)
}

// ownPodError names the right that the account lacks where the API refused verb for it.
func ownPodError(verb string, err error) error {
	if apierrors.IsForbidden(err) {
		return fmt.Errorf("%w: it needs %s on pods: %w", ErrForbidden, verb, err)
	}
	return err
}
