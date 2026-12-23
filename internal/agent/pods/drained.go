package pods

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
)

// DrainedAnnotation marks the pod of an agent that is drained and stays (B153).
const DrainedAnnotation = "builder.drained"

// SayDrained puts DrainedAnnotation on the agent's own pod, or takes it off: what `kubectl wait`
// waits for. Without an Owner there is no pod to mark.
func (p *Pods) SayDrained(ctx context.Context, drained bool) error {
	if p.options.Owner == nil {
		return nil
	}
	value := "null" // a merge patch removes the key
	if drained {
		value = `"true"`
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%s}}}`, DrainedAnnotation, value)
	return p.call(ctx, callSayDrained, callTimeout, func(calling context.Context) error {
		return p.patch(calling, p.options.Owner.Name, types.MergePatchType, patch)
	})
}
