package pods

import (
	"context"
	"fmt"
	"strings"

	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// verbs are what the runtime does with pods.
var verbs = []string{"create", "delete", "get", "list", "watch", "patch"}

// CheckAccess asks the API server whether the agent may do with pods what this runtime does, and
// names every right that is missing (B156).
func (p *Pods) CheckAccess(ctx context.Context) error {
	var missing []string
	for _, verb := range verbs {
		var allowed bool
		err := p.call(ctx, callAccess, callTimeout, func(calling context.Context) error {
			review, err := p.options.Client.AuthorizationV1().SelfSubjectAccessReviews().Create(calling, &authorizationv1.SelfSubjectAccessReview{
				Spec: authorizationv1.SelfSubjectAccessReviewSpec{
					ResourceAttributes: &authorizationv1.ResourceAttributes{Namespace: p.options.Namespace, Verb: verb, Resource: "pods"},
				},
			}, metav1.CreateOptions{})
			if err == nil {
				allowed = review.Status.Allowed
			}
			return err
		})
		if err != nil {
			return err
		}
		if !allowed {
			missing = append(missing, verb)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("the agent's service account may not %s pods in the namespace %s", strings.Join(missing, ", "), p.options.Namespace)
	}
	return nil
}
