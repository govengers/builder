package pods

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubetesting "k8s.io/client-go/testing"
)

// grant makes the fake API server allow the verbs in namespace and nothing else.
func (c *cluster) grant(verbs ...string) {
	c.client.PrependReactor("create", "selfsubjectaccessreviews", func(action kubetesting.Action) (bool, runtime.Object, error) {
		review := action.(kubetesting.CreateAction).GetObject().(*authorizationv1.SelfSubjectAccessReview).DeepCopy()
		asked := review.Spec.ResourceAttributes
		review.Status.Allowed = asked.Namespace == namespace && asked.Resource == "pods" && slices.Contains(verbs, asked.Verb)
		return true, review, nil
	})
}

// The start check names every right on pods the service account lacks (B156).
func TestTheAccessCheckNamesEveryMissingRight(t *testing.T) {
	t.Parallel()
	allowed := newCluster(t)
	allowed.grant("create", "delete", "get", "list", "watch", "patch")
	require.NoError(t, allowed.pods.CheckAccess(t.Context()))

	refused := newCluster(t)
	refused.grant("get", "list", "watch")
	require.EqualError(t, refused.pods.CheckAccess(t.Context()),
		"the agent's service account may not create, delete, patch pods in the namespace agents")
}

// A start that ends while the node still makes the container says where the reason is to be found,
// with the condition that does not hold.
func TestAStartStuckInContainerCreatingSaysWhereToLook(t *testing.T) {
	t.Parallel()
	status := waiting("ContainerCreating", "")
	status.Conditions = []corev1.PodCondition{{
		Type: "PodReadyToStartContainers", Status: corev1.ConditionFalse, Reason: "NotReady", Message: "no sandbox",
	}}
	held := heldBy(&corev1.Pod{Status: status})
	require.Contains(t, held, "the pod's events say why")
	require.Contains(t, held, "; NotReady: no sandbox")
}
