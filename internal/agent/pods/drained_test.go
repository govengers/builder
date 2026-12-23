package pods

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	kubetesting "k8s.io/client-go/testing"
)

// The agent marks its own pod as draining and as drained, leaves every other annotation, and finds
// the mark again (B153).
func TestSayDrained(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	_, err := fakes.client.CoreV1().Pods(namespace).Create(t.Context(),
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent-0", UID: "1", Annotations: map[string]string{"other": "kept"}}}, metav1.CreateOptions{})
	require.NoError(t, err)

	asked, err := fakes.pods.DrainAsked(t.Context())
	require.NoError(t, err)
	require.False(t, asked)

	require.NoError(t, fakes.pods.SayDrained(t.Context(), false))
	require.Equal(t, map[string]string{"other": "kept", DrainedAnnotation: "false"}, fakes.pod(t, "agent-0").Annotations)
	asked, err = fakes.pods.DrainAsked(t.Context())
	require.NoError(t, err)
	require.True(t, asked, "a drain still under way is asked")

	require.NoError(t, fakes.pods.SayDrained(t.Context(), true))
	require.Equal(t, map[string]string{"other": "kept", DrainedAnnotation: "true"}, fakes.pod(t, "agent-0").Annotations)
	asked, err = fakes.pods.DrainAsked(t.Context())
	require.NoError(t, err)
	require.True(t, asked)
}

// A pod the API server does not have is an error: nobody would see the mark.
func TestSayDrainedWithoutThePod(t *testing.T) {
	t.Parallel()
	require.Error(t, newCluster(t).pods.SayDrained(t.Context(), true))
}

// An agent whose pod was replaced under the same name marks nothing and reads nothing of the new
// one: its patch names its own pod's UID, as the API server holds it to (B153).
func TestAReplacedPodIsNeitherMarkedNorRead(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	_, err := fakes.client.CoreV1().Pods(namespace).Create(t.Context(),
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent-0", UID: "2", Annotations: map[string]string{DrainedAnnotation: "false"}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	var patched string
	fakes.client.PrependReactor("patch", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
		patched = string(action.(kubetesting.PatchAction).GetPatch()) //nolint:forcetypeassert // a patch
		return true, nil, immutableUID()
	})

	require.ErrorIs(t, fakes.pods.SayDrained(t.Context(), true), ErrReplaced)
	require.JSONEq(t, `{"metadata":{"uid":"1","annotations":{"builder.drained":"true"}}}`, patched)
	asked, err := fakes.pods.DrainAsked(t.Context())
	require.ErrorIs(t, err, ErrReplaced)
	require.False(t, asked)
}

// immutableUID is the API server's answer to a merge patch that names another pod's UID.
func immutableUID() error {
	return apierrors.NewInvalid(corev1.SchemeGroupVersion.WithKind("Pod").GroupKind(), "agent-0",
		field.ErrorList{field.Invalid(field.NewPath("metadata", "uid"), "1", "field is immutable")})
}

// A patch of the agent's own pod that is refused for another reason, an admission policy or a
// limit, is no replaced pod: it is tried again (B153).
func TestARefusedMarkOfTheOwnPodIsNoReplacedPod(t *testing.T) {
	t.Parallel()
	for name, refusal := range map[string]error{
		"invalid":  immutableUID(),
		"conflict": apierrors.NewConflict(corev1.Resource("pods"), "agent-0", errors.New("changed meanwhile")),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fakes := newCluster(t)
			_, err := fakes.client.CoreV1().Pods(namespace).Create(t.Context(),
				&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent-0", UID: "1"}}, metav1.CreateOptions{})
			require.NoError(t, err)
			fakes.client.PrependReactor("patch", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
				return true, nil, refusal
			})

			err = fakes.pods.SayDrained(t.Context(), true)

			require.Error(t, err)
			require.NotErrorIs(t, err, ErrReplaced)
		})
	}
}

// A right the account lacks on its own pod is named (B153).
func TestAMissingRightOnTheOwnPodIsNamed(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	fakes.client.PrependReactor("*", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("pods"), "agent-0", errors.New("no right"))
	})

	err := fakes.pods.SayDrained(t.Context(), false)
	require.ErrorIs(t, err, ErrForbidden)
	require.ErrorContains(t, err, "needs patch on pods")
	_, err = fakes.pods.DrainAsked(t.Context())
	require.ErrorIs(t, err, ErrForbidden)
	require.ErrorContains(t, err, "needs get on pods")
}
