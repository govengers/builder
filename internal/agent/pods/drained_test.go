package pods

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The agent marks its own pod as drained and takes the mark off again, and leaves every other
// annotation (B153).
func TestSayDrained(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	_, err := fakes.client.CoreV1().Pods(namespace).Create(t.Context(),
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent-0", Annotations: map[string]string{"other": "kept"}}}, metav1.CreateOptions{})
	require.NoError(t, err)

	require.NoError(t, fakes.pods.SayDrained(t.Context(), true))
	require.Equal(t, map[string]string{"other": "kept", DrainedAnnotation: "true"}, fakes.pod(t, "agent-0").Annotations)

	require.NoError(t, fakes.pods.SayDrained(t.Context(), false))
	require.Equal(t, map[string]string{"other": "kept"}, fakes.pod(t, "agent-0").Annotations)
}

// A pod the API server does not have is an error: nobody would see the mark.
func TestSayDrainedWithoutThePod(t *testing.T) {
	t.Parallel()
	require.Error(t, newCluster(t).pods.SayDrained(t.Context(), true))
}
