package pods

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	goruntime "runtime"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/govengers/builder/internal/model"
)

// A start lifts this package's gate alone: another controller's keeps holding the pod.
func TestAStartKeepsAnotherControllersGate(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	pod := fakes.pod(t, id)
	pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: "example.com/quota"})
	_, err := fakes.client.CoreV1().Pods(namespace).Update(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)

	started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
	fakes.watched(t)
	require.Equal(t, []corev1.PodSchedulingGate{{Name: "example.com/quota"}}, fakes.pod(t, id).Spec.SchedulingGates)
	fakes.report(t, id, running())
	require.NoError(t, answered(t, started))
}

// A single image of another platform is refused before a pod is made of it.
func TestASingleImageOfAnotherPlatformIsRefused(t *testing.T) {
	t.Parallel()
	for configuration, refused := range map[string]bool{
		`{"os":"linux","architecture":"` + goruntime.GOARCH + `","config":{}}`:   false,
		`{"os":"windows","architecture":"` + goruntime.GOARCH + `","config":{}}`: true,
		`{"os":"linux","architecture":"s390x","config":{}}`:                      true,
	} {
		fakes := newCluster(t)
		wanted := spec()
		wanted.Image = fakes.images.image(configuration)
		_, err := fakes.pods.CreateContainer(t.Context(), wanted)
		if refused {
			require.ErrorIs(t, err, model.ErrImageMissing, configuration)
			require.Empty(t, fakes.client.Actions(), configuration)
			continue
		}
		require.NoError(t, err, configuration)
	}
}

type failing struct{ err error }

func (f failing) RoundTrip(*http.Request) (*http.Response, error) { return nil, f.err }

// A failed request says nothing of its address's secrets, unwrapped or not, and is still matched.
func TestAFailedRequestHandsOutNoAddress(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	fakes.pods.options.HTTP = &http.Client{Transport: failing{context.DeadlineExceeded}}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://registry.example.com/blob?signature=secret", http.NoBody)
	require.NoError(t, err)

	_, err = fakes.pods.do(request) //nolint:bodyclose // there is no response

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, err.Error(), "secret")
	var address *url.Error
	require.False(t, errors.As(err, &address), "the wrapped error carries the whole address")
}
