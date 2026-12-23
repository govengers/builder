package pods

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	goruntime "runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	kubetesting "k8s.io/client-go/testing"
)

type roundTrip func(request *http.Request) (*http.Response, error)

func (r roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return r(request) }

// A challenge cannot send the login to another host than the registry's; Docker Hub's token
// server is the one exception, and only for Docker Hub.
func TestATokenIsAskedOfTheRegistrysHostAlone(t *testing.T) {
	t.Parallel()
	asked := make(chan string, 8)
	elsewhere := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked <- "elsewhere" }))
	t.Cleanup(elsewhere.Close)
	server, host := registry(t, elsewhere.URL+"/token")
	_, err := lookup(t, server, map[string]Login{host: {Username: "puller", Password: "example"}}).Digest(t.Context(), host+"/team/sandbox:1")
	require.ErrorContains(t, err, strings.TrimPrefix(elsewhere.URL, "https://"))
	require.Empty(t, asked, "no request reached the other host")

	hub := lookup(t, server, map[string]Login{"docker.io": {Username: "puller", Password: "example"}})
	hub.options.HTTP = &http.Client{Transport: roundTrip(func(request *http.Request) (*http.Response, error) {
		response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"token":"granted"}`)), Request: request}
		switch {
		case request.URL.Host == "auth.docker.io":
			user, _, _ := request.BasicAuth()
			asked <- user
		case request.Header.Get("Authorization") == "":
			response.StatusCode = http.StatusUnauthorized
			response.Header.Set("Www-Authenticate", `Bearer realm="https://auth.docker.io/token"`)
		default:
			response.Header.Set("Docker-Content-Digest", digest)
		}
		return response, nil
	})}
	_, err = hub.Digest(t.Context(), "docker.io/library/alpine:3")
	require.NoError(t, err)
	require.Equal(t, "puller", <-asked)
}

// A redirect's signed address never shows in an error, which a run's summary quotes.
func TestAnErrorTellsNoSecretOfAnAddress(t *testing.T) {
	t.Parallel()
	gone := httptest.NewTLSServer(http.NotFoundHandler())
	target := "https://user:hidden@" + strings.TrimPrefix(gone.URL, "https://") + "/blob?X-Signature=hidden"
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, target, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	gone.Close()
	_, err := lookup(t, server, nil).Digest(t.Context(), strings.TrimPrefix(server.URL, "https://")+"/team/sandbox:1")
	require.ErrorContains(t, err, "/blob")
	require.NotContains(t, err.Error(), "hidden")
	require.NotContains(t, err.Error(), "X-Signature")
}

// The pod runs the one manifest of the agent's platform whose volumes were read; an index that
// leaves the node a choice is refused.
func TestThePodIsPinnedToTheImageThatWasChecked(t *testing.T) {
	t.Parallel()
	platform := func(digest string) string {
		return `{"digest":"` + digest + `","platform":{"os":"linux","architecture":"` + goruntime.GOARCH + `"}}`
	}
	fakes := newCluster(t)
	own := fakes.images.image(`{"config":{}}`)
	other := fakes.images.image(`{"config":{"Volumes":{"/workspace":{}}}}`)

	wanted := spec()
	wanted.Image = fakes.images.put(`{"manifests":[` + platform(own) + `]}`)
	id, err := fakes.pods.CreateContainer(t.Context(), wanted)
	require.NoError(t, err)
	require.Equal(t, "registry.example.com/team/sandbox@"+own, fakes.pod(t, id).Spec.Containers[0].Image)

	wanted.Name, wanted.Image = "builder-sandbox-2", fakes.images.put(`{"manifests":[`+platform(own)+`,`+platform(other)+`]}`)
	_, err = fakes.pods.CreateContainer(t.Context(), wanted)
	require.ErrorContains(t, err, "several images for linux/")

	wanted.Image = fakes.images.put(`{"config":{"digest":"` + own + `"},"manifests":[` + platform(other) + `]}`)
	_, err = fakes.pods.CreateContainer(t.Context(), wanted)
	require.ErrorContains(t, err, "both as one image and as an index")

	nested := fakes.images.put(`{"config":{"digest":"` + own + `"},"manifests":[` + platform(other) + `]}`)
	wanted.Image = fakes.images.put(`{"manifests":[` + platform(nested) + `]}`)
	_, err = fakes.pods.CreateContainer(t.Context(), wanted)
	require.ErrorContains(t, err, "the index names an index")
}

// What the kubelet says of a pull, a blob's signed address among it, is told without the secrets.
func TestAPodsMessageTellsNoSecretOfAnAddress(t *testing.T) {
	t.Parallel()
	const said = `failed to copy: Get "https://user:hidden@store.example.com/blob?X-Signature=hidden": `
	for _, test := range []struct {
		status corev1.PodStatus
		stays  bool // nothing but the start's deadline ends the wait
	}{
		{status: waiting("ErrImagePull", said+"403 Forbidden")},
		{status: waiting("ErrImagePull", said+"not found")},
		{status: waiting("ImagePullBackOff", said+"timeout"), stays: true},
		{status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted", Message: said}},
		{status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: said,
		}}}, stays: true},
	} {
		fakes := newCluster(t)
		id := fakes.create(t)
		var err error
		if test.stays {
			fakes.report(t, id, test.status)
			err = fakes.startUntilHeard(t, id)
		} else {
			started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
			fakes.watched(t)
			fakes.report(t, id, test.status)
			err = answered(t, started)
		}
		require.ErrorContains(t, err, "store.example.com/blob")
		require.NotContains(t, err.Error(), "hidden")
		require.NotContains(t, err.Error(), "X-Signature")
	}
}

// A watch that reports a failure another try cannot change ends the wait.
func TestARefusedWatchEndsAStartAtOnce(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	var watches atomic.Int32
	fakes.client.PrependWatchReactor("pods", func(kubetesting.Action) (bool, watch.Interface, error) {
		watches.Add(1)
		watching := watch.NewFakeWithChanSize(1, false)
		watching.Error(&apierrors.NewBadRequest("never").ErrStatus)
		return true, watching, nil
	})
	require.ErrorContains(t, answered(t, later(func() error { return fakes.pods.StartContainer(t.Context(), id) })), "never")
	require.Equal(t, int32(1), watches.Load())
}

// The delay the API server asks for is waited out before the next list.
func TestTheServersSuggestedDelayIsHonoured(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	fakes.pods.startBound = 5 * time.Second // under the server's 10 s, wide enough for a loaded machine to list once
	id := fakes.create(t)
	var lists atomic.Int32
	fakes.client.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return true, nil, apierrors.NewTooManyRequests("later", 10)
	})
	require.ErrorIs(t, answered(t, later(func() error { return fakes.pods.StartContainer(t.Context(), id) })), context.DeadlineExceeded)
	require.Equal(t, int32(1), lists.Load())
}

// A pod the scheduler bound between the kill's look and its deletion has a node: it is not
// deleted, and gets the deadline.
func TestAKillLooksAgainAtAPodBoundMeanwhile(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	var deletions atomic.Int32
	fakes.client.PrependReactor("delete", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
		options := action.(kubetesting.DeleteActionImpl).DeleteOptions //nolint:forcetypeassert // a delete
		if options.Preconditions == nil || options.Preconditions.ResourceVersion == nil {
			return true, nil, apierrors.NewBadRequest("a deletion of a pod as it was seen")
		}
		deletions.Add(1)
		pod, err := fakes.client.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), namespace, id)
		if err != nil {
			return true, nil, err
		}
		bound := pod.(*corev1.Pod).DeepCopy() //nolint:forcetypeassert // a pod
		bound.Spec.NodeName = "node-1"
		if err := fakes.client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), bound, namespace); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(corev1.Resource("pods"), id, nil)
	})
	killed := later(func() error { return fakes.pods.KillContainer(t.Context(), id) })
	fakes.watched(t)
	require.Equal(t, int64(1), *fakes.pod(t, id).Spec.ActiveDeadlineSeconds)
	fakes.report(t, id, ended("Error"))
	require.NoError(t, answered(t, killed))
	require.Equal(t, int32(1), deletions.Load())
}

// A refusal that another try cannot change ends the wait at once.
func TestARefusedListEndsAStartAtOnce(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	var lists atomic.Int32
	fakes.client.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
		lists.Add(1)
		return true, nil, apierrors.NewBadRequest("never")
	})
	require.ErrorContains(t, answered(t, later(func() error { return fakes.pods.StartContainer(t.Context(), id) })), "never")
	require.Equal(t, int32(1), lists.Load())
}

// A network the cluster's policies could not select is refused, and so is a volume's own root,
// also that of a volume mounted inside another.
func TestASandboxTheClusterCannotShapeIsRefused(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	wanted := spec()
	wanted.Network = strings.Repeat("n", 64)
	_, err := fakes.pods.CreateContainer(t.Context(), wanted)
	require.ErrorContains(t, err, "no label value")
	require.Empty(t, fakes.client.Actions())

	fakes.pods.options.Volumes = []AgentVolume{{MountedAt: "/data", Claim: "data"}, {MountedAt: "/data/cache", Claim: "cache"}}
	_, _, err = fakes.pods.onVolume("/data/cache")
	require.ErrorIs(t, err, errNotOnAVolume)
}

// A claim on a file system that cannot be idmapped is named as the cause, beside the runtime's
// words; no other failed start gets that sentence.
func TestAClaimThatCannotBeIdmappedIsNamed(t *testing.T) {
	t.Parallel()
	require.Contains(t, unmappable("failed to fulfil mount request: failed to set MOUNT_ATTR_IDMAP on /var/lib/kubelet/pods/1: invalid argument"),
		"give the claim a storage class")
	require.Empty(t, unmappable("exec: no such file or directory"))
}
