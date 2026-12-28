package pods

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"path"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	kubetesting "k8s.io/client-go/testing"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

const namespace = "agents"

// digest is the image every test's sandbox is made of: one that declares no volume.
var digest = digestOf(manifestOf(digestOf(`{"config":{}}`)))

func digestOf(content string) string {
	sum := sha256.Sum256([]byte(content))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func manifestOf(config string) string { return `{"config":{"digest":"` + config + `"}}` }

// shelf is a registry without a network: documents by their digest, under any repository.
type shelf struct {
	mutex     sync.Mutex
	documents map[string]string
}

func (s *shelf) RoundTrip(request *http.Request) (*http.Response, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	content, found := s.documents[path.Base(request.URL.Path)]
	status := http.StatusOK
	if !found {
		status = http.StatusNotFound
	}
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(content)), Request: request}, nil
}

// put keeps a document and answers its digest.
func (s *shelf) put(content string) string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.documents[digestOf(content)] = content
	return digestOf(content)
}

// image puts an image of the configuration and answers its manifest's digest.
func (s *shelf) image(configuration string) string { return s.put(manifestOf(s.put(configuration))) }

// cluster is a fake API server and what the runtime on it needs; watching gets one value per
// watch opened, so a test changes a pod only once it is followed.
type cluster struct {
	client   *fake.Clientset
	pods     *Pods
	images   *shelf
	watching chan struct{}
}

func newCluster(t *testing.T, shape ...func(*Options)) *cluster {
	t.Helper()
	created := &cluster{client: fake.NewClientset(), watching: make(chan struct{}, 64), images: &shelf{documents: map[string]string{}}}
	created.images.image(`{"config":{}}`)
	created.client.PrependWatchReactor("pods", func(action kubetesting.Action) (bool, watch.Interface, error) {
		watcher, err := created.client.Tracker().Watch(action.GetResource(), action.GetNamespace())
		created.watching <- struct{}{}
		return true, watcher, err
	})
	options := &Options{
		Client: created.client, Namespace: namespace, Node: "node-1", Instance: "instance-1",
		Volumes: []AgentVolume{{MountedAt: "/data", Claim: "agent-data"}}, Nameservers: []string{"10.96.0.10"}, Registerer: prometheus.NewRegistry(), MetricsNamespace: "builder",
		HTTP: &http.Client{Transport: created.images}, PullSecret: "pull", PriorityClass: "sandboxes",
		Owner: &metav1.OwnerReference{APIVersion: "v1", Kind: "Pod", Name: "agent-0", UID: "1"},
	}
	for _, change := range shape {
		change(options)
	}
	runtime, err := New(options)
	require.NoError(t, err)
	created.pods = runtime
	return created
}

// spec is a sandbox as the executor asks for it.
func spec() containers.ContainerSpec {
	return containers.ContainerSpec{
		Name: "builder-sandbox-1", Image: digest, Reference: "registry.example.com/team/sandbox:1",
		Labels: map[string]string{containers.AgentLabel: "instance-1", "builder.sandbox": "1"},
		User:   "1000:1000", Entrypoint: []string{"/opt/builder/builder", "runner"}, Env: []string{"HOME=/home/builder", "A=$(HOME)"},
		Mounts: []containers.Mount{
			{Source: "/data/agent/sandboxes/1/workspace", Target: "/workspace"},
			{Source: "/data/agent/bin/builder-1", Target: "/opt/builder/builder", ReadOnly: true},
		},
		Network: "builder-sandbox-1", CPUs: 8, Memory: 16 << 30, Processes: 512, Tmpfs: 1 << 30,
	}
}

// create makes the sandbox's pod.
func (c *cluster) create(t *testing.T) string {
	t.Helper()
	id, err := c.pods.CreateContainer(t.Context(), spec())
	require.NoError(t, err)
	return id
}

func (c *cluster) pod(t *testing.T, name string) *corev1.Pod {
	t.Helper()
	pod, err := c.client.CoreV1().Pods(namespace).Get(t.Context(), name, metav1.GetOptions{})
	require.NoError(t, err)
	return pod
}

// watched blocks until a list is followed by a watch, so what the test reports next is an event.
func (c *cluster) watched(t *testing.T) {
	t.Helper()
	select {
	case <-c.watching:
	case <-time.After(10 * time.Second):
		t.Fatal("no watch within 10 s")
	}
}

// bind puts the pod on a node, as the scheduler would.
func (c *cluster) bind(t *testing.T, name string) {
	t.Helper()
	pod := c.pod(t, name)
	pod.Spec.NodeName = "node-1"
	_, err := c.client.CoreV1().Pods(namespace).Update(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

// report sets the pod's status as its kubelet would. Only a pod on a node has container states.
func (c *cluster) report(t *testing.T, name string, status corev1.PodStatus) {
	t.Helper()
	if len(status.ContainerStatuses) > 0 && c.pod(t, name).Spec.NodeName == "" {
		c.bind(t, name)
	}
	pod := c.pod(t, name)
	pod.Status = status
	_, err := c.client.CoreV1().Pods(namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func running() corev1.PodStatus {
	return corev1.PodStatus{
		Phase: corev1.PodRunning, StartTime: new(metav1.Now()),
		ContainerStatuses: []corev1.ContainerStatus{{Name: sandboxContainer, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
	}
}

func ended(reason string) corev1.PodStatus {
	return corev1.PodStatus{
		Phase: corev1.PodFailed, StartTime: new(metav1.Now()),
		ContainerStatuses: []corev1.ContainerStatus{{Name: sandboxContainer, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{Reason: reason, FinishedAt: metav1.Now()},
		}}},
	}
}

func waiting(reason, message string) corev1.PodStatus {
	return corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{
		Name: sandboxContainer, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message}},
	}}}
}

// later runs call beside the test and answers its error.
func later(call func() error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- call() }()
	return result
}

func answered(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("no answer within 10 s")
		return nil
	}
}

// expiring is a context whose deadline passes when the test says so: a bound that ends a wait
// only once the wait has heard what it should, however slow the machine is.
type expiring struct {
	context.Context //nolint:containedctx // it is one
	passed          chan struct{}
}

func (e expiring) Done() <-chan struct{} { return e.passed }

func (e expiring) Err() error {
	select {
	case <-e.passed:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// startUntilHeard starts the pod, which already says what holds it, and passes the start's deadline
// once the start has looked at it: it watches only after it judged what it listed.
func (c *cluster) startUntilHeard(t *testing.T, name string) error {
	t.Helper()
	starting := expiring{Context: context.WithoutCancel(t.Context()), passed: make(chan struct{})}
	started := later(func() error { return c.pods.StartContainer(starting, name) })
	c.watched(t)
	close(starting.passed)
	return answered(t, started)
}

// A sandbox's pod is gated, on the agent's node, as the restricted level asks, with B90's bounds
// and its mounts as subPaths of the agent's claim.
func TestASandboxIsAPodOnTheAgentsNode(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	require.Equal(t, "builder-sandbox-1", id)
	pod := fakes.pod(t, id)
	require.Equal(t, []corev1.PodSchedulingGate{{Name: startGate}}, pod.Spec.SchedulingGates)
	require.Equal(t, []string{"node-1"}, pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchFields[0].Values)
	require.Equal(t, corev1.RestartPolicyNever, pod.Spec.RestartPolicy)
	require.False(t, *pod.Spec.AutomountServiceAccountToken)
	require.False(t, *pod.Spec.HostUsers)
	require.False(t, *pod.Spec.EnableServiceLinks)
	require.True(t, *pod.Spec.SecurityContext.RunAsNonRoot)
	require.Equal(t, int64(1000), *pod.Spec.SecurityContext.RunAsUser)
	require.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, pod.Spec.SecurityContext.SeccompProfile.Type)
	require.Equal(t, "sandboxes", pod.Spec.PriorityClassName)
	require.Equal(t, "pull", pod.Spec.ImagePullSecrets[0].Name)
	require.Equal(t, "agent-0", pod.OwnerReferences[0].Name)
	require.Equal(t, "builder-sandbox-1", pod.Labels[networkLabel])
	require.Equal(t, "instance-1", pod.Labels[containers.AgentLabel])

	container := pod.Spec.Containers[0]
	require.Equal(t, "registry.example.com/team/sandbox@"+digest, container.Image)
	require.Equal(t, []string{"/opt/builder/builder", "runner"}, container.Command)
	require.Equal(t, "$$(HOME)", container.Env[1].Value, "a value is not expanded")
	require.Equal(t, "/workspace", container.WorkingDir, "never the image's own")
	require.False(t, *container.SecurityContext.AllowPrivilegeEscalation)
	require.Equal(t, []corev1.Capability{"ALL"}, container.SecurityContext.Capabilities.Drop)
	require.Equal(t, "100m", container.Resources.Requests.Cpu().String())
	require.Equal(t, "8", container.Resources.Limits.Cpu().String())
	require.Equal(t, "16Gi", container.Resources.Requests.Memory().String())
	require.Equal(t, "16Gi", container.Resources.Limits.Memory().String())

	require.Len(t, pod.Spec.Volumes, 2)
	require.Equal(t, "agent-data", pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName)
	require.Equal(t, corev1.StorageMediumMemory, pod.Spec.Volumes[1].EmptyDir.Medium)
	require.Equal(t, []corev1.VolumeMount{
		{Name: "claim-0", MountPath: "/workspace", SubPath: "agent/sandboxes/1/workspace"},
		{Name: "claim-0", MountPath: "/opt/builder/builder", SubPath: "agent/bin/builder-1", ReadOnly: true},
		{Name: "tmp", MountPath: "/tmp"},
	}, container.VolumeMounts)
}

// What a pod cannot be made of is refused before the cluster hears of it.
func TestASandboxAPodCannotBeIsRefused(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		change func(*containers.ContainerSpec)
		says   string
	}{
		"a reference without a registry": {func(s *containers.ContainerSpec) { s.Reference = "sandbox:1" }, "does not name its registry"},
		"a reference instead of an id":   {func(s *containers.ContainerSpec) { s.Image = "sandbox:1" }, "not an image's digest"},
		"root":                           {func(s *containers.ContainerSpec) { s.User = "0:0" }, "other than root's"},
		"a mount outside the volumes":    {func(s *containers.ContainerSpec) { s.Mounts[0].Source = "/etc" }, "on none of the agent's volumes"},
		"the volume's root":              {func(s *containers.ContainerSpec) { s.Mounts[0].Source = "/data" }, "on none of the agent's volumes"},
		"a path out of the volume":       {func(s *containers.ContainerSpec) { s.Mounts[0].Source = "/data/../etc" }, "on none of the agent's volumes"},
	} {
		fakes := newCluster(t)
		wanted := spec()
		test.change(&wanted)
		_, err := fakes.pods.CreateContainer(t.Context(), wanted)
		require.ErrorContains(t, err, test.says, name)
		require.Empty(t, fakes.client.Actions(), name)
	}
}

// A start opens the gate and returns once the process runs.
func TestAStartReturnsOnceTheProcessRuns(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
	fakes.watched(t)
	require.Empty(t, fakes.pod(t, id).Spec.SchedulingGates)
	fakes.report(t, id, waiting("ContainerCreating", ""))
	fakes.report(t, id, running())
	require.NoError(t, answered(t, started))
}

// An image the node does not find or is refused ends the start at once; a pod that stays put ends
// it at the bound, saying what held it.
func TestAStartThatCannotSucceedSaysWhy(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		message string
		is      error
	}{
		{"manifest unknown: not found", model.ErrImageMissing},
		{"failed to authorize: 401 Unauthorized", errPullForbidden},
	} {
		fakes := newCluster(t)
		id := fakes.create(t)
		started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
		fakes.watched(t)
		fakes.report(t, id, waiting("ErrImagePull", test.message))
		require.ErrorIs(t, answered(t, started), test.is)
	}

	fakes := newCluster(t)
	id := fakes.create(t)
	fakes.report(t, id, corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: "0/3 nodes have room",
	}}})
	err := fakes.startUntilHeard(t, id)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "Unschedulable: 0/3 nodes have room")
}

// A kill of a running pod gives it a passed deadline and returns once its process ended, the
// status readable; a kill for memory is read there.
func TestAKillEndsThePodAndKeepsItsStatus(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	fakes.report(t, id, running())
	killed := later(func() error { return fakes.pods.KillContainer(t.Context(), id) })
	fakes.watched(t)
	require.Equal(t, int64(1), *fakes.pod(t, id).Spec.ActiveDeadlineSeconds)
	state, err := fakes.pods.InspectContainer(t.Context(), id)
	require.NoError(t, err)
	require.True(t, state.Running)
	fakes.report(t, id, ended("OOMKilled"))
	require.NoError(t, answered(t, killed))
	state, err = fakes.pods.InspectContainer(t.Context(), id)
	require.NoError(t, err)
	require.False(t, state.Running)
	require.True(t, state.OOMKilled)
	require.False(t, state.FinishedAt.IsZero())
	require.NoError(t, fakes.pods.KillContainer(t.Context(), id), "one that ended is killed")
}

// A pod no kubelet has gets no deadline it could pass: it is deleted. A removal of what is gone is
// done, and an inspection of it says it is not there.
func TestAPodThatNeverStartedIsDeleted(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	state, err := fakes.pods.InspectContainer(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, containers.ContainerState{}, state, "neither running nor ended")
	require.NoError(t, fakes.pods.KillContainer(t.Context(), id))
	_, err = fakes.pods.InspectContainer(t.Context(), id)
	require.ErrorIs(t, err, containers.ErrNotFound)
	require.NoError(t, fakes.pods.KillContainer(t.Context(), id))
	require.NoError(t, fakes.pods.RemoveContainer(t.Context(), id))
}

// The listing holds the instance's own pods only, and a removal takes one away.
func TestTheAgentListsAndRemovesItsOwnPods(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	_, err := fakes.client.CoreV1().Pods(namespace).Create(t.Context(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "another", Labels: map[string]string{containers.AgentLabel: "instance-2"},
	}}, metav1.CreateOptions{})
	require.NoError(t, err)
	listed, err := fakes.pods.ListOwnContainers(t.Context())
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, id, listed[0].ID)
	require.Equal(t, "1", listed[0].Labels["builder.sandbox"])
	require.NoError(t, fakes.pods.RemoveContainer(t.Context(), id))
	listed, err = fakes.pods.ListOwnContainers(t.Context())
	require.NoError(t, err)
	require.Empty(t, listed)
	require.NoError(t, fakes.pods.Ping(t.Context()))
}

// The watch tells a gap once it follows, a kill for memory before its pod's end, and a deletion as
// an end.
func TestTheWatchTellsEndsAndKillsForMemory(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	events := make(chan containers.Event, 16)
	ctx, cancel := context.WithCancel(t.Context())
	watched := later(func() error { return fakes.pods.Watch(ctx, func(event containers.Event) { events <- event }) })
	require.Equal(t, containers.Event{Kind: containers.ActivityMissed}, <-events)
	fakes.report(t, id, running())
	fakes.report(t, id, ended("OOMKilled"))
	require.Equal(t, containers.Event{Kind: containers.MemoryKill, Container: id}, <-events)
	require.Equal(t, containers.Event{Kind: containers.ContainerExited, Container: id}, <-events)
	require.NoError(t, fakes.client.CoreV1().Pods(namespace).Delete(t.Context(), id, metav1.DeleteOptions{}))
	require.Equal(t, containers.Event{Kind: containers.MemoryKill, Container: id}, <-events)
	require.Equal(t, containers.Event{Kind: containers.ContainerExited, Container: id}, <-events)
	cancel()
	require.ErrorIs(t, answered(t, watched), context.Canceled)
}

// A first process that cannot be executed is a refused start, never a sandbox that ran and ended.
func TestAStartWhoseProcessCannotBeExecutedIsRefused(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
	fakes.watched(t)
	fakes.report(t, id, ended("StartError"))
	require.ErrorIs(t, answered(t, started), errNotExecuted)
}

// A pod that was evicted, or passed its deadline before its container ran, has no state of that
// container: it has ended, and nothing says that anything ran.
func TestAPodThatEndedWithoutAContainerStateHasEnded(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"Evicted", "DeadlineExceeded"} {
		fakes := newCluster(t)
		id := fakes.create(t)
		fakes.report(t, id, corev1.PodStatus{Phase: corev1.PodFailed, Reason: reason})
		require.ErrorContains(t, fakes.pods.StartContainer(t.Context(), id), reason+": ", "a start of it is refused")
		state, err := fakes.pods.InspectContainer(t.Context(), id)
		require.NoError(t, err, reason)
		require.False(t, state.Running, reason)
		require.False(t, state.FinishedAt.IsZero(), reason)
		require.False(t, state.OOMKilled, reason)
	}
}

// A pod the kubelet turned away, or whose end nobody saw, never counts as started, and the error
// quotes the cluster.
func TestAPodThatRanNothingRefusesItsStart(t *testing.T) {
	t.Parallel()
	for reason, status := range map[string]corev1.PodStatus{
		"OutOfcpu: no processors left": {Phase: corev1.PodFailed, Reason: "OutOfcpu", Message: "no processors left"},
		"ContainerStatusUnknown":       ended("ContainerStatusUnknown"),
		"ContainerCannotRun":           ended("ContainerCannotRun"),
	} {
		fakes := newCluster(t)
		id := fakes.create(t)
		started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
		fakes.watched(t)
		fakes.report(t, id, status)
		err := answered(t, started)
		require.ErrorIs(t, err, errNotExecuted)
		require.ErrorContains(t, err, reason)
	}
}

// A removal asks for a grace of 1 s, never 0, and does not answer while the object is there: the
// processes may still be.
func TestARemovalWaitsUntilThePodIsGone(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	grace := make(chan int64, 1)
	fakes.client.PrependReactor("delete", "pods", func(action kubetesting.Action) (bool, runtime.Object, error) {
		options := action.(kubetesting.DeleteActionImpl).DeleteOptions //nolint:forcetypeassert // a delete
		grace <- *options.GracePeriodSeconds
		return true, nil, nil // accepted, the object stays
	})
	removed := later(func() error { return fakes.pods.RemoveContainer(t.Context(), id) })
	fakes.watched(t)
	require.Equal(t, int64(1), <-grace)
	select {
	case err := <-removed:
		t.Fatalf("the removal answered while the pod was there: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	require.NoError(t, fakes.client.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), namespace, id))
	require.NoError(t, answered(t, removed))
}

// A pod a node has but has not yet reported on gets the deadline, not a deletion.
func TestAKillOfABoundPodWithoutAStartTimeKeepsThePod(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	fakes.bind(t, id)
	killed := later(func() error { return fakes.pods.KillContainer(t.Context(), id) })
	fakes.watched(t)
	require.Equal(t, int64(1), *fakes.pod(t, id).Spec.ActiveDeadlineSeconds)
	fakes.report(t, id, ended("Error"))
	require.NoError(t, answered(t, killed))
}

// A list or a watch the API server fails is tried again while a start waits.
func TestAFailedListOrWatchDoesNotEndAStart(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id := fakes.create(t)
	var failures atomic.Int32
	fakes.client.PrependReactor("list", "pods", func(kubetesting.Action) (bool, runtime.Object, error) {
		if failures.Add(1) <= 2 {
			return true, nil, apierrors.NewTooManyRequests("later", 1)
		}
		return false, nil, nil
	})
	started := later(func() error { return fakes.pods.StartContainer(t.Context(), id) })
	fakes.watched(t)
	fakes.report(t, id, running())
	require.NoError(t, answered(t, started))
}

// Of volumes mounted inside one another the innermost holds a path.
func TestTheInnermostVolumeHoldsAPath(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	fakes.pods.options.Volumes = []AgentVolume{{MountedAt: "/data", Claim: "data"}, {MountedAt: "/data/cache", Claim: "cache"}}
	claim, inside, err := fakes.pods.onVolume("/data/cache/p/go-mod")
	require.NoError(t, err)
	require.Equal(t, "cache", claim)
	require.Equal(t, "p/go-mod", inside)
}

// A label Kubernetes does not take stays off the pod's labels and comes back whole all the same;
// an instance that is no label value is refused, since every selection goes by it.
func TestLabelsComeBackWordForWord(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	wanted := spec()
	wanted.Labels["builder.note"] = strings.Repeat("x", 64)
	id, err := fakes.pods.CreateContainer(t.Context(), wanted)
	require.NoError(t, err)
	require.NotContains(t, fakes.pod(t, id).Labels, "builder.note")
	listed, err := fakes.pods.ListOwnContainers(t.Context())
	require.NoError(t, err)
	require.Equal(t, wanted.Labels, listed[0].Labels)

	options := fakes.pods.options
	options.Instance, options.Registerer = "no label value", prometheus.NewRegistry()
	_, err = New(&options)
	require.ErrorContains(t, err, "no label value")
}

// An image must not lay a volume over the kernel's file systems or over what the sandbox mounts;
// an index is read for the node's platform.
func TestAnImagesVolumeCoversNothingTheSandboxNeeds(t *testing.T) {
	t.Parallel()
	for volume, refused := range map[string]bool{
		"/sys/fs/cgroup": true, "/sys": true, "/proc/x": true, "/dev/shm": true, "/": true,
		"/workspace": true, "/workspace/sub": true, "/opt": true, "/input/x": false, "/tmp": true,
		"/var/lib/data": false, "/workspaces": false, "/system": false,
	} {
		fakes := newCluster(t)
		wanted := spec()
		of := fakes.images.image(`{"config":{"Volumes":{"` + volume + `":{}}}}`)
		wanted.Image = fakes.images.put(`{"manifests":[{"digest":"` + of + `","platform":{"os":"linux","architecture":"` + goruntime.GOARCH + `"}}]}`)
		_, err := fakes.pods.CreateContainer(t.Context(), wanted)
		if refused {
			require.ErrorIs(t, err, containers.ErrVolumeInTheWay, volume)
			require.ErrorContains(t, err, volume)
			require.Empty(t, fakes.client.Actions(), volume)
			continue
		}
		require.NoError(t, err, volume)
	}
}

// A document that is not the digest asked for is refused: nobody else's word on the volumes.
func TestADocumentOfAnotherDigestIsRefused(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	fakes.images.documents[digest] = manifestOf(digestOf("another"))
	_, err := fakes.pods.CreateContainer(t.Context(), spec())
	require.ErrorContains(t, err, "is not "+digest)
}

// A sandbox asks the cluster's DNS alone and every name as it is: with the node's search domains
// behind it, a wildcard among them would answer for a public name (B151).
func TestASandboxAsksEveryNameAsItIs(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	spec := fakes.pod(t, fakes.create(t)).Spec
	require.Equal(t, corev1.DNSNone, spec.DNSPolicy)
	require.Equal(t, &corev1.PodDNSConfig{
		Nameservers: []string{"10.96.0.10"},
		Options:     []corev1.PodDNSConfigOption{{Name: "ndots", Value: new("1")}},
	}, spec.DNSConfig)
}

// The request an agent sets is what its sandboxes' pods ask for, to the whole millicore; the limit
// stays the sandbox's.
func TestTheSandboxPodRequestsTheOptionsProcessors(t *testing.T) {
	t.Parallel()
	for set, requested := range map[float64]string{1: "1", 1.001: "1001m", 2.5: "2500m"} {
		cluster := newCluster(t, func(options *Options) { options.CPURequest = set })

		resources := cluster.pod(t, cluster.create(t)).Spec.Containers[0].Resources

		require.Equal(t, requested, resources.Requests.Cpu().String())
		require.Equal(t, "8", resources.Limits.Cpu().String())
	}
}
