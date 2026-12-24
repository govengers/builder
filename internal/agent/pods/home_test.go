package pods

import (
	"fmt"
	"testing"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/homecopy"
)

func homed() containers.ContainerSpec {
	wanted := spec()
	wanted.Home = containers.Mount{Source: "/data/agent/sandboxes/1/home", Target: "/home/builder"}
	return wanted
}

// The home is the claim's, filled by an init container of the sandbox's own image, security and
// resources before the sandbox runs (B178).
func TestASandboxsHomeIsFilledFromItsImageOnTheClaim(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id, err := fakes.pods.CreateContainer(t.Context(), homed())
	require.NoError(t, err)
	pod := fakes.pod(t, id)

	require.Len(t, pod.Spec.InitContainers, 1)
	seed, sandbox := pod.Spec.InitContainers[0], pod.Spec.Containers[0]
	assert.Equal(t, []string{"/opt/builder/builder", "seed-home", "/home/builder", seedPath}, seed.Command)
	assert.Equal(t, []corev1.VolumeMount{
		{Name: "claim-0", MountPath: "/opt/builder/builder", SubPath: "agent/bin/builder-1", ReadOnly: true},
		{Name: "claim-0", MountPath: seedPath, SubPath: "agent/sandboxes/1/home"},
	}, seed.VolumeMounts)
	assert.Contains(t, sandbox.VolumeMounts, corev1.VolumeMount{Name: "claim-0", MountPath: "/home/builder", SubPath: "agent/sandboxes/1/home"})
	assert.Equal(t, sandbox.Image, seed.Image)
	assert.Equal(t, sandbox.Resources, seed.Resources, "a quota is charged no more")
	assert.Equal(t, sandbox.SecurityContext, seed.SecurityContext)
	assert.Equal(t, corev1.TerminationMessageFallbackToLogsOnError, seed.TerminationMessagePolicy)
}

// seeded is a pod's status while or after its init container: the sandbox's container waits for it.
func seeded(phase corev1.PodPhase, state corev1.ContainerState) corev1.PodStatus {
	return corev1.PodStatus{
		Phase:                 phase,
		InitContainerStatuses: []corev1.ContainerStatus{{Name: seedContainer, State: state}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name: sandboxContainer, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: podInitializing}},
		}},
	}
}

func failedCopy(status int32, said string) corev1.PodStatus {
	return seeded(corev1.PodFailed, corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: status, Reason: "Error", Message: said, FinishedAt: metav1.Now(),
	}})
}

// A copy that failed refuses the start as a sandbox that never ran; a home too large for every
// node is told apart from that.
func TestAHomeThatIsNotCopiedRefusesTheStart(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		status   corev1.PodStatus
		kind     error
		tooLarge bool
		says     string
	}{
		"the copy failed":  {failedCopy(1, "no space left on device"), errNotExecuted, false, "the image's home was not copied: Error: no space left on device"},
		"the home too big": {failedCopy(homecopy.ExitTooLarge, "too many bytes, at .cache/x"), containers.ErrImageHome, true, "too many bytes, at .cache/x"},
	} {
		fakes := newCluster(t)
		id, err := fakes.pods.CreateContainer(t.Context(), homed())
		require.NoError(t, err)
		fakes.bind(t, id)
		fakes.report(t, id, test.status)

		err = fakes.pods.StartContainer(t.Context(), id)

		require.ErrorIs(t, err, test.kind, name)
		require.ErrorContains(t, err, test.says, name)
		if test.tooLarge {
			require.NotErrorIs(t, err, errNotExecuted, name)
		}
	}
}

// The image is pulled for the init container first: its refusal ends the start as the sandbox's
// own would.
func TestAnImageTheInitContainerCannotPullEndsTheStart(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id, err := fakes.pods.CreateContainer(t.Context(), homed())
	require.NoError(t, err)
	fakes.bind(t, id)
	fakes.report(t, id, seeded(corev1.PodPending, corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
		Reason: "ErrImagePull", Message: "unauthorized: authentication required",
	}}))

	err = fakes.pods.StartContainer(t.Context(), id)

	require.ErrorIs(t, err, errPullForbidden)
}

// A start that runs out of time says what the init container was doing, not that the sandbox
// waited for it.
func TestAStartBoundDuringTheCopySaysSo(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		state corev1.ContainerState
		says  string
	}{
		"copying": {corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, "the image's home is still being copied"},
		"waiting": {corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "slow"}}, "ImagePullBackOff: slow"},
	} {
		fakes := newCluster(t)
		id, err := fakes.pods.CreateContainer(t.Context(), homed())
		require.NoError(t, err)
		fakes.bind(t, id)
		fakes.report(t, id, seeded(corev1.PodPending, test.state))

		err = fakes.startUntilHeard(t, id)

		require.ErrorContains(t, err, test.says, name)
	}
}

// With an init container the kubelet never says ContainerCreating: a node that cannot make the
// container reads PodInitializing, for the init container and, once that ended, for the sandbox's.
// Both say where to look.
func TestAPodTheNodeDoesNotMakeSaysWhereToLook(t *testing.T) {
	t.Parallel()
	initializing := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: podInitializing}}
	for name, test := range map[string]struct {
		init corev1.ContainerState
	}{
		"before the init container":    {initializing},
		"after it, before the sandbox": {corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.Now()}}},
	} {
		fakes := newCluster(t)
		id, err := fakes.pods.CreateContainer(t.Context(), homed())
		require.NoError(t, err)
		fakes.bind(t, id)
		status := seeded(corev1.PodPending, test.init)
		status.Conditions = []corev1.PodCondition{{Type: corev1.PodInitialized, Status: corev1.ConditionFalse, Reason: "ContainersNotInitialized"}}
		fakes.report(t, id, status)

		err = fakes.startUntilHeard(t, id)

		require.ErrorContains(t, err, "PodInitializing"+creatingHint+"; ContainersNotInitialized", name)
	}
}

// What the copy left out is told on the start's event, since the pod that said it goes.
func TestWhatTheHomeLacksIsSaid(t *testing.T) {
	t.Parallel()
	var said []map[string]any
	fakes := newCluster(t, func(options *Options) {
		options.Emitter = wideevent.EmitterFunc(func(event *wideevent.Event) { said = append(said, event.FieldsMap()) })
	})
	id, err := fakes.pods.CreateContainer(t.Context(), homed())
	require.NoError(t, err)
	fakes.bind(t, id)
	status := running()
	status.InitContainerStatuses = []corev1.ContainerStatus{{Name: seedContainer, State: corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{Message: `left out 1 entries of the home: ["pipe"]`, FinishedAt: metav1.Now()},
	}}}
	fakes.report(t, id, status)

	require.NoError(t, fakes.pods.StartContainer(t.Context(), id))

	require.Len(t, said, 1)
	assert.Contains(t, fmt.Sprint(said[0]), `["pipe"]`)
}

// An eviction during the copy is told with the pod's own words, not as the copy's failure alone.
func TestAnEvictionDuringTheCopyKeepsThePodsReason(t *testing.T) {
	t.Parallel()
	fakes := newCluster(t)
	id, err := fakes.pods.CreateContainer(t.Context(), homed())
	require.NoError(t, err)
	fakes.bind(t, id)
	status := failedCopy(137, "")
	status.Reason, status.Message = "Evicted", "The node was low on resource: memory."
	fakes.report(t, id, status)

	err = fakes.pods.StartContainer(t.Context(), id)

	require.ErrorContains(t, err, "Evicted: The node was low on resource: memory.")
	require.ErrorIs(t, err, errNotExecuted)
}

// A volume the image declares at or below the home would be laid over the claim's directory: such
// an image is refused, as one over any other mount is.
func TestAVolumeInTheHomesWayIsRefused(t *testing.T) {
	t.Parallel()
	for _, declared := range []string{"/home/builder", "/home/builder/.cache", "/home"} {
		require.ErrorIs(t, containers.CheckImageVolumes([]string{declared}, withHome(homed())), containers.ErrVolumeInTheWay, declared)
	}
	require.NoError(t, containers.CheckImageVolumes([]string{"/home/builder"}, withHome(spec())), "no home, nothing to protect")
}
