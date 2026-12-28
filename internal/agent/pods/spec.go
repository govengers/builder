package pods

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/distribution/reference"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

const (
	// sandboxContainer is the one container of a sandbox's pod.
	sandboxContainer = "sandbox"
	// networkLabel names the sandbox's network, "none" for none: what a NetworkPolicy selects by.
	networkLabel = "builder.network"
	// labelsAnnotation holds the sandbox's labels as JSON.
	labelsAnnotation = "builder.govengers.github.io/labels"
	// startGate holds a created pod back until its start.
	startGate = "builder.govengers.github.io/start"
)

// The disk of the node a pod may use outside its claim: its writable layer and its log.
var (
	diskRequest = resource.MustParse("1Gi")
	diskLimit   = resource.MustParse("10Gi")
)

// imageID is the form of an image's digest.
var imageID = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// pod translates spec into a pod that the restricted pod security level admits and that keeps
// B90's bounds.
func (p *Pods) pod(spec containers.ContainerSpec) (*corev1.Pod, error) {
	if !imageID.MatchString(spec.Image) {
		return nil, fmt.Errorf("the image %q is not an image's digest (sha256:<64 hex>)", spec.Image)
	}
	named, err := registryReference(spec.Reference)
	if err != nil {
		return nil, err
	}
	user, group, err := userOf(spec.User)
	if err != nil {
		return nil, err
	}
	volumes, mounts, err := p.mounts(spec)
	if err != nil {
		return nil, err
	}
	if !admitted(networkLabel, spec.Network) { // without it no NetworkPolicy would select the pod
		return nil, fmt.Errorf("the network %q is no label value of Kubernetes", spec.Network)
	}
	metadata, err := metadataOf(spec)
	if err != nil {
		return nil, err
	}
	pod := &corev1.Pod{
		ObjectMeta: metadata,
		Spec:       p.podSpec(user, group),
	}
	pod.Spec.Volumes = volumes
	pod.Spec.Containers = []corev1.Container{sandboxOf(spec, named.Name()+"@"+spec.Image, mounts, p.options.CPURequest)}
	if spec.Home.Source != "" {
		seed, err := seeding(spec, pod.Spec.Containers[0])
		if err != nil {
			return nil, err
		}
		pod.Spec.InitContainers = []corev1.Container{seed}
	}
	if p.options.Owner != nil {
		pod.OwnerReferences = []metav1.OwnerReference{*p.options.Owner}
	}
	return pod, nil
}

// metadataOf carries the sandbox's labels whole in an annotation, which takes any text, and those
// Kubernetes admits as labels too: what the cluster's selectors can see.
func metadataOf(spec containers.ContainerSpec) (metav1.ObjectMeta, error) {
	whole, err := json.Marshal(spec.Labels)
	if err != nil {
		return metav1.ObjectMeta{}, fmt.Errorf("write the sandbox's labels: %w", err)
	}
	selectable := map[string]string{}
	for name, value := range spec.Labels {
		if admitted(name, value) {
			selectable[name] = value
		}
	}
	selectable[networkLabel] = spec.Network
	return metav1.ObjectMeta{Name: spec.Name, Labels: selectable, Annotations: map[string]string{labelsAnnotation: string(whole)}}, nil
}

// admitted says whether Kubernetes takes name and value as a label.
func admitted(name, value string) bool {
	return len(validation.IsQualifiedName(name)) == 0 && len(validation.IsValidLabelValue(value)) == 0
}

// labelsOf are the labels the sandbox was created with.
func labelsOf(pod *corev1.Pod) map[string]string {
	whole := map[string]string{}
	if err := json.Unmarshal([]byte(pod.Annotations[labelsAnnotation]), &whole); err != nil || len(whole) == 0 {
		return pod.Labels // a pod somebody changed: what it still says
	}
	return whole
}

// podSpec holds the settings all sandboxes share. The scheduling gate keeps the pod from running
// before StartContainer. The user namespace maps the pod's root to an unprivileged user of the
// node. A sandbox asks every name as it is: the cluster's DNS alone, without a search domain
// (B151). With the cluster's default, a name of fewer than five dots is first asked with the node's
// search domains behind it, and a wildcard there sends a job's download to another machine.
func (p *Pods) podSpec(user, group int64) corev1.PodSpec {
	spec := corev1.PodSpec{
		SchedulingGates: []corev1.PodSchedulingGate{{Name: startGate}},
		// spec.nodeName would bypass the scheduler and with it the gate, so affinity names the node
		Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{
				{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{p.options.Node}},
			}}},
		}}},
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: new(int64(1)),
		AutomountServiceAccountToken:  new(false),
		EnableServiceLinks:            new(false),
		HostUsers:                     new(false),
		DNSPolicy:                     corev1.DNSNone,
		DNSConfig: &corev1.PodDNSConfig{
			Nameservers: p.options.Nameservers,
			Options:     []corev1.PodDNSConfigOption{{Name: "ndots", Value: new("1")}},
		},
		PriorityClassName: p.options.PriorityClass,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsUser: &user, RunAsGroup: &group, RunAsNonRoot: new(true),
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
	}
	if p.options.PullSecret != "" {
		spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: p.options.PullSecret}}
	}
	return spec
}

// sandboxOf is the pod's one container.
func sandboxOf(spec containers.ContainerSpec, image string, mounts []corev1.VolumeMount, cpuRequest float64) corev1.Container {
	environment := make([]corev1.EnvVar, 0, len(spec.Env))
	for _, variable := range spec.Env {
		name, value, _ := strings.Cut(variable, "=")
		environment = append(environment, corev1.EnvVar{Name: name, Value: literal(value)})
	}
	command := make([]string, 0, len(spec.Entrypoint))
	for _, argument := range spec.Entrypoint {
		command = append(command, literal(argument))
	}
	dropped := []corev1.Capability{}
	for _, capability := range model.AgentSandboxCapabilitiesDropped() {
		dropped = append(dropped, corev1.Capability(capability))
	}
	return corev1.Container{
		Name: sandboxContainer, Image: image, ImagePullPolicy: corev1.PullIfNotPresent,
		Command: command, WorkingDir: model.SandboxWorkspace, Env: environment, VolumeMounts: mounts,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false), Capabilities: &corev1.Capabilities{Drop: dropped},
		},
		Resources: resourcesOf(spec, cpuRequest),
	}
}

// resourcesOf are the sandbox's limits (B90). Memory is requested in full, since a node cannot
// take memory back as it can processor time: a sandbox never makes it evict anybody.
func resourcesOf(spec containers.ContainerSpec, cpuRequest float64) corev1.ResourceRequirements {
	memory := *resource.NewQuantity(spec.Memory, resource.BinarySI)
	processors := func(count float64) resource.Quantity {
		return *resource.NewMilliQuantity(int64(math.Round(count*1000)), resource.DecimalSI) // 1.001*1000 is under 1001
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    processors(min(cpuRequest, spec.CPUs)),
			corev1.ResourceMemory: memory, corev1.ResourceEphemeralStorage: diskRequest,
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    processors(spec.CPUs),
			corev1.ResourceMemory: memory, corev1.ResourceEphemeralStorage: diskLimit,
		},
	}
}

// literal keeps the kubelet from expanding $(NAME) in a value.
func literal(value string) string { return strings.ReplaceAll(value, "$", "$$") }

// userOf parses "uid:gid" and accepts no uid 0, which the cluster would reject anyway.
func userOf(value string) (user, group int64, err error) {
	uid, gid, _ := strings.Cut(value, ":")
	user, userErr := strconv.ParseInt(uid, 10, 64)
	group, groupErr := strconv.ParseInt(gid, 10, 64)
	if userErr != nil || groupErr != nil || user <= 0 {
		return 0, 0, fmt.Errorf("the user %q is not a numeric uid:gid other than root's", value)
	}
	return user, group, nil
}

// registryReference insists on the registry's name in the reference: completing a short name with
// the public default registry could fetch a stranger's image of that name. A reference that names
// that registry, docker.io, is completed as everywhere (library/ for a single name).
func registryReference(value string) (reference.Named, error) {
	domain, _, found := strings.Cut(value, "/")
	if !found || (!strings.ContainsAny(domain, ".:") && domain != "localhost") {
		return nil, fmt.Errorf("the image %q does not name its registry (as registry.example.com/name:tag)", value)
	}
	named, err := reference.ParseNormalizedNamed(value)
	if err != nil {
		return nil, fmt.Errorf("the image %q is no reference: %w", value, err)
	}
	return named, nil
}

// mounts turns bind mounts into subPaths of the agent's volumes and the tmpfs into an emptyDir in
// memory, which is charged to the pod's memory limit.
func (p *Pods) mounts(spec containers.ContainerSpec) ([]corev1.Volume, []corev1.VolumeMount, error) {
	var volumes []corev1.Volume
	var mounts []corev1.VolumeMount
	names := map[string]string{} // a claim's volume
	for _, bind := range spec.Mounts {
		claim, path, err := p.onVolume(bind.Source)
		if err != nil {
			return nil, nil, err
		}
		if names[claim] == "" {
			names[claim] = "claim-" + strconv.Itoa(len(names))
			volumes = append(volumes, corev1.Volume{Name: names[claim], VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim},
			}})
		}
		mounts = append(mounts, corev1.VolumeMount{Name: names[claim], MountPath: bind.Target, SubPath: path, ReadOnly: bind.ReadOnly})
	}
	if spec.Tmpfs > 0 {
		volumes = append(volumes, corev1.Volume{Name: "tmp", VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory, SizeLimit: resource.NewQuantity(spec.Tmpfs, resource.BinarySI)},
		}})
		mounts = append(mounts, corev1.VolumeMount{Name: "tmp", MountPath: model.SandboxTmpfsPath})
	}
	return volumes, mounts, nil
}

// errNotOnAVolume rejects a mount no other pod could see.
var errNotOnAVolume = errors.New("is on none of the agent's volumes")

// onVolume finds the claim behind source and source's path below the volume's root; of volumes
// mounted inside one another the innermost holds the file. A volume's root itself cannot be
// shown to a sandbox.
func (p *Pods) onVolume(source string) (claim, path string, err error) {
	longest := -1
	for _, held := range p.options.Volumes {
		relative, relErr := filepath.Rel(held.MountedAt, source)
		if relErr == nil && filepath.IsLocal(relative) && len(filepath.Clean(held.MountedAt)) > longest {
			longest, claim, path = len(filepath.Clean(held.MountedAt)), held.Claim, filepath.ToSlash(relative)
		}
	}
	if longest < 0 || path == "." {
		return "", "", fmt.Errorf("the mount's source %s %w", source, errNotOnAVolume)
	}
	return claim, path, nil
}
