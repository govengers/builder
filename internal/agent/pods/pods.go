// Package pods runs the agent's sandboxes as Kubernetes pods (design B151), for an agent that is
// itself a pod: it implements internal/agent/containers with the cluster's API.
//
// The agent's data lies on a volume claim. A sandbox's pod is put on the agent's own node and sees
// the directories the agent prepared for it as subPaths of that claim, so checkout, caches and the
// runner's socket work as they do on a build host. The pod's name is the container's id. A network
// is nothing but a label here, for the cluster's NetworkPolicies, and Kubernetes bounds no pod's
// number of processes. The memory evidence of B88 is not available from outside a pod.
package pods

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/govengers/builder/internal/agent/containers"
)

// The calls the metrics name, those of a runtime whatever runs behind it.
const (
	callPing       = "ping"
	callImage      = "image_inspect"
	callEvents     = "events"
	callCreate     = "container_create"
	callStart      = "container_start"
	callKill       = "container_kill"
	callRemove     = "container_remove"
	callInspect    = "container_inspect"
	callList       = "container_list"
	callAccess     = "access_review"
	callSayDrained = "drain_mark"
	callDrainRead  = "drain_read"
)

var calls = []string{callPing, callImage, callEvents, callCreate, callStart, callKill, callRemove, callInspect, callList, callAccess, callSayDrained, callDrainRead}

// The bounds of the runtime's calls (RES-001).
const (
	// callTimeout bounds one request to the API server or a registry.
	callTimeout = 10 * time.Second
	// startBound bounds a start: the pod's scheduling, its node's pull of the image, its first
	// process.
	startBound = 5 * time.Minute
	// lookupBound bounds a question to a registry with its further tries: longer than one request,
	// short beside the 15 minutes a run's preparation has (B85).
	lookupBound = 30 * time.Second
	// killBound bounds the wait for a killed pod's end; the kubelet ends one about 6 s after its
	// deadline was set.
	killBound = 30 * time.Second
	// removeBound bounds the wait until a removed pod is gone (B86).
	removeBound = 2 * time.Minute
)

// defaultCPURequest is a tenth of a processor.
const defaultCPURequest = 0.1

// AgentVolume is a volume claim the agent's own pod mounts, at the path MountedAt.
type AgentVolume struct {
	MountedAt string
	Claim     string
}

// Login authenticates the agent's digest lookups at one registry; it never appears in an error.
type Login struct {
	Username string
	Password string
}

// Options configure New. Client, Namespace, Node, Instance, Volumes, Nameservers and Registerer are
// required.
type Options struct {
	Client    kubernetes.Interface
	Namespace string // where the sandboxes' pods are created
	Node      string // the node of the agent's pod
	Instance  string
	// Volumes hold everything a sandbox may mount; a path outside of them cannot be shown to a pod.
	Volumes []AgentVolume
	// Nameservers are the cluster's DNS, the only thing a sandbox takes of the cluster's DNS
	// settings: no search domain, neither the cluster's nor the node's.
	Nameservers []string
	// Owner, the agent's pod, makes the cluster clear the sandboxes away once the agent's pod is
	// deleted. Without one they stay until the agent removes them.
	Owner *metav1.OwnerReference
	// CPURequest is how many processors every pod requests, 0 for defaultCPURequest; its limit
	// is the sandbox's. It stays small so that sandboxes give way to the cluster's services when
	// processors run short; how many run at once is bounded elsewhere.
	CPURequest float64
	// PullSecret is the secret the node pulls images with, PriorityClass the class of the pods;
	// both exist already, and "" leaves the field out.
	PullSecret    string
	PriorityClass string
	// Logins by registry host, as image references write it.
	Logins map[string]Login
	// HTTP reaches the registries; nil is a client bounded like every other call.
	HTTP             *http.Client
	Registerer       prometheus.Registerer
	MetricsNamespace string
	// Emitter, if set, takes an event for each request a registry did not answer at once, and for a
	// sandbox whose home lacks something its image has there.
	Emitter wideevent.Emitter
}

// Pods is the agent's runtime on Kubernetes.
type Pods struct {
	options Options
	pods    typedcorev1.PodInterface
	metrics *containers.Metrics
	// images is what was found in each image (checked), by its digest: content, which never
	// changes.
	images sync.Map
	// digests are the registries' last answers by reference (freshDigest).
	digests    sync.Map
	fresh      time.Duration
	pause      time.Duration
	startBound time.Duration
}

var _ containers.Runtime = (*Pods)(nil)

// New validates the options without talking to the cluster.
func New(options *Options) (*Pods, error) {
	if options == nil || options.Client == nil || options.Namespace == "" || options.Node == "" || options.Instance == "" ||
		len(options.Volumes) == 0 || len(options.Nameservers) == 0 || options.Registerer == nil {
		return nil, errors.New("pods: the Client, the Namespace, the Node, the Instance, the Volumes, the Nameservers and the Registerer are required")
	}
	if !admitted(containers.AgentLabel, options.Instance) { // the one label every selection goes by
		return nil, fmt.Errorf("pods: the Instance %q is no label value of Kubernetes", options.Instance)
	}
	own := *options
	own.Volumes = append([]AgentVolume(nil), options.Volumes...)
	own.Nameservers = slices.Clone(options.Nameservers)
	own.CPURequest = cmp.Or(own.CPURequest, defaultCPURequest)
	own.HTTP = keptSafe(own.HTTP)
	metrics, err := containers.NewMetrics(own.Registerer, own.MetricsNamespace, calls)
	if err != nil {
		return nil, fmt.Errorf("pods: %w", err)
	}
	return &Pods{options: own, pods: own.Client.CoreV1().Pods(own.Namespace), metrics: metrics, startBound: startBound, fresh: digestFresh, pause: firstPause}, nil
}

// Close has nothing to do: the client belongs to whoever made it.
func (p *Pods) Close() error { return nil }

// Ping lists one of the agent's pods, which shows both that the API server answers and that the
// agent may list there (B101).
func (p *Pods) Ping(ctx context.Context) error {
	err := p.call(ctx, callPing, callTimeout, func(calling context.Context) error {
		_, err := p.pods.List(calling, metav1.ListOptions{LabelSelector: p.ownSelector(), Limit: 1})
		return err
	})
	if err != nil {
		return fmt.Errorf("the cluster does not answer: %w", err)
	}
	return nil
}

// CreateNetwork does nothing: the pod brings its network with it and carries the name as a label.
func (p *Pods) CreateNetwork(context.Context, string, map[string]string) error { return nil }

// RemoveNetwork does nothing, see CreateNetwork.
func (p *Pods) RemoveNetwork(context.Context, string) error { return nil }

// ListOwnNetworks is always empty, see CreateNetwork.
func (p *Pods) ListOwnNetworks(context.Context) ([]containers.NetworkSummary, error) { return nil, nil }

// ListOwnContainers returns the pods that carry the agent's instance, whatever their phase.
func (p *Pods) ListOwnContainers(ctx context.Context) ([]containers.ContainerSummary, error) {
	var listed *corev1.PodList
	err := p.call(ctx, callList, callTimeout, func(calling context.Context) (err error) {
		listed, err = p.pods.List(calling, metav1.ListOptions{LabelSelector: p.ownSelector()})
		return err
	})
	if err != nil {
		return nil, err
	}
	summaries := make([]containers.ContainerSummary, 0, len(listed.Items))
	for _, pod := range listed.Items {
		summaries = append(summaries, containers.ContainerSummary{ID: pod.Name, Name: pod.Name, Labels: labelsOf(&pod)})
	}
	return summaries, nil
}

// ownSelector selects the pods of the agent's instance.
func (p *Pods) ownSelector() string { return containers.AgentLabel + "=" + p.options.Instance }

// call runs one call of the runtime within its bound and observes it.
func (p *Pods) call(ctx context.Context, name string, bound time.Duration, work func(calling context.Context) error) error {
	calling, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	began := time.Now()
	err := work(calling)
	p.metrics.Observe(name, began, err)
	if err != nil {
		return fmt.Errorf("%s: %w", strings.ReplaceAll(name, "_", " "), err)
	}
	return nil
}
