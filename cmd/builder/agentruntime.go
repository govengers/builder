package main

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/config/v2"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/pods"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/serverconn"
)

// The API client's rate: client-go's defaults of 5 requests a second and 10 at once are used up by
// a handful of sandboxes that start and end together.
const (
	clusterQueriesPerSecond = 50
	clusterBurst            = 100
)

// namespaceFile holds the namespace of the pod's service account.
const namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// dockerSettings are read with the Docker runtime alone.
var dockerSettings = []string{"DOCKER_SOCKET", "CGROUP_ROOT", "DOCKER_VOLUME_DIRECTORY"}

// clusterSettings are what an agent with RUNTIME=kubernetes reads beside the others (B156).
type clusterSettings struct {
	node    string // the agent's pod's node, where its sandboxes run
	claim   string // the volume claim the agent's pod mounts at DATA_DIRECTORY
	podName string
	podUID  string
	// pullSecret and priorityClass are the sandboxes' pods', "" for none.
	pullSecret    string
	priorityClass string
	// cpuRequest is how many processors every sandbox's pod requests, read from cpuRequestText.
	cpuRequest     float64
	cpuRequestText string
	// The login of the digest lookups, the three of them or none.
	registry         string
	registryUser     string
	registryPassword string
}

// settings are the declarations of what RUNTIME=kubernetes reads beside the others (CFG-006).
func (c *clusterSettings) settings() []config.Value {
	return []config.Value{
		config.String("AGENT_NODE").NotEmpty().Into(&c.node),
		config.String("AGENT_CLAIM").NotEmpty().Into(&c.claim),
		config.String("AGENT_POD_NAME").NotEmpty().Into(&c.podName),
		config.String("AGENT_POD_UID").NotEmpty().Into(&c.podUID),
		config.String("SANDBOX_PULL_SECRET").Default("").Into(&c.pullSecret),
		config.String("SANDBOX_PRIORITY_CLASS").Default("").Into(&c.priorityClass),
		config.String("SANDBOX_CPU_REQUEST").Default("0.1").Into(&c.cpuRequestText),
		config.String("REGISTRY").Default("").Into(&c.registry),
		config.String("REGISTRY_USER").Default("").Into(&c.registryUser),
		config.String("REGISTRY_PASSWORD").Default("").Sensitive().Into(&c.registryPassword),
	}
}

// owner is the agent's pod as the controller of its sandboxes' pods: the cluster clears them away
// with it, and a drain of the node takes them without --force.
func (c *clusterSettings) owner() *metav1.OwnerReference {
	controller := true
	return &metav1.OwnerReference{APIVersion: "v1", Kind: "Pod", Name: c.podName, UID: types.UID(c.podUID), Controller: &controller}
}

// checkRuntimeSettings checks what belongs to the chosen runtime, once read.
func (s *agentSettings) checkRuntimeSettings() error {
	switch s.runtime {
	case model.RuntimeDocker:
		return nil
	case model.RuntimeKubernetes:
	default:
		return fmt.Errorf("RUNTIME is %q, not %s", s.runtime, strings.Join(model.AgentRuntimes, " or "))
	}
	for _, name := range dockerSettings {
		if _, set := os.LookupEnv(name); set {
			return fmt.Errorf("%s is set, which RUNTIME=%s does not read", name, s.runtime)
		}
	}
	cluster := s.cluster
	if (cluster.registry == "") != (cluster.registryUser == "") || (cluster.registry == "") != (cluster.registryPassword == "") {
		return errors.New("REGISTRY, REGISTRY_USER and REGISTRY_PASSWORD are set together or not at all")
	}
	return nil
}

// leastCPURequest is a thousandth of a processor, the least a cluster counts.
const leastCPURequest = 0.001

// parseCPURequest reads SANDBOX_CPU_REQUEST: a number of processors from leastCPURequest to
// sandboxCPUs, which is the sandboxes' limit.
func (c *clusterSettings) parseCPURequest(sandboxCPUs int) error {
	request, err := strconv.ParseFloat(c.cpuRequestText, 64)
	if err != nil || !(request >= leastCPURequest && request <= float64(sandboxCPUs)) { // refuses NaN too
		return fmt.Errorf("SANDBOX_CPU_REQUEST is %q, not a number from %g to SANDBOX_CPUS (%d)", c.cpuRequestText, leastCPURequest, sandboxCPUs)
	}
	c.cpuRequest = request
	return nil
}

// sandboxRuntime is what the agent's wiring takes of the chosen runtime: its client for an
// instance, and where the evidence of its sandboxes is read (B88, B148).
type sandboxRuntime struct {
	client   func(instance string) (containers.Runtime, error)
	cgroups  execute.CgroupReader
	evidence execute.EvidenceSource // nil: the host's cgroups
}

// The engine names the cgroup driver the start check asks for (B88).
var _ execute.CgroupHost = (*engine.Engine)(nil)

// sandboxRuntimeOf is the runtime the settings choose. With Kubernetes nothing of Docker is read
// or dialed: the client is the pod's service account's.
func sandboxRuntimeOf(values *agentSettings, registry prometheus.Registerer, emitter wideevent.Emitter) (sandboxRuntime, error) {
	if values.runtime != model.RuntimeKubernetes {
		return sandboxRuntime{
			client: func(instance string) (containers.Runtime, error) {
				return engine.New(&engine.Options{Socket: values.dockerSocket, Instance: instance, Registerer: registry, Namespace: "builder", Login: values.login})
			},
			cgroups: execute.Cgroups{Root: values.cgroupRoot},
		}, nil
	}
	connection, err := rest.InClusterConfig()
	if err != nil {
		return sandboxRuntime{}, fmt.Errorf("RUNTIME=%s runs in a pod: %w", values.runtime, err)
	}
	client, err := clusterClient(connection)
	if err != nil {
		return sandboxRuntime{}, fmt.Errorf("the cluster's client: %w", err)
	}
	namespace, err := os.ReadFile(namespaceFile)
	if err != nil {
		return sandboxRuntime{}, fmt.Errorf("the agent's namespace: %w", err)
	}
	resolver, err := os.ReadFile(resolverFile)
	if err != nil {
		return sandboxRuntime{}, fmt.Errorf("the cluster's DNS: %w", err)
	}
	nameservers := nameserversOf(string(resolver))
	if len(nameservers) == 0 {
		return sandboxRuntime{}, fmt.Errorf("the cluster's DNS: %s names no nameserver", resolverFile)
	}
	return kubernetesRuntime(values, clusterPlace{client: client, namespace: strings.TrimSpace(string(namespace)), nameservers: nameservers},
		registry, emitter), nil
}

// clusterClient is the pods' runtime's client of the cluster connection names. Its connections
// notice a dead API server's node, without the bound of unacknowledged bytes: its watches are
// long and silent.
func clusterClient(connection *rest.Config) (*kubernetes.Clientset, error) {
	connection.QPS, connection.Burst = clusterQueriesPerSecond, clusterBurst
	connection.Dial = serverconn.KeepaliveDialer(clusterDialTimeout).DialContext
	if err := serverconn.PingClientGo(); err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(connection)
}

// clusterDialTimeout bounds a dial of the cluster's API, as client-go's own does.
const clusterDialTimeout = 30 * time.Second

// resolverFile is where the agent's pod reads its DNS from: the cluster's own, since the pod keeps
// Kubernetes' default policy.
const resolverFile = "/etc/resolv.conf"

// maximumNameservers is how many a pod may name.
const maximumNameservers = 3

// nameserversOf are the addresses a resolv.conf names, at most maximumNameservers.
func nameserversOf(resolver string) []string {
	var found []string
	for line := range strings.Lines(resolver) {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "nameserver" && len(found) < maximumNameservers {
			found = append(found, fields[1])
		}
	}
	return found
}

// clusterPlace is what the agent's pod finds of the cluster around it: its client, its namespace
// and the DNS it asks.
type clusterPlace struct {
	client      kubernetes.Interface
	namespace   string
	nameservers []string
}

// kubernetesRuntime is the runtime of sandboxes as pods beside the agent's own, which owns them.
func kubernetesRuntime(values *agentSettings, place clusterPlace, registry prometheus.Registerer, emitter wideevent.Emitter) sandboxRuntime {
	cluster := values.cluster
	logins := map[string]pods.Login{}
	if cluster.registry != "" {
		logins[cluster.registry] = pods.Login{Username: cluster.registryUser, Password: cluster.registryPassword}
	}
	return sandboxRuntime{
		evidence: execute.RunnersWord{},
		client: func(instance string) (containers.Runtime, error) {
			options := sandboxPodOptions(values, place, instance)
			options.Logins, options.Registerer, options.Emitter = logins, registry, emitter
			return pods.New(options)
		},
	}
}

// sandboxPodOptions are what the settings and the agent's place say of an instance's sandboxes.
func sandboxPodOptions(values *agentSettings, place clusterPlace, instance string) *pods.Options {
	cluster := values.cluster
	return &pods.Options{
		Client: place.client, Namespace: place.namespace, Node: cluster.node, Instance: instance,
		Volumes:     []pods.AgentVolume{{MountedAt: values.dataDirectory, Claim: cluster.claim}},
		Nameservers: place.nameservers,
		Owner:       cluster.owner(),
		CPURequest:  cluster.cpuRequest,
		PullSecret:  cluster.pullSecret, PriorityClass: cluster.priorityClass,
		MetricsNamespace: "builder",
	}
}
