// Package manifests_test pins what the server's manifests in deploy/kubernetes promise (design B160 to
// B164): the cluster's suite applies them, this holds their settings where no cluster is.
package manifests_test

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/kustomize/api/krusty"
	"sigs.k8s.io/kustomize/kyaml/filesys"
)

// renderedExample is the example overlay as Kustomize renders it, one YAML document per object. Once for all
// tests: kyaml loads its schema into package variables without a lock.
var renderedExample = sync.OnceValues(func() ([][]byte, error) {
	resources, err := krusty.MakeKustomizer(krusty.MakeDefaultOptions()).Run(filesys.MakeFsOnDisk(), "../../deploy/kubernetes/overlays/example-server")
	if err != nil {
		return nil, err
	}
	var found [][]byte
	for _, resource := range resources.Resources() {
		content, err := resource.AsYAML()
		if err != nil {
			return nil, err
		}
		found = append(found, content)
	}
	return found, nil
})

// rendered are the objects Kustomize renders of the example overlay: the base, the overlay and every patch
// of it, so that no patch undoes unnoticed what the base promises.
func rendered(t *testing.T) []map[string]any {
	t.Helper()
	contents, err := renderedExample()
	require.NoError(t, err)
	var found []map[string]any
	for _, content := range contents {
		var document map[string]any
		require.NoError(t, yaml.Unmarshal(content, &document))
		found = append(found, document)
	}
	return found
}

// ofKind are the rendered objects of kind, by their names.
func ofKind(t *testing.T, kind string) map[string]map[string]any {
	t.Helper()
	found := map[string]map[string]any{}
	for _, document := range rendered(t) {
		if document["kind"] == kind {
			name := document["metadata"].(map[string]any)["name"].(string) //nolint:forcetypeassert // a manifest
			found[name] = document
		}
	}
	require.NotEmpty(t, found, kind)
	return found
}

// typed is document as a T; a field T does not have is a mistake in the manifest.
func typed[T any](t *testing.T, document map[string]any) T {
	t.Helper()
	encoded, err := json.Marshal(document)
	require.NoError(t, err)
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var value T
	require.NoError(t, decoder.Decode(&value), string(encoded))
	return value
}

// only is the one rendered object of kind.
func only[T any](t *testing.T, kind string) T {
	t.Helper()
	found := ofKind(t, kind)
	require.Len(t, found, 1, kind)
	return typed[T](t, slices.Collect(maps.Values(found))[0])
}

// The account does what the leader's address needs and nothing else.
func TestTheServersRole(t *testing.T) {
	t.Parallel()
	require.ElementsMatch(t, []rbacv1.PolicyRule{
		{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, Verbs: []string{"create", "list"}},
		{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, ResourceNames: []string{"builder-leader"}, Verbs: []string{"get", "update"}},
		{APIGroups: []string{""}, Resources: []string{"services"}, ResourceNames: []string{"builder"}, Verbs: []string{"get"}},
	}, only[rbacv1.Role](t, "Role").Rules)
}

// Three servers on three nodes, probed so that a stall of the database or of a disk restarts none.
func TestTheServersStatefulSet(t *testing.T) {
	t.Parallel()
	set := only[appsv1.StatefulSet](t, "StatefulSet")
	require.EqualValues(t, 3, *set.Spec.Replicas)
	require.Equal(t, appsv1.ParallelPodManagement, set.Spec.PodManagementPolicy)
	require.EqualValues(t, 5, set.Spec.MinReadySeconds)
	pod := set.Spec.Template.Spec
	require.Equal(t, "kubernetes.io/hostname", pod.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey)
	require.EqualValues(t, 30, *pod.TerminationGracePeriodSeconds)
	require.Len(t, pod.Containers, 1)
	container := pod.Containers[0]
	require.Empty(t, container.Command, "the image's entry point runs tini")

	liveness, readiness := container.LivenessProbe, container.ReadinessProbe
	require.Equal(t, "/api/health", liveness.HTTPGet.Path)
	require.Equal(t, []string{"http", "http"}, []string{liveness.HTTPGet.Port.String(), readiness.HTTPGet.Port.String()})
	require.Equal(t, []int32{10, 5, 3}, []int32{liveness.PeriodSeconds, liveness.TimeoutSeconds, liveness.FailureThreshold})
	require.EqualValues(t, 5, *liveness.TerminationGracePeriodSeconds)
	require.Equal(t, "/api/standby", readiness.HTTPGet.Path)
	require.Equal(t, []int32{5, 5, 3}, []int32{readiness.PeriodSeconds, readiness.TimeoutSeconds, readiness.FailureThreshold})

	environment := map[string]corev1.EnvVar{}
	for _, variable := range container.Env {
		environment[variable.Name] = variable
	}
	require.Equal(t, "true", environment["STANDBYS"].Value)
	require.Equal(t, "agent", environment["EXECUTION"].Value)
	require.Equal(t, "status.podIP", environment["POD_ADDRESS"].ValueFrom.FieldRef.FieldPath)
	require.Equal(t, "metadata.namespace", environment["POD_NAMESPACE"].ValueFrom.FieldRef.FieldPath)
	require.Equal(t, "builder", environment["LEADER_SERVICE"].Value)
	require.Equal(t, "0", environment["READINESS_DELAY_SECONDS"].Value, "the clients follow the leader's slice")
	grace, err := strconv.Atoi(environment["AGENT_GRACE_SECONDS"].Value)
	require.NoError(t, err)
	require.True(t, grace >= 150 && grace <= 600, "the server refuses another grace with standbys (B85)")

	require.True(t, *pod.SecurityContext.RunAsNonRoot)
	require.True(t, *container.SecurityContext.ReadOnlyRootFilesystem)
	require.False(t, *container.SecurityContext.AllowPrivilegeEscalation)
	require.Equal(t, []corev1.Capability{"ALL"}, container.SecurityContext.Capabilities.Drop)
	require.Equal(t, corev1.FSGroupChangeOnRootMismatch, *pod.SecurityContext.FSGroupChangePolicy)
	require.Contains(t, container.Resources.Limits, corev1.ResourceMemory)
	require.NotContains(t, container.Resources.Limits, corev1.ResourceCPU, "a throttled leader misses its confirmations")
}

// The clients' Service has no selector, so only the leader is behind it, and one port (design B164).
func TestTheClientsServiceHasNoSelector(t *testing.T) {
	t.Parallel()
	clients := typed[corev1.Service](t, ofKind(t, "Service")["builder"])
	require.Empty(t, clients.Spec.Selector)
	require.Len(t, clients.Spec.Ports, 1)
}

// Every server's metrics are scraped often enough, under a job that is the installation's namespace,
// which the alert on a missing leader expects.
func TestTheExamplePodMonitor(t *testing.T) {
	t.Parallel()
	encoded, err := json.Marshal(ofKind(t, "PodMonitor")["builder"]["spec"])
	require.NoError(t, err)
	require.JSONEq(t, `{"selector":{"matchLabels":{"app.kubernetes.io/name":"builder"}},"podMetricsEndpoints":[{"port":"metrics",
		"interval":"15s","relabelings":[{"sourceLabels":["__meta_kubernetes_namespace"],"targetLabel":"job"}]}]}`, string(encoded))
}

// The database acknowledges no commit without a second instance, and is restarted by nothing but its own
// failure.
func TestTheExampleDatabase(t *testing.T) {
	t.Parallel()
	spec := ofKind(t, "Cluster")["builder-db"]["spec"].(map[string]any) //nolint:forcetypeassert // a manifest
	encoded, err := json.Marshal(spec)
	require.NoError(t, err)
	for name, expected := range map[string]any{
		"instances": float64(3), "enablePDB": true, "primaryUpdateMethod": "switchover", "failoverDelay": float64(0),
		"switchoverDelay": float64(15), "smartShutdownTimeout": float64(0), "stopDelay": float64(60),
		"probes": map[string]any{"liveness": map[string]any{
			"isolationCheck": map[string]any{"enabled": false}, "terminationGracePeriodSeconds": float64(5),
		}},
	} {
		var values map[string]any
		require.NoError(t, json.Unmarshal(encoded, &values))
		require.Equal(t, expected, values[name], name)
	}
	require.Equal(t, map[string]any{"enablePodAntiAffinity": true, "podAntiAffinityType": "required", "topologyKey": "kubernetes.io/hostname"},
		spec["affinity"], "an instance per node")
	postgresql := spec["postgresql"].(map[string]any) //nolint:forcetypeassert // a manifest
	require.Equal(t, map[string]any{"method": "any", "number": 1, "dataDurability": "required", "failoverQuorum": true}, postgresql["synchronous"])
	require.Equal(t, map[string]any{"max_wal_size": "2GB", "max_slot_wal_keep_size": "4GB"}, postgresql["parameters"])
}

// The database's probes are the script's, as it stands in the repository, on the operator's own
// probes as this release knows them.
func TestTheExampleDatabaseProbe(t *testing.T) {
	t.Parallel()
	script, err := os.ReadFile("../../deploy/kubernetes/overlays/example-server/database-probe.sh")
	require.NoError(t, err)
	// the kubelet rewrites "$$" and "$(NAME)" in a probe's command
	require.NotRegexp(t, `\$\$|\$\([A-Za-z_][A-Za-z0-9_]*\)`, string(script))
	annotations := ofKind(t, "Cluster")["builder-db"]["metadata"].(map[string]any)["annotations"].(map[string]any) //nolint:forcetypeassert // a manifest
	var patch []struct {
		Op, Path string
		Value    any
	}
	require.NoError(t, json.Unmarshal([]byte(annotations["cnpg.io/podPatch"].(string)), &patch)) //nolint:forcetypeassert // a manifest
	probes := map[string]corev1.Probe{}
	for _, operation := range patch {
		if operation.Op != "replace" {
			require.Equal(t, "test", operation.Op)
			continue
		}
		// the operator reads the patched pod over its own: a handler it is not told to drop stays beside exec
		value := operation.Value.(map[string]any) //nolint:forcetypeassert // a manifest
		dropped, named := value["httpGet"]
		require.True(t, named && dropped == nil, "%s: httpGet: null", operation.Path)
		probes[operation.Path] = typed[corev1.Probe](t, value)
	}
	require.Len(t, probes, 2)
	for role, probe := range map[string]corev1.Probe{
		"liveness": probes["/spec/containers/0/livenessProbe"], "readiness": probes["/spec/containers/0/readinessProbe"],
	} {
		require.Equal(t, []string{"bash", "-c", string(script), "database-probe", role}, probe.Exec.Command, "just generate")
		// probes 10 s apart: nothing acts on a stall of 20 s, and the instance is not ready one probe before it ends
		threshold := map[string]int32{"liveness": 4, "readiness": 3}[role]
		require.EqualValues(t, []int32{10, 15, threshold}, []int32{probe.PeriodSeconds, probe.TimeoutSeconds, probe.FailureThreshold}, role)
		// the script stays for its writes until its "look", and the start of a probe needs room on top
		look := regexp.MustCompile(`(?m)^look=(\d+) `).FindStringSubmatch(string(script))
		require.Len(t, look, 2, "the script's look=<seconds>")
		seconds, err := strconv.Atoi(look[1])
		require.NoError(t, err)
		require.GreaterOrEqual(t, int(probe.TimeoutSeconds), seconds+5, "%s: the time limit leaves no room above look", role)
	}
	// the instance is not ready one failure before it ends
	readiness, liveness := probes["/spec/containers/0/readinessProbe"], probes["/spec/containers/0/livenessProbe"]
	require.Greater(t, liveness.FailureThreshold, readiness.FailureThreshold)
	// PostgreSQL is killed by the third readiness probe that fails for a write, no earlier one: a write is as old
	// as the periods since it started
	stale := regexp.MustCompile(`(?m)^stale=(\d+) `).FindStringSubmatch(string(script))
	later := regexp.MustCompile(`(?m)^doomed=\$\(\(stale \+ (\d+)\)\) `).FindStringSubmatch(string(script))
	require.Len(t, stale, 2, "the script's stale=<seconds>")
	require.Len(t, later, 2, "the script's doomed=$((stale + <seconds>))")
	first, err := strconv.Atoi(stale[1])
	require.NoError(t, err)
	more, err := strconv.Atoi(later[1])
	require.NoError(t, err)
	require.Greater(t, first+more, int(readiness.PeriodSeconds*(readiness.FailureThreshold-1)), "an earlier probe kills")
	require.Less(t, first+more, int(readiness.PeriodSeconds*readiness.FailureThreshold), "the third probe does not kill")
}

// The policies limit what comes in and nothing that goes out, select no pod by accident, and name foreign
// pods so that an overlay's labels do not spoil the match.
func TestTheExamplePoliciesLimitOnlyWhatComesIn(t *testing.T) {
	t.Parallel()
	found := ofKind(t, "NetworkPolicy")
	require.Len(t, found, 2)
	ports := map[string][]int{}
	for _, document := range found {
		policy := typed[networkingv1.NetworkPolicy](t, document)
		require.Equal(t, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, policy.Spec.PolicyTypes, policy.Name)
		require.Empty(t, policy.Spec.Egress, policy.Name)
		require.NotEmpty(t, policy.Spec.PodSelector.MatchExpressions, policy.Name)
		require.Empty(t, policy.Spec.PodSelector.MatchLabels, policy.Name)
		for _, rule := range policy.Spec.Ingress {
			require.NotEmpty(t, rule.From, policy.Name)
			for _, from := range rule.From {
				if from.PodSelector != nil {
					require.Empty(t, from.PodSelector.MatchLabels, policy.Name)
				}
			}
			for _, port := range rule.Ports {
				ports[policy.Name] = append(ports[policy.Name], port.Port.IntValue())
			}
		}
	}
	for name, expected := range map[string][]int{"builder": {8080, 8081, 9090}, "builder-db": {5432, 8000, 9187}} {
		open := slices.Compact(slices.Sorted(slices.Values(ports[name])))
		require.Equal(t, expected, open, name)
	}
}

// A drain takes one server at a time, of exactly the servers' pods (design B164).
func TestTheServersDisruptionBudget(t *testing.T) {
	t.Parallel()
	budget := only[policyv1.PodDisruptionBudget](t, "PodDisruptionBudget")
	require.Nil(t, budget.Spec.MinAvailable)
	require.Equal(t, 1, budget.Spec.MaxUnavailable.IntValue())
	require.Equal(t, only[appsv1.StatefulSet](t, "StatefulSet").Spec.Selector, budget.Spec.Selector)
}

// The ways in lead to the leader's Service, each with its own rate limit, and the proxy gives up a dial to
// a dead leader's address after 2 s.
func TestTheExampleWaysIn(t *testing.T) {
	t.Parallel()
	ingresses := ofKind(t, "Ingress")
	require.Len(t, ingresses, 2)
	for name, expected := range map[string]struct{ path, middleware string }{
		"builder":        {"/", "builder-builder-ratelimit@kubernetescrd"},
		"builder-agents": {"/api/v1/agents", "builder-builder-agents-ratelimit@kubernetescrd"},
	} {
		ingress := typed[networkingv1.Ingress](t, ingresses[name])
		require.Equal(t, expected.middleware, ingress.Annotations["traefik.ingress.kubernetes.io/router.middlewares"], name)
		require.Len(t, ingress.Spec.TLS, 1, name)
		require.Len(t, ingress.Spec.Rules, 1, name)
		require.Len(t, ingress.Spec.Rules[0].HTTP.Paths, 1, name)
		path := ingress.Spec.Rules[0].HTTP.Paths[0]
		require.Equal(t, expected.path, path.Path, name)
		require.Equal(t, networkingv1.PathTypePrefix, *path.PathType, name)
		require.Equal(t, &networkingv1.IngressServiceBackend{Name: "builder", Port: networkingv1.ServiceBackendPort{Name: "http"}}, path.Backend.Service, name)
	}
	middlewares := ofKind(t, "Middleware")
	require.Len(t, middlewares, 2)
	for name, limit := range map[string]map[string]any{
		"builder-ratelimit": {"average": 100, "burst": 200}, "builder-agents-ratelimit": {"average": 1000, "burst": 2000},
	} {
		require.Equal(t, map[string]any{"rateLimit": limit}, middlewares[name]["spec"], name)
	}

	require.Equal(t, map[string]any{"forwardingTimeouts": map[string]any{"dialTimeout": "2s"}}, ofKind(t, "ServersTransport")["builder"]["spec"])
	require.Equal(t, "builder-builder@kubernetescrd",
		typed[corev1.Service](t, ofKind(t, "Service")["builder"]).Annotations["traefik.ingress.kubernetes.io/service.serverstransport"])
}

// Every name, selector and port number that points at another object of the example has its target there: the
// cluster says nothing where one does not, it only connects, permits or scrapes nothing.
func TestEveryReferenceOfTheExampleHasItsTarget(t *testing.T) {
	t.Parallel()
	set := only[appsv1.StatefulSet](t, "StatefulSet")
	pod := labels.Set(set.Spec.Template.Labels)
	environment := map[string]corev1.EnvVar{}
	for _, variable := range set.Spec.Template.Spec.Containers[0].Env {
		environment[variable.Name] = variable
	}
	ports := map[string]int32{}
	for _, port := range set.Spec.Template.Spec.Containers[0].Ports {
		ports[port.Name] = port.ContainerPort
	}
	selects := func(selector *metav1.LabelSelector, target labels.Set) bool {
		parsed, err := metav1.LabelSelectorAsSelector(selector)
		require.NoError(t, err)
		return parsed.Matches(target)
	}
	require.True(t, selects(set.Spec.Selector, pod), "the StatefulSet's pods")

	services := ofKind(t, "Service")
	clients := typed[corev1.Service](t, services[environment["LEADER_SERVICE"].Value])
	replicas := typed[corev1.Service](t, services[set.Spec.ServiceName])
	require.True(t, labels.SelectorFromSet(replicas.Spec.Selector).Matches(pod), "the governing Service's pods")
	require.EqualValues(t, ports["replicas"], replicas.Spec.Ports[0].Port)
	require.EqualValues(t, ports["http"], clients.Spec.Ports[0].TargetPort.IntValue())

	ingresses := ofKind(t, "Ingress")
	for name, document := range ingresses {
		ingress := typed[networkingv1.Ingress](t, document)
		backend := ingress.Spec.Rules[0].HTTP.Paths[0].Backend.Service
		require.Equal(t, clients.Name, backend.Name, name)
		require.Equal(t, clients.Spec.Ports[0].Name, backend.Port.Name, name)
		// Traefik names a custom resource <namespace>-<name>@kubernetescrd.
		prefix, suffix := clients.Namespace+"-", "@kubernetescrd"
		middleware := strings.TrimSuffix(strings.TrimPrefix(ingress.Annotations["traefik.ingress.kubernetes.io/router.middlewares"], prefix), suffix)
		require.Contains(t, ofKind(t, "Middleware"), middleware, name)
	}
	transport := clients.Annotations["traefik.ingress.kubernetes.io/service.serverstransport"]
	require.Contains(t, ofKind(t, "ServersTransport"), strings.TrimSuffix(strings.TrimPrefix(transport, clients.Namespace+"-"), "@kubernetescrd"))
	require.True(t, strings.HasPrefix(transport, clients.Namespace+"-"), transport)
	for name, document := range ingresses {
		annotation := typed[networkingv1.Ingress](t, document).Annotations["traefik.ingress.kubernetes.io/router.middlewares"]
		require.True(t, strings.HasPrefix(annotation, clients.Namespace+"-"), "%s: %s", name, annotation)
	}

	account := typed[corev1.ServiceAccount](t, ofKind(t, "ServiceAccount")[set.Spec.Template.Spec.ServiceAccountName])
	binding := only[rbacv1.RoleBinding](t, "RoleBinding")
	require.Equal(t, []rbacv1.Subject{{Kind: "ServiceAccount", Name: account.Name, Namespace: account.Namespace}}, binding.Subjects)
	role := only[rbacv1.Role](t, "Role")
	require.Equal(t, rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name}, binding.RoleRef)
	require.Equal(t, []string{clients.Name + "-leader"}, role.Rules[1].ResourceNames, "the slice the leader writes")
	require.Equal(t, []string{clients.Name}, role.Rules[2].ResourceNames)

	cluster := only[map[string]any](t, "Cluster")["metadata"].(map[string]any)["name"].(string) //nolint:forcetypeassert // a manifest
	require.Equal(t, cluster+"-app", environment["DATABASE_URL"].ValueFrom.SecretKeyRef.Name, "the secret the database's operator makes")

	monitor := ofKind(t, "PodMonitor")["builder"]["spec"].(map[string]any) //nolint:forcetypeassert // a manifest
	encoded, err := json.Marshal(monitor["selector"])
	require.NoError(t, err)
	var monitored metav1.LabelSelector
	require.NoError(t, json.Unmarshal(encoded, &monitored))
	require.True(t, selects(&monitored, pod), "the scraped pods")
	endpoint := monitor["podMetricsEndpoints"].([]any)[0].(map[string]any) //nolint:forcetypeassert // a manifest
	require.Contains(t, ports, endpoint["port"])

	// admits says that a rule of the policy lets the servers in at the port.
	policies := ofKind(t, "NetworkPolicy")
	admits := func(policy networkingv1.NetworkPolicy, port int32) bool {
		return slices.ContainsFunc(policy.Spec.Ingress, func(rule networkingv1.NetworkPolicyIngressRule) bool {
			return slices.ContainsFunc(rule.Ports, func(open networkingv1.NetworkPolicyPort) bool { return open.Port.IntValue() == int(port) }) &&
				slices.ContainsFunc(rule.From, func(from networkingv1.NetworkPolicyPeer) bool {
					return from.NamespaceSelector == nil && from.PodSelector != nil && selects(from.PodSelector, pod)
				})
		})
	}
	servers := typed[networkingv1.NetworkPolicy](t, policies["builder"])
	require.True(t, selects(&servers.Spec.PodSelector, pod), "the servers' policy")
	require.True(t, admits(servers, ports["replicas"]), "the standbys reach the leader")
	require.NotContains(t, []int32{clients.Spec.Ports[0].Port, int32(clients.Spec.Ports[0].TargetPort.IntValue())}, ports["replicas"], //nolint:gosec // G115: a port
		"the Service an Ingress names does not lead to the routes between replicas")
	for _, rule := range servers.Spec.Ingress {
		for _, open := range rule.Ports {
			require.Contains(t, slices.Collect(maps.Values(ports)), int32(open.Port.IntValue())) //nolint:gosec // G115: a port
		}
	}
	database := typed[networkingv1.NetworkPolicy](t, policies[cluster])
	require.True(t, selects(&database.Spec.PodSelector, labels.Set{"cnpg.io/cluster": cluster}), "the database's policy")
	require.True(t, admits(database, 5432), "the servers reach the database")
}
