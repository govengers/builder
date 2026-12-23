// Package manifests_test pins what the server's manifests in deploy/kubernetes promise (design B160 to
// B164): the cluster's suite applies them, this holds their settings where no cluster is.
package manifests_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
)

const (
	server  = "../../deploy/kubernetes/server/"
	example = "../../deploy/kubernetes/overlays/example-server/"
)

// documents are the file's YAML documents.
func documents(t *testing.T, file string) []map[string]any {
	t.Helper()
	content, err := os.ReadFile(file) //nolint:gosec // G304: a manifest of this repository
	require.NoError(t, err)
	decoder := yaml.NewDecoder(bytes.NewReader(content))
	var found []map[string]any
	for {
		var document map[string]any
		err := decoder.Decode(&document)
		if errors.Is(err, io.EOF) {
			return found
		}
		require.NoError(t, err, file)
		found = append(found, document)
	}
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

func only[T any](t *testing.T, file string) T {
	t.Helper()
	found := documents(t, file)
	require.Len(t, found, 1, file)
	return typed[T](t, found[0])
}

// The account does what the leader's address needs and nothing else.
func TestTheServersRole(t *testing.T) {
	t.Parallel()
	require.ElementsMatch(t, []rbacv1.PolicyRule{
		{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, Verbs: []string{"create", "list"}},
		{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, ResourceNames: []string{"builder-leader"}, Verbs: []string{"get", "update"}},
		{APIGroups: []string{""}, Resources: []string{"services"}, ResourceNames: []string{"builder"}, Verbs: []string{"get"}},
	}, only[rbacv1.Role](t, server+"role.yaml").Rules)
}

// Three servers on three nodes, probed so that a stall of the database or of a disk restarts none.
func TestTheServersStatefulSet(t *testing.T) {
	t.Parallel()
	set := only[appsv1.StatefulSet](t, server+"statefulset.yaml")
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
	found := documents(t, server+"services.yaml")
	require.Len(t, found, 2)
	clients := typed[corev1.Service](t, found[0])
	require.Equal(t, "builder", clients.Name)
	require.Empty(t, clients.Spec.Selector)
	require.Len(t, clients.Spec.Ports, 1)
}

// Every server's metrics are scraped often enough, under a job that is the installation's namespace,
// which the alert on a missing leader expects.
func TestTheExamplePodMonitor(t *testing.T) {
	t.Parallel()
	encoded, err := json.Marshal(documents(t, example+"podmonitor.yaml")[0]["spec"])
	require.NoError(t, err)
	require.JSONEq(t, `{"selector":{"matchLabels":{"app.kubernetes.io/name":"builder"}},"podMetricsEndpoints":[{"port":"metrics",
		"interval":"15s","relabelings":[{"sourceLabels":["__meta_kubernetes_namespace"],"targetLabel":"job"}]}]}`, string(encoded))
}

// The database acknowledges no commit without a second instance, and is restarted by nothing but its own
// failure.
func TestTheExampleDatabase(t *testing.T) {
	t.Parallel()
	spec := documents(t, example+"database.yaml")[0]["spec"].(map[string]any) //nolint:forcetypeassert // a manifest
	encoded, err := json.Marshal(spec)
	require.NoError(t, err)
	for name, expected := range map[string]any{
		"instances": float64(3), "enablePDB": true, "primaryUpdateMethod": "switchover", "failoverDelay": float64(0),
		"switchoverDelay": float64(15), "smartShutdownTimeout": float64(0),
		"probes": map[string]any{"liveness": map[string]any{"isolationCheck": map[string]any{"enabled": false}}},
	} {
		var values map[string]any
		require.NoError(t, json.Unmarshal(encoded, &values))
		require.Equal(t, expected, values[name], name)
	}
	postgresql := spec["postgresql"].(map[string]any) //nolint:forcetypeassert // a manifest
	require.Equal(t, map[string]any{"method": "any", "number": 1, "dataDurability": "required", "failoverQuorum": true}, postgresql["synchronous"])
	require.Equal(t, map[string]any{"max_wal_size": "2GB", "max_slot_wal_keep_size": "4GB"}, postgresql["parameters"])
}

// The policies limit what comes in and nothing that goes out, select no pod by accident, and name foreign
// pods so that an overlay's labels do not spoil the match.
func TestTheExamplePoliciesLimitOnlyWhatComesIn(t *testing.T) {
	t.Parallel()
	found := documents(t, example+"networkpolicy.yaml")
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
	for name, expected := range map[string][]int{"builder": {8080, 9090}, "builder-db": {5432, 8000, 9187}} {
		open := slices.Compact(slices.Sorted(slices.Values(ports[name])))
		require.Equal(t, expected, open, name)
	}
}
