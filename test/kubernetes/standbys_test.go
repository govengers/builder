//go:build kubernetes

package kubernetes_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	leaderSlice     = "builder-leader"
	epochAnnotation = "builder.govengers.github.io/leader-epoch"
	// nodePort is test/kubernetes/standbys/service.yaml's.
	nodePort = "30080"
	// takeover is what a change of leader may take, the node's drain included.
	takeover = 3 * time.Minute
	// leaderless is how long one change of leader may leave the Service without one.
	leaderless = 15 * time.Second
	// nextImage is the next release, which hack/kind-registry.sh builds: this tree with the one
	// migration nextMigration more.
	nextImage     = "kind-registry:5000/builder:ci-next"
	nextMigration = "99990"
)

// TestStandbys is the server with standbys from deploy/kubernetes on three nodes (design B160 to B164);
// BUILDER_KIND_STANDBYS says that the cluster is hack/kind-cluster-standbys.yaml's.
func TestStandbys(t *testing.T) {
	if os.Getenv("BUILDER_KIND_STANDBYS") == "" {
		t.Skip("BUILDER_KIND_STANDBYS is not set: these cases need a cluster of three nodes (just test-kubernetes-standbys)")
	}
	installed, registry := clusterInstallation(t)
	installed.kubectl(t, "create", "namespace", serverNamespace)
	installed.kubectl(t, "label", "namespace", serverNamespace, "pod-security.kubernetes.io/enforce=restricted")
	_, err := installed.client.CoreV1().Secrets(serverNamespace).Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "builder-server"},
		StringData: map[string]string{
			"database-url": "postgres://builder@postgres:5432/builder?sslmode=disable", "bootstrap-admin-key": installed.key,
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	installed.kubectl(t, "apply", "-k", "standbys")
	installed.kubectl(t, "--namespace", serverNamespace, "rollout", "status", "deployment/postgres", "--timeout=5m")

	t.Run("the account may do what its Role says and nothing else", installed.mayItsRoleAlone)
	t.Run("each server has a node of its own", installed.onNodesOfTheirOwn)

	installed.settled(t)
	installed.url = "http://" + installed.controlPlane(t) + ":" + nodePort
	// the node whose drain is not part of the suite: the agent's disk and the run's sandbox are there
	installed.agentNode = "node-role.kubernetes.io/control-plane"
	installed.judges(t, "http://builder."+serverNamespace+".svc:8080", registry)
	directory := t.TempDir()
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", directory).CombinedOutput()
	require.NoError(t, err, string(output))

	for _, disturbed := range []struct {
		name    string
		disturb func(t *testing.T)
	}{
		{"the leader's pod is deleted during a run", installed.deleteLeader},
		{"a rolling update to the next release during a run", installed.upgrade},
		{"the leader's node is drained during a run", installed.drainLeader},
	} {
		t.Run(disturbed.name, func(t *testing.T) {
			installed.greenThrough(t, directory, disturbed.disturb)
			installed.settled(t)
		})
	}
	t.Run("an update replaces standbys that may not lead", installed.updatesTheUnready)
	t.Run("an older database leads again once the slice is deleted", func(t *testing.T) { installed.restored(t, directory) })
}

// mayItsRoleAlone asks the API server what the server's account may do in its namespace, as
// `kubectl auth can-i --list` does, and takes off what an account without any binding may.
func (i *installation) mayItsRoleAlone(t *testing.T) {
	rules := func(account string) []authorizationv1.ResourceRule {
		config := rest.CopyConfig(kindCluster(t))
		config.Impersonate = rest.ImpersonationConfig{
			UserName: "system:serviceaccount:" + serverNamespace + ":" + account,
			Groups:   []string{"system:serviceaccounts", "system:serviceaccounts:" + serverNamespace, "system:authenticated"},
		}
		client, err := kubernetes.NewForConfig(config)
		require.NoError(t, err)
		review, err := client.AuthorizationV1().SelfSubjectRulesReviews().Create(t.Context(),
			&authorizationv1.SelfSubjectRulesReview{Spec: authorizationv1.SelfSubjectRulesReviewSpec{Namespace: serverNamespace}}, metav1.CreateOptions{})
		require.NoError(t, err)
		require.False(t, review.Status.Incomplete, review.Status.EvaluationError)
		return review.Status.ResourceRules
	}
	unbound := rules("bound-to-nothing")
	granted := slices.DeleteFunc(rules("builder"), func(rule authorizationv1.ResourceRule) bool {
		return slices.ContainsFunc(unbound, func(other authorizationv1.ResourceRule) bool { return assert.ObjectsAreEqual(other, rule) })
	})
	require.ElementsMatch(t, []authorizationv1.ResourceRule{
		{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, Verbs: []string{"create", "list"}},
		{APIGroups: []string{"discovery.k8s.io"}, Resources: []string{"endpointslices"}, ResourceNames: []string{leaderSlice}, Verbs: []string{"get", "update"}},
		{APIGroups: []string{""}, Resources: []string{"services"}, ResourceNames: []string{"builder"}, Verbs: []string{"get"}},
	}, granted)
}

// servers are the server's pods.
func (i *installation) servers(ctx context.Context) ([]corev1.Pod, error) {
	listed, err := i.client.CoreV1().Pods(serverNamespace).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/name=builder"})
	if err != nil {
		return nil, err
	}
	return listed.Items, nil
}

// onNodesOfTheirOwn waits for the three servers to be given a node each.
func (i *installation) onNodesOfTheirOwn(t *testing.T) {
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		pods, err := i.servers(t.Context())
		assert.NoError(collect, err)
		nodes := map[string]bool{}
		for _, pod := range pods {
			if pod.Spec.NodeName != "" {
				nodes[pod.Spec.NodeName] = true
			}
		}
		assert.Len(collect, nodes, 3)
	}, 3*time.Minute, time.Second)
}

// answers says whether the server's pod answers route with success.
func (i *installation) answers(ctx context.Context, pod, route string) bool {
	_, err := i.client.CoreV1().Pods(serverNamespace).ProxyGet("http", pod, "8080", route, nil).DoRaw(ctx)
	return err == nil
}

// errNotOneLeader says that no server or several answer as leader.
var errNotOneLeader = errors.New("not one server is ready to lead")

// leader is the one server that is ready to lead.
func (i *installation) leader(ctx context.Context) (*corev1.Pod, error) {
	pods, err := i.servers(ctx)
	if err != nil {
		return nil, err
	}
	var leading []*corev1.Pod
	for index := range pods {
		if i.answers(ctx, pods[index].Name, "/api/ready") {
			leading = append(leading, &pods[index])
		}
	}
	if len(leading) != 1 {
		return nil, fmt.Errorf("%w: %d are", errNotOneLeader, len(leading))
	}
	return leading[0], nil
}

// named are the addresses the leader's slice holds.
func (i *installation) named(ctx context.Context) ([]string, error) {
	slice, err := i.client.DiscoveryV1().EndpointSlices(serverNamespace).Get(ctx, leaderSlice, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	var addresses []string
	for _, endpoint := range slice.Endpoints {
		addresses = append(addresses, endpoint.Addresses...)
	}
	return addresses, nil
}

// settled waits until one server leads, all three are warm or leading, and the slice names the leader.
func (i *installation) settled(t *testing.T) *corev1.Pod {
	t.Helper()
	var found *corev1.Pod
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		leader, err := i.leader(t.Context())
		if !assert.NoError(collect, err) {
			return
		}
		pods, err := i.servers(t.Context())
		assert.NoError(collect, err)
		assert.Len(collect, pods, 3)
		for _, pod := range pods {
			assert.True(collect, i.answers(t.Context(), pod.Name, "/api/standby"), "%s leads or is warm", pod.Name)
		}
		named, err := i.named(t.Context())
		assert.NoError(collect, err)
		assert.Equal(collect, []string{leader.Status.PodIP}, named)
		found = leader
	}, takeover, 2*time.Second)
	return found
}

// controlPlane is the address of the node the suite never drains.
func (i *installation) controlPlane(t *testing.T) string {
	t.Helper()
	nodes, err := i.client.CoreV1().Nodes().List(t.Context(), metav1.ListOptions{LabelSelector: "node-role.kubernetes.io/control-plane"})
	require.NoError(t, err)
	require.Len(t, nodes.Items, 1)
	for _, address := range nodes.Items[0].Status.Addresses {
		if address.Type == corev1.NodeInternalIP {
			return address.Address
		}
	}
	t.Fatal("the control plane's node has no internal address")
	return ""
}

// outlasting is how long a disturbed run's job takes: longer than the slowest rolling update, so that
// the run is still open when the new leader is there.
const outlasting = "sleep 180; echo lived"

// greenThrough runs a check, disturbs the installation while its sandbox runs, and requires it green,
// with a new leader that was there before the verdict and no longer than leaderless without one.
func (i *installation) greenThrough(t *testing.T, directory string, disturb func(t *testing.T)) {
	t.Helper()
	earlier, err := i.sandboxes(t.Context(), false)
	require.NoError(t, err)
	type ended struct {
		code int
		said string
		err  error
	}
	verdict := make(chan ended, 1)
	go func() {
		code, said, err := i.run(t.Context(), directory, outlasting)
		verdict <- ended{code, said, err}
	}()
	i.started(t, earlier)
	before := i.epoch(t)
	watched := i.watchLeader(t.Context())
	disturb(t)
	i.settled(t)
	longest, total := watched()
	t.Logf("no leader for %s at the longest, %s in all, over %d changes of leader",
		longest.Round(100*time.Millisecond), total.Round(100*time.Millisecond), i.epoch(t)-before)
	assert.LessOrEqual(t, longest, leaderless, "the Service was without a leader for too long")
	require.Greater(t, i.epoch(t), before, "no other leadership came")
	require.Empty(t, verdict, "the run ended before the new leader was there")
	select {
	case result := <-verdict:
		require.NoError(t, result.err, result.said)
		require.Zero(t, result.code, result.said)
	case <-time.After(8 * time.Minute):
		t.Fatal("the run did not end")
	}
}

// watchLeader asks the Service for a ready leader, each time on a connection of its own, until the function
// it returns is called: that one answers the longest time none answered, and all such times together.
func (i *installation) watchLeader(ctx context.Context) func() (longest, total time.Duration) {
	ctx, stop := context.WithCancel(ctx)
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	ready := func() bool {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, i.url+"/api/ready", nil)
		if err != nil {
			return false
		}
		response, err := client.Do(request)
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	}
	var longest, total time.Duration
	done := make(chan struct{})
	go func() {
		defer close(done)
		answered, missed := time.Now(), false
		count := func() {
			gap := time.Since(answered)
			longest, total = max(longest, gap), total+gap
		}
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			switch {
			case ready():
				if missed {
					count()
				}
				answered, missed = time.Now(), false
			case ctx.Err() == nil:
				missed = true
			}
			select {
			case <-ctx.Done():
				if missed {
					count()
				}
				return
			case <-ticker.C:
			}
		}
	}()
	return func() (time.Duration, time.Duration) {
		stop()
		<-done
		return longest, total
	}
}

// epoch is the leadership's, as the leader's slice says it.
func (i *installation) epoch(t *testing.T) int64 {
	t.Helper()
	slice, err := i.client.DiscoveryV1().EndpointSlices(serverNamespace).Get(t.Context(), leaderSlice, metav1.GetOptions{})
	require.NoError(t, err)
	epoch, err := strconv.ParseInt(slice.Annotations[epochAnnotation], 10, 64)
	require.NoError(t, err)
	return epoch
}

// restarts is how often the servers' containers were started again, all together.
func (i *installation) restarts(ctx context.Context) (int32, error) {
	pods, err := i.servers(ctx)
	var restarts int32
	for _, pod := range pods {
		for _, status := range pod.Status.ContainerStatuses {
			restarts += status.RestartCount
		}
	}
	return restarts, err
}

// deleteLeader deletes the leader's pod and waits for another pod or a new one to lead.
func (i *installation) deleteLeader(t *testing.T) {
	leader := i.settled(t)
	former := leader.UID
	i.kubectl(t, "--namespace", serverNamespace, "delete", "pod", leader.Name)
	require.NotEqual(t, former, i.settled(t).UID)
}

// upgrade is a rolling update of all three to the next release while this one leads, which waits for no
// old pod to be ready: the next one's standbys report into the older schema, and the first of them to
// lead migrates it.
func (i *installation) upgrade(t *testing.T) {
	i.kubectl(t, "--namespace", serverNamespace, "set", "image", "statefulset/builder", "server="+nextImage)
	i.kubectl(t, "--namespace", serverNamespace, "rollout", "status", "statefulset/builder", "--timeout=8m")
	i.settled(t)
	require.Equal(t, "1", i.query(t.Context(), t,
		"SELECT count(*) FROM goose_db_version WHERE version_id = "+nextMigration), "the next release did not lead")
}

// updatesTheUnready stands for a release the database was migrated past: the standbys are not ready, and
// a rolling update replaces such a pod all the same.
func (i *installation) updatesTheUnready(t *testing.T) {
	leader := i.settled(t)
	const migrate = "INSERT INTO goose_db_version (version_id, is_applied) VALUES (99999, true)"
	const undo = "DELETE FROM goose_db_version WHERE version_id = 99999"
	// builder-2 is replaced first: it must be a standby here
	for range 6 {
		if leader = i.settled(t); leader.Name != "builder-2" {
			break
		}
		i.kubectl(t, "--namespace", serverNamespace, "delete", "pod", leader.Name)
	}
	require.NotEqual(t, "builder-2", leader.Name)
	i.query(t.Context(), t, migrate)
	migrated := true
	t.Cleanup(func() {
		if migrated { // the test's context is over by now
			i.query(context.WithoutCancel(t.Context()), t, undo)
		}
	})
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		pods, err := i.servers(t.Context())
		assert.NoError(collect, err)
		for _, pod := range pods {
			if pod.UID != leader.UID {
				assert.False(collect, i.answers(t.Context(), pod.Name, "/api/standby"), "%s is warm", pod.Name)
			}
		}
	}, takeover, 2*time.Second)

	// the highest ordinal is replaced first
	replaced := func() types.UID {
		pod, err := i.client.CoreV1().Pods(serverNamespace).Get(t.Context(), "builder-2", metav1.GetOptions{})
		if err != nil {
			return ""
		}
		return pod.UID
	}
	former := replaced()
	i.kubectl(t, "--namespace", serverNamespace, "rollout", "restart", "statefulset/builder")
	require.Eventually(t, func() bool { now := replaced(); return now != "" && now != former }, takeover, 2*time.Second)

	i.query(t.Context(), t, undo)
	migrated = false
	i.kubectl(t, "--namespace", serverNamespace, "rollout", "status", "statefulset/builder", "--timeout=8m")
	i.settled(t)
}

// query runs a statement in the suite's database and answers what it returned.
func (i *installation) query(ctx context.Context, t *testing.T, statement string) string {
	t.Helper()
	output, err := exec.CommandContext(ctx, "kubectl", "--kubeconfig", i.kubeconfig, "--namespace", serverNamespace,
		"exec", "deployment/postgres", "--", "psql", "-U", "builder", "-d", "builder", "-v", "ON_ERROR_STOP=1", "-tA", "-c", statement).CombinedOutput()
	require.NoError(t, err, "%s: %s", statement, output)
	return strings.TrimSpace(string(output))
}

// drainLeader drains the node the leader is on, never the control plane's, which holds the database: a
// leader there is deleted until another server leads. The drain is not refused.
func (i *installation) drainLeader(t *testing.T) {
	var node string
	for range 6 {
		leader := i.settled(t)
		host, err := i.client.CoreV1().Nodes().Get(t.Context(), leader.Spec.NodeName, metav1.GetOptions{})
		require.NoError(t, err)
		if _, controlPlane := host.Labels["node-role.kubernetes.io/control-plane"]; !controlPlane {
			node = host.Name
			break
		}
		i.kubectl(t, "--namespace", serverNamespace, "delete", "pod", leader.Name)
	}
	require.NotEmpty(t, node, "no server off the control plane's node came to lead")
	t.Cleanup(func() {
		// the test's context is over by now
		output, err := exec.CommandContext(context.WithoutCancel(t.Context()), "kubectl", "--kubeconfig", i.kubeconfig, "uncordon", node).CombinedOutput()
		assert.NoError(t, err, string(output))
	})
	i.kubectl(t, "drain", node, "--ignore-daemonsets", "--delete-emptydir-data", "--timeout=3m")
	// The drained server's disk is that node's: it comes back only once the node takes pods again, which
	// is once another server leads.
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		leader, err := i.leader(t.Context())
		if assert.NoError(collect, err) {
			assert.NotEqual(collect, node, leader.Spec.NodeName)
		}
	}, takeover, 2*time.Second)
	i.kubectl(t, "uncordon", node)
}

// restored stands for a database restored to an earlier state by a slice far ahead of it: no server writes
// itself in until all are stopped, the slice is deleted and they are started again.
func (i *installation) restored(t *testing.T, directory string) {
	before, err := i.restarts(t.Context())
	require.NoError(t, err)
	i.kubectl(t, "--namespace", serverNamespace, "annotate", "--overwrite", "endpointslice", leaderSlice,
		epochAnnotation+"=1000000")
	// Each server that comes to lead finds the higher epoch and ends: again and again.
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		now, err := i.restarts(t.Context())
		assert.NoError(collect, err)
		assert.GreaterOrEqual(collect, now, before+2)
	}, 2*takeover, 2*time.Second)
	require.EqualValues(t, 1000000, i.epoch(t), "a server wrote itself past a higher epoch")

	i.kubectl(t, "--namespace", serverNamespace, "scale", "statefulset/builder", "--replicas=0")
	i.kubectl(t, "--namespace", serverNamespace, "wait", "--for=delete", "pod", "-l", "app.kubernetes.io/name=builder", "--timeout=5m")
	i.kubectl(t, "--namespace", serverNamespace, "delete", "endpointslice", leaderSlice)
	i.kubectl(t, "--namespace", serverNamespace, "scale", "statefulset/builder", "--replicas=3")
	i.settled(t)
	code, said, err := i.run(t.Context(), directory, "echo again")
	require.NoError(t, err, said)
	require.Zero(t, code, said)
}
