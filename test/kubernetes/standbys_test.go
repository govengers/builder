//go:build kubernetes

package kubernetes_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	leaderless = 5 * time.Second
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
			// the standbys sign their requests under it (B166)
			"seal-keys": "suite:" + base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210")),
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
	told := i.timeline(t)
	watched := i.watchLeader(t)
	// deferred too: a case that fails in the disturbance or never settles is the one to be explained
	collect := sync.OnceValues(func() (time.Duration, time.Duration) {
		longest, total := watched()
		told()
		return longest, total
	})
	defer collect()
	disturb(t)
	i.settled(t)
	longest, total := collect()
	t.Logf("no leader for %s at the longest, %s in all, over %d changes of leader",
		longest.Round(100*time.Millisecond), total.Round(100*time.Millisecond), i.epoch(t)-before)
	assert.LessOrEqual(t, longest, leaderless, "the Service was without a leader for too long")
	require.Greater(t, i.epoch(t), before, "no other leadership came")
	require.Equal(t, 1, i.running(t), "the run ended before the new leader was there")
	select {
	case result := <-verdict:
		require.NoError(t, result.err, result.said)
		require.Zero(t, result.code, result.said)
	case <-time.After(8 * time.Minute):
		t.Fatal("the run did not end")
	}
}

// probe is one request to the Service's /api/ready: when it went, and whether its dial got a connection
// and the answer was the leader's.
type probe struct {
	sent             time.Time
	connected, leads bool
}

// observation is what a watch of the Service saw, from began to ended, the probes by when they went.
type observation struct {
	began, ended time.Time
	probes       []probe
}

// watchLeader asks the Service for a ready leader every 200 ms, each time on a connection of its own and
// without waiting for the one before, until the function it returns is called: that one answers the
// longest time no leader answered, and all such times together. A time still open then ends then.
func (i *installation) watchLeader(t *testing.T) func() (longest, total time.Duration) {
	watching, stop := context.WithCancel(t.Context())
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	ask := func() (made probe) {
		made.sent = time.Now()
		var connected atomic.Bool // the dial's own goroutine may say so after the request gave up
		traced := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{ConnectDone: func(_, _ string, err error) {
			if err == nil {
				connected.Store(true)
			}
		}})
		defer func() { made.connected = connected.Load() }()
		request, err := http.NewRequestWithContext(traced, http.MethodGet, i.url+"/api/ready", nil)
		if err != nil {
			return made
		}
		response, err := client.Do(request)
		if err != nil {
			return made
		}
		_ = response.Body.Close()
		made.leads = response.StatusCode == http.StatusOK
		return made
	}
	var probes []probe
	var mutex sync.Mutex
	var asking sync.WaitGroup
	began := time.Now()
	asking.Go(func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			asking.Go(func() {
				made := ask() // the stop ends none that is under way: its second tells what it met
				mutex.Lock()
				defer mutex.Unlock()
				probes = append(probes, made)
			})
			select {
			case <-watching.Done():
				return
			case <-ticker.C:
			}
		}
	})
	return func() (time.Duration, time.Duration) {
		stop()
		ended := time.Now()
		asking.Wait()
		slices.SortFunc(probes, func(one, other probe) int { return one.sent.Compare(other.sent) })
		seen := observation{began: began, ended: ended, probes: probes}
		refused, inAll := seen.gaps(t, "no connection", func(made probe) bool { return made.connected })
		t.Logf("no connection through the Service for %s at the longest, %s in all", refused.Round(100*time.Millisecond), inAll.Round(100*time.Millisecond))
		return seen.gaps(t, "no leader", func(made probe) bool { return made.leads })
	}
}

// gaps are the longest time between two probes that were answered as wanted with others between them, and
// all such times together; a time still open when the watch ended runs until then.
func (seen observation) gaps(t *testing.T, what string, answered func(probe) bool) (longest, total time.Duration) {
	last, missed := seen.began, false
	counted := func(until time.Time) {
		gap := until.Sub(last)
		longest, total = max(longest, gap), total+gap
		t.Logf("%s from %+.2fs to %+.2fs", what, last.Sub(seen.began).Seconds(), until.Sub(seen.began).Seconds())
	}
	for _, made := range seen.probes {
		if !answered(made) {
			missed = true
			continue
		}
		if missed {
			counted(made.sent)
		}
		last, missed = made.sent, false
	}
	if missed {
		counted(seen.ended)
	}
	return longest, total
}

// running is how many runs the record holds as running. The CLI's silence would prove nothing: it may
// still be connecting again, or reading the details of a run that ended.
func (i *installation) running(t *testing.T) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, i.url+"/api/v1/runs", nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+i.key)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
	var listed struct {
		Items []struct {
			State string `json:"state"`
		} `json:"items"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&listed))
	running := 0
	for _, run := range listed.Items {
		if run.State == "running" {
			running++
		}
	}
	return running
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

// isReady says what the pod's Ready condition does.
func isReady(pod corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(condition corev1.PodCondition) bool {
		return condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue
	})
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
				// the kubelet takes three probes to say so, and the rollout is to meet a pod that is said to be unready
				assert.False(collect, isReady(pod), "%s is still ready", pod.Name)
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
