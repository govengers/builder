//go:build kubernetes

package kubernetes_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	serverNamespace = "builder-server"
	agentNamespace  = "builder-agents"
	agentPod        = "builder-agent-0"
	// sandboxPods selects what the agent made: every sandbox's pod carries its network's label.
	sandboxPods = "builder.network"
)

// installation is a server and an agent in the kind cluster, and what drives them from outside.
type installation struct {
	client     *kubernetes.Clientset
	kubeconfig string
	cli        string
	url        string
	key        string
	// project is the one `run` judges trees of
	project string
	// agentNode, where set, is the label of the node the agent stays on: its disk is that node's.
	agentNode string
}

// kubectl runs kubectl against the suite's cluster alone.
func (i *installation) kubectl(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "kubectl", append([]string{"--kubeconfig", i.kubeconfig}, arguments...)...).CombinedOutput() //nolint:gosec // G702: the suite's own arguments
	require.NoError(t, err, "kubectl %s: %s", strings.Join(arguments, " "), output)
	return string(output)
}

// secret puts a key into a secret through the API, so that it is in no command's arguments and no
// failed command's message.
func (i *installation) secret(t *testing.T, namespace, name, key string) {
	t.Helper()
	_, err := i.client.CoreV1().Secrets(namespace).Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name}, StringData: map[string]string{"key": key},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
}

// post sends the server a request with the bootstrap key and reads its answer of status 201.
func (i *installation) post(t *testing.T, route string, body, into any) {
	t.Helper()
	encoded, err := json.Marshal(body)
	require.NoError(t, err)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, i.url+"/api/v1/"+route, bytes.NewReader(encoded))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+i.key)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, response.StatusCode, string(answer))
	if into != nil {
		require.NoError(t, json.Unmarshal(answer, into))
	}
}

// runtimes are the runtimes the server's list names of its agents.
func (i *installation) runtimes(t *testing.T) []string {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, i.url+"/api/v1/agents", nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+i.key)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	require.Equal(t, http.StatusOK, response.StatusCode)
	var listed struct {
		Items []struct {
			Runtime string `json:"runtime"`
		} `json:"items"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&listed))
	runtimes := make([]string, 0, len(listed.Items))
	for _, agent := range listed.Items {
		runtimes = append(runtimes, agent.Runtime)
	}
	return runtimes
}

// forward makes the server reachable on a port of the loopback until the test ends.
func (i *installation) forward(t *testing.T) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().(*net.TCPAddr)
	require.NoError(t, listener.Close())
	forwarding := exec.CommandContext(t.Context(), "kubectl", "--kubeconfig", i.kubeconfig, "--namespace", serverNamespace,
		"port-forward", "service/server", fmt.Sprintf("%d:8080", address.Port))
	require.NoError(t, forwarding.Start())
	t.Cleanup(func() { _ = forwarding.Wait() }) // the test's context ends it
	i.url = "http://" + address.String()
	require.Eventually(t, func() bool {
		connection, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", address.String())
		return err == nil && connection.Close() == nil
	}, time.Minute, time.Second)
}

// run judges a tree whose check.sh is script and answers the CLI's exit code and output.
func (i *installation) run(ctx context.Context, directory, script string) (int, string, error) {
	if err := os.WriteFile(filepath.Join(directory, "check.sh"), []byte(script+"\n"), 0o600); err != nil {
		return 0, "", err
	}
	command := exec.CommandContext(ctx, i.cli, "run", "--fresh", "check") // the same tree again must execute, not be answered
	command.Dir = directory
	command.Env = append(os.Environ(), "BUILDER_URL="+i.url, "BUILDER_API_KEY="+i.key, "BUILDER_PROJECT="+i.project)
	output, err := command.CombinedOutput()
	var exited *exec.ExitError
	if errors.As(err, &exited) {
		return exited.ExitCode(), string(output), nil
	}
	return 0, string(output), err
}

// started waits for the one sandbox that runs and is not among earlier.
func (i *installation) started(t *testing.T, earlier []types.UID) types.UID {
	t.Helper()
	var found types.UID
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		running, err := i.sandboxes(t.Context(), true)
		assert.NoError(collect, err)
		fresh := slices.DeleteFunc(running, func(uid types.UID) bool { return slices.Contains(earlier, uid) })
		if assert.Len(collect, fresh, 1) {
			found = fresh[0]
		}
	}, 3*time.Minute, time.Second)
	return found
}

// sandboxes are the UIDs of the agent's sandboxes, of those that run when running is set.
func (i *installation) sandboxes(ctx context.Context, running bool) ([]types.UID, error) {
	options := metav1.ListOptions{LabelSelector: sandboxPods}
	if running {
		options.FieldSelector = "status.phase=Running"
	}
	listed, err := i.client.CoreV1().Pods(agentNamespace).List(ctx, options)
	if err != nil {
		return nil, err
	}
	found := make([]types.UID, 0, len(listed.Items))
	for _, pod := range listed.Items {
		found = append(found, pod.UID)
	}
	return found, nil
}

// ready waits for the agent's pod to pass its readiness, which it does only after its start check.
func (i *installation) ready(t *testing.T) {
	t.Helper()
	i.kubectl(t, "--namespace", agentNamespace, "rollout", "status", "statefulset/builder-agent", "--timeout=8m")
}

// clusterInstallation is the kind cluster of this run with a fresh key, nothing installed yet, and the
// address its pods reach the cluster's registry at.
func clusterInstallation(t *testing.T) (installed *installation, registry string) {
	t.Helper()
	registry = os.Getenv("BUILDER_KIND_REGISTRY_ADDRESS")
	if registry == "" {
		t.Skip("BUILDER_KIND_REGISTRY_ADDRESS names no registry of a kind cluster with this build's images")
	}
	client, err := kubernetes.NewForConfig(kindCluster(t))
	require.NoError(t, err)
	random := make([]byte, 32)
	_, _ = rand.Read(random)
	return &installation{
		client: client, kubeconfig: os.Getenv("BUILDER_KIND_KUBECONFIG"), cli: os.Getenv("BUILDER_KIND_CLI"), project: "demo", key: fmt.Sprintf("%x", random),
	}, registry
}

// install brings up the server, PostgreSQL and the agent from deploy/kubernetes, and the project.
func install(t *testing.T) *installation {
	t.Helper()
	installed, registry := clusterInstallation(t)
	installed.kubectl(t, "create", "namespace", serverNamespace)
	installed.secret(t, serverNamespace, "builder-server", installed.key)
	installed.kubectl(t, "apply", "-f", "server.yaml")
	installed.kubectl(t, "--namespace", serverNamespace, "rollout", "status", "deployment/server", "--timeout=5m")
	installed.forward(t)
	installed.judges(t, "http://server."+serverNamespace+".svc:8080", registry)
	return installed
}

// judges makes the project demo and an agent that reaches the server at inside, from deploy/kubernetes'
// base, and waits for it; registry is the address its pods reach the cluster's registry at.
func (i *installation) judges(t *testing.T, inside, registry string) {
	t.Helper()
	var issued struct {
		Key string `json:"key"`
	}
	i.post(t, "keys", map[string]any{"name": "agent-1", "role": "agent"}, &issued)
	i.post(t, "projects", map[string]any{
		"name": "demo", "image": "kind-registry:5000/sandbox:ci",
		"recipes": []map[string]any{{"name": "check", "command": []string{"sh", "check.sh"}, "timeoutSeconds": 600, "kind": "check"}},
	}, nil)

	i.kubectl(t, "create", "namespace", agentNamespace)
	i.kubectl(t, "label", "namespace", agentNamespace, "pod-security.kubernetes.io/enforce=restricted")
	i.kubectl(t, "--namespace", agentNamespace, "create", "configmap", "registry-ca", "--from-file=ca.crt="+os.Getenv("BUILDER_KIND_REGISTRY_CA"))
	i.secret(t, agentNamespace, "builder-agent-key", issued.Key)
	i.kubectl(t, "apply", "-k", "agent")
	node := map[string]string{}
	if i.agentNode != "" {
		node[i.agentNode] = ""
	}
	selector, err := json.Marshal(node)
	require.NoError(t, err)
	patch := fmt.Sprintf(`{"spec":{"replicas":1,"template":{"spec":{"nodeSelector":%s,"hostAliases":[{"ip":%q,"hostnames":["kind-registry"]}],`+
		`"containers":[{"name":"agent","env":[{"name":"BUILDER_URL","value":%q}]}]}}}}`, selector, registry, inside)
	_, err = i.client.AppsV1().StatefulSets(agentNamespace).Patch(t.Context(), "builder-agent", types.StrategicMergePatchType,
		[]byte(patch), metav1.PatchOptions{})
	require.NoError(t, err)
	i.ready(t)
}

// The agent of the manifests in a cluster (B156): its start check passes under the restricted
// level with only its Role, a run is green, red, or errored for memory and never red, and a
// deleted agent leaves its run errored and no sandbox behind, after which the next one works.
// homeScript judges a sandbox's home: a mount of its own, holding the image's file and link, and
// nothing an earlier run wrote.
const homeScript = `set -e
grep -q " $HOME " /proc/self/mountinfo
test "$(cat "$HOME/shipped")" = from-the-image
test "$(readlink "$HOME/link")" = /tmp/linked
test ! -e "$HOME/pipe"
test ! -e "$HOME/written"
echo x >"$HOME/written"
echo "home is the claim's"`

func TestAnAgentInTheClusterJudgesRuns(t *testing.T) {
	installed := install(t)
	require.Equal(t, []string{"kubernetes"}, installed.runtimes(t), "the hello names the runtime (B150)")
	directory := t.TempDir()
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", directory).CombinedOutput()
	require.NoError(t, err, string(output))

	for _, run := range []struct {
		script string
		code   int
		says   string
	}{
		{script: "echo judged; exit 0", code: 0, says: "judged"},
		{script: "echo broken; exit 1", code: 1, says: "broken"},
		// B178: the home is the claim's, with what the image ships there, and new for every run
		{script: homeScript, code: 0, says: "home is the claim's"},
		{script: homeScript, code: 0, says: "home is the claim's"},
	} {
		code, said, err := installed.run(t.Context(), directory, run.script)
		require.NoError(t, err, said)
		require.Equal(t, run.code, code, "%s: %s", run.script, said)
		require.Contains(t, said, run.says)
	}
	// what the home's copy left out reaches the agent as the init container's termination message,
	// which only a kubelet writes (B178)
	require.Contains(t, installed.kubectl(t, "--namespace", agentNamespace, "logs", agentPod), `the first of them [\"pipe\"]`)

	// a kill for memory is errored whether or not the runtime says why (memoryAttempts)
	var said string
	for range memoryAttempts {
		var code int
		code, said, err = installed.run(t.Context(), directory, "exec tail /dev/zero")
		require.NoError(t, err, said)
		require.Equal(t, 2, code, said)
		if !strings.Contains(said, "the runner ended") {
			break
		}
		t.Log("the run ended with no word of the memory kill")
	}
	require.Contains(t, said, "killed for memory")

	// B157; a case of its own, so a cluster that does not enforce policies still shows the rest
	t.Run("the network wall", func(t *testing.T) { installed.walled(t, directory) })

	type ended struct {
		code int
		said string
		err  error
	}
	// an earlier run's sandbox may still be there: its verdict comes before its removal
	earlier, err := installed.sandboxes(t.Context(), false)
	require.NoError(t, err)
	interrupted := make(chan ended, 1)
	go func() {
		code, said, err := installed.run(t.Context(), directory, "sleep 500")
		interrupted <- ended{code, said, err}
	}()
	interruptedSandbox := installed.started(t, earlier)
	installed.kubectl(t, "--namespace", agentNamespace, "delete", "pod", agentPod)
	// the two minutes count from the deletion, so the sandbox is looked for before the verdict
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		left, err := installed.sandboxes(t.Context(), false)
		assert.NoError(collect, err)
		assert.NotContains(collect, left, interruptedSandbox)
	}, 2*time.Minute, 2*time.Second)
	select {
	case result := <-interrupted:
		require.NoError(t, result.err, result.said)
		require.Equal(t, 2, result.code, result.said)
	case <-time.After(5 * time.Minute):
		t.Fatal("the run did not end after the agent's pod was deleted")
	}

	installed.ready(t)
	code, said, err := installed.run(t.Context(), directory, "echo again")
	require.NoError(t, err, said)
	require.Zero(t, code, said)

	t.Run("the files of parts reach the closing part", installed.closesOverParts)
	t.Run("a drained agent ends its run first", installed.drains)
}

// enforcesPolicies asks the cluster, with a pod and a policy of the test's own, whether a
// NetworkPolicy stops anything here: a pod reaches the server, one that a policy denies every
// egress stops reaching it. Without that, what a sandbox reaches says nothing about the manifests.
func (i *installation) enforcesPolicies(t *testing.T) bool {
	t.Helper()
	const probing = "builder-wall"
	server, err := i.client.CoreV1().Services(serverNamespace).Get(t.Context(), "server", metav1.GetOptions{})
	require.NoError(t, err)
	reach := "nc -w 3 " + server.Spec.ClusterIP + " 8080 </dev/null >/dev/null" // an address: a denied pod has no DNS
	_, err = i.client.CoreV1().Namespaces().Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: probing}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = i.client.NetworkingV1().NetworkPolicies(probing).Create(t.Context(), &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "deny"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"wall": "denied"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	ends := func(name, script string) corev1.PodPhase {
		_, err := i.client.CoreV1().Pods(probing).Create(t.Context(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"wall": name}},
			Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{
				{Name: "probe", Image: "kind-registry:5000/sandbox:ci", Command: []string{"sh", "-c", script}},
			}},
		}, metav1.CreateOptions{})
		require.NoError(t, err)
		var phase corev1.PodPhase
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			pod, err := i.client.CoreV1().Pods(probing).Get(t.Context(), name, metav1.GetOptions{})
			if assert.NoError(collect, err) {
				phase = pod.Status.Phase
				assert.Contains(collect, []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed}, phase)
			}
		}, 3*time.Minute, time.Second)
		return phase
	}
	require.Equal(t, corev1.PodSucceeded, ends("open", reach), "a pod under no policy reaches the server")
	return ends("denied", "for n in $(seq 10); do "+reach+" || exit 0; sleep 3; done; exit 1") == corev1.PodSucceeded
}

// walled judges a run that asks what its sandbox reaches (B157): the cluster's DNS answers, a pod
// of another namespace does not. That pod, the server, is in the pod network, so a policy can keep
// it from the sandbox also on a cluster of one node, whose node itself it never can. It is asked
// again and again, since a policy reaches a new pod's rules some moments after its start; each
// answer says from where and when, and after five seconds the wall has to stand.
func (i *installation) walled(t *testing.T, directory string) {
	if !i.enforcesPolicies(t) {
		const unenforced = "this cluster enforces no NetworkPolicy: a pod under one that denies all egress still reached the server after 30 s"
		// in CI the suite is the only proof of the wall, so a skip there would read as proven
		require.NotEqual(t, "true", os.Getenv("CI"), unenforced)
		t.Skip(unenforced + ": the wall is not proven here")
	}
	code, said, err := i.run(t.Context(), directory, `name=server.builder-server.svc.cluster.local
resolver=kube-dns.kube-system.svc.cluster.local
from=$(hostname -i)
echo "from $from as $(id)"
sed 's/^/resolv.conf: /' /etc/resolv.conf
lookup() { nslookup "$1" 2>&1 | awk '/^Name:/ {named=1} named && /^Address/ {print $NF; exit}'; }
# try HOST PORT says what nc made of it, its exit code and seconds, and succeeds once connected
try() {
	tried=$(date +%s)
	code=0
	said=$(nc -v -w 3 "$1" "$2" </dev/null 2>&1) || code=$?
	echo "nc $1:$2 from $from: exit $code after $(($(date +%s) - tried))s: $said"
	return "$code"
}
broken() { echo "the probe itself does not work: $*"; exit 1; }
resolved=$(lookup "$resolver")
address=$(lookup "$name")
test -n "$resolved" && test -n "$address" || broken "nslookup names no address: DNS '$resolved', server '$address'"
echo "$resolver is $resolved, $name is $address"
# the control: what the policy allows is reached the way the server is asked, or "closed" says nothing
try "$resolved" 53 || broken "the DNS, which the policy allows, is not reached by its address"
# a sandbox has no search domain, so a name is asked as it is (B151): by name the same machines
grep -q '^search' /etc/resolv.conf && { echo "the sandbox has search domains"; exit 1; }
grep -q '^options.*ndots:1' /etc/resolv.conf || { echo "the sandbox's ndots is not 1"; exit 1; }
try "$resolver" 53 || { echo "the DNS is not reached by name"; exit 1; }
try "$name" 8080 || true
case "$said" in
*"($address:8080)"*) ;;
*) echo "the server's name was asked as another one"; exit 1 ;;
esac
# the DNS over TCP with a real query (an A record of kubernetes.default.svc.cluster.local, its length
# before it), counted by the answer's bytes
bytes=$( (printf '\000\066\022\064\001\000\000\001\000\000\000\000\000\000\012kubernetes\007default\003svc\007cluster\005local\000\000\001\000\001'; sleep 2) | nc -w 3 "$resolved" 53 | wc -c)
echo "DNS over TCP from $from: $bytes bytes answered"
began=$(date +%s)
open=0
for pause in 0 1 2 2 5 10; do
	sleep "$pause"
	age=$(($(date +%s) - began))
	if try "$address" 8080; then
		open=$age
		echo "reached $name ($address:8080), ${age}s into the asking"
		continue
	fi
	# closed is refused, on which busybox says nothing, or timed out, and nothing else: the probe
	# before showed the server listening, so a refusal was made for it
	case "$said" in
	"" | *"timed out"* | *[Rr]efused*) echo "closed: $name ($address:8080), ${age}s into the asking" ;;
	*) broken "neither refused nor timed out" ;;
	esac
done
try "$resolved" 53 || broken "the DNS by address was reached before and is not now"
test "$open" -lt 5 || { echo "the server was reached"; exit 1; }
test "$bytes" -gt 0 || { echo "the DNS does not answer on TCP 53"; exit 1; }
echo walled`)
	require.NoError(t, err, said)
	t.Log(said) // when the wall closed, also where it held in time
	require.Zero(t, code, said)
	require.Contains(t, said, "walled")
}
