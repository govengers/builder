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
	command := exec.CommandContext(ctx, i.cli, "run", "check")
	command.Dir = directory
	command.Env = append(os.Environ(), "BUILDER_URL="+i.url, "BUILDER_API_KEY="+i.key, "BUILDER_PROJECT="+i.project)
	output, err := command.CombinedOutput()
	var exited *exec.ExitError
	if errors.As(err, &exited) {
		return exited.ExitCode(), string(output), nil
	}
	return 0, string(output), err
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

// install brings up the server, PostgreSQL and the agent from deploy/kubernetes, and the project.
func install(t *testing.T) *installation {
	t.Helper()
	address := os.Getenv("BUILDER_KIND_REGISTRY_ADDRESS")
	if address == "" {
		t.Skip("BUILDER_KIND_REGISTRY_ADDRESS names no registry of a kind cluster with this build's images")
	}
	config := kindCluster(t)
	client, err := kubernetes.NewForConfig(config)
	require.NoError(t, err)
	random := make([]byte, 32)
	_, _ = rand.Read(random)
	installed := &installation{
		client: client, kubeconfig: os.Getenv("BUILDER_KIND_KUBECONFIG"), cli: os.Getenv("BUILDER_KIND_CLI"), project: "demo", key: fmt.Sprintf("%x", random),
	}
	installed.kubectl(t, "create", "namespace", serverNamespace)
	installed.secret(t, serverNamespace, "builder-server", installed.key)
	installed.kubectl(t, "apply", "-f", "server.yaml")
	installed.kubectl(t, "--namespace", serverNamespace, "rollout", "status", "deployment/server", "--timeout=5m")
	installed.forward(t)

	var issued struct {
		Key string `json:"key"`
	}
	installed.post(t, "keys", map[string]any{"name": "agent-1", "role": "agent"}, &issued)
	installed.post(t, "projects", map[string]any{
		"name": "demo", "image": "kind-registry:5000/sandbox:ci",
		"recipes": []map[string]any{{"name": "check", "command": []string{"sh", "check.sh"}, "timeoutSeconds": 600, "kind": "check"}},
	}, nil)

	installed.kubectl(t, "create", "namespace", agentNamespace)
	installed.kubectl(t, "label", "namespace", agentNamespace, "pod-security.kubernetes.io/enforce=restricted")
	installed.kubectl(t, "--namespace", agentNamespace, "create", "configmap", "registry-ca", "--from-file=ca.crt="+os.Getenv("BUILDER_KIND_REGISTRY_CA"))
	installed.secret(t, agentNamespace, "builder-agent-key", issued.Key)
	installed.kubectl(t, "apply", "-k", "agent")
	patch := fmt.Sprintf(`{"spec":{"replicas":1,"template":{"spec":{"hostAliases":[{"ip":%q,"hostnames":["kind-registry"]}]}}}}`, address)
	_, err = client.AppsV1().StatefulSets(agentNamespace).Patch(t.Context(), "builder-agent", types.StrategicMergePatchType,
		[]byte(patch), metav1.PatchOptions{})
	require.NoError(t, err)
	installed.ready(t)
	return installed
}

// The agent of the manifests in a cluster (B156): its start check passes under the restricted
// level with only its Role, a run is green, red, or errored for memory and never red, and a
// deleted agent leaves its run errored and no sandbox behind, after which the next one works.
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
		{script: "exec tail /dev/zero", code: 2, says: "killed for memory"},
	} {
		code, said, err := installed.run(t.Context(), directory, run.script)
		require.NoError(t, err, said)
		require.Equal(t, run.code, code, "%s: %s", run.script, said)
		require.Contains(t, said, run.says)
	}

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
	var interruptedSandbox types.UID
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		running, err := installed.sandboxes(t.Context(), true)
		assert.NoError(collect, err)
		started := slices.DeleteFunc(running, func(uid types.UID) bool { return slices.Contains(earlier, uid) })
		if assert.Len(collect, started, 1) {
			interruptedSandbox = started[0]
		}
	}, 3*time.Minute, time.Second)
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

// walled judges a run that asks what its sandbox reaches (B157): the cluster's DNS answers, a pod
// of another namespace does not (the node itself, where this cluster's API server runs, is exempt
// from every policy); the sleep lets the policy reach the pod.
func (i *installation) walled(t *testing.T, directory string) {
	code, said, err := i.run(t.Context(), directory, "sleep 5\n"+
		"nc -w 3 kube-dns.kube-system.svc.cluster.local 53 </dev/null || { echo 'the DNS does not answer'; exit 1; }\n"+
		"if nc -w 3 server.builder-server.svc.cluster.local 8080 </dev/null; then echo 'the server was reached'; exit 1; fi\n"+
		"echo walled")
	require.NoError(t, err, said)
	require.Zero(t, code, said)
	require.Contains(t, said, "walled")
}
