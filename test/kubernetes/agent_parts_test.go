//go:build kubernetes

package kubernetes_test

import (
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// repository is a new, empty git repository to judge trees of.
func repository(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", directory).CombinedOutput()
	require.NoError(t, err, string(output))
	return directory
}

// The parts of a recipe in pods (B135, B140): the agent collects what a part's sandbox wrote,
// also a file only its owner may read and one in a directory, the closing part finds the files
// read-only with their execute bits, and a part runs on an image of its own, which the node
// pulls. The second run of the same tree is answered from the record.
func (i *installation) closesOverParts(t *testing.T) {
	made := `set -e
mkdir -p out/nested
echo from-the-default-image > out/nested/a.txt
printf '#!/bin/sh\necho ran\n' > out/tool
chmod +x out/tool
(umask 077; mkdir out/private; echo only-the-owner > out/private/b.txt)`
	closing := `set -ex
cd /opt/builder/inputs
test "$(cat made/out/nested/a.txt)" = from-the-default-image
test "$(cat made/out/private/b.txt)" = only-the-owner
test "$(made/out/tool)" = ran
test "$(cat own/own.txt)" = from-the-own-image
test "$(cat sharded/1/shard.txt)" = 1
test "$(cat sharded/2/shard.txt)" = 2
if touch made/out/nested/a.txt; then exit 1; fi
if touch added; then exit 1; fi`
	// the server's image is the registry's second one with a shell; only it holds /server
	i.post(t, "projects", map[string]any{
		"name": "parts", "image": "kind-registry:5000/sandbox:ci",
		"recipes": []map[string]any{{
			"name": "check", "kind": "check", "timeoutSeconds": 600,
			"parts": []map[string]any{
				{"name": "made", "command": []string{"sh", "-c", made}, "outputs": []string{"out/..."}},
				{
					"name": "own", "image": "kind-registry:5000/builder:ci", "outputs": []string{"own.txt"},
					"command": []string{"sh", "-c", "test -x /server && echo from-the-own-image > own.txt"},
				},
				{
					"name": "sharded", "shards": 2, "outputs": []string{"shard.txt"},
					"command": []string{"sh", "-c", `echo "$BUILDER_SHARD_INDEX" > shard.txt`},
				},
			},
			"closing": map[string]any{"command": []string{"sh", "-c", closing}},
		}},
	}, nil)
	parts := *i
	parts.project = "parts"
	directory := repository(t)
	for range 2 {
		code, said, err := parts.run(t.Context(), directory, "exit 0")
		require.NoError(t, err, said)
		require.Zero(t, code, said)
	}
}

// A drain (B153) of the agent in the cluster: the run its sandbox holds ends green, the agent
// says on its pod that it is drained and stays, ready and not restarted; its pod's replacement
// begins fresh and judges the next run.
func (i *installation) drains(t *testing.T) {
	directory := repository(t)
	earlier, err := i.sandboxes(t.Context(), false)
	require.NoError(t, err)
	type ended struct {
		code int
		said string
		err  error
	}
	running := make(chan ended, 1)
	go func() {
		code, said, err := i.run(t.Context(), directory, "sleep 45; echo lasted")
		running <- ended{code, said, err}
	}()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		now, err := i.sandboxes(t.Context(), true)
		assert.NoError(collect, err)
		assert.NotEmpty(collect, slices.DeleteFunc(now, func(uid types.UID) bool { return slices.Contains(earlier, uid) }),
			"no sandbox of this run runs yet")
	}, 3*time.Minute, time.Second)
	// tini, the container's first process, passes the signal on to the agent
	i.kubectl(t, "--namespace", agentNamespace, "exec", agentPod, "--container", "agent", "--", "kill", "-USR1", "1")
	i.kubectl(t, "--namespace", agentNamespace, "wait", `--for=jsonpath={.metadata.annotations.builder\.drained}=true`,
		"pod/"+agentPod, "--timeout=5m")
	select {
	case result := <-running:
		require.NoError(t, result.err, result.said)
		require.Zero(t, result.code, result.said)
		require.Contains(t, result.said, "lasted")
	case <-time.After(5 * time.Minute):
		t.Fatal("the run did not end while its agent drained")
	}
	drained, err := i.client.CoreV1().Pods(agentNamespace).Get(t.Context(), agentPod, metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, drained.Status.ContainerStatuses, 1)
	require.True(t, drained.Status.ContainerStatuses[0].Ready, "an unready pod would hold the StatefulSet's update back")
	require.Zero(t, drained.Status.ContainerStatuses[0].RestartCount, "a drained agent does not end")

	i.kubectl(t, "--namespace", agentNamespace, "delete", "pod", agentPod)
	i.ready(t)
	code, said, err := i.run(t.Context(), directory, "echo after")
	require.NoError(t, err, said)
	require.Zero(t, code, said)
}
