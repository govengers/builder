//go:build kubernetes

package kubernetes_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// timeline follows the servers' logs until the function it returns is called, which prints, against the
// time of this call, the events of the leadership and the leader's address and each server's last line:
// where the time without a leader went. A replaced server's log goes with its pod, so it is followed from
// the start; a server that came later is read at the end.
func (i *installation) timeline(t *testing.T) func() {
	t.Helper()
	start := time.Now()
	kubectl := func(ctx context.Context, arguments ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "kubectl", append([]string{"--kubeconfig", i.kubeconfig, "--namespace", serverNamespace, "logs", "--timestamps"}, arguments...)...)
	}
	names := func() []string {
		pods, err := i.servers(t.Context())
		assert.NoError(t, err)
		var found []string
		for _, pod := range pods {
			found = append(found, pod.Name)
		}
		return found
	}
	following, stop := context.WithCancel(t.Context())
	type follower struct {
		pod     string
		command *exec.Cmd
		output  *bytes.Buffer
	}
	var followers []follower
	for _, pod := range names() {
		started := follower{pod: pod, command: kubectl(following, "--follow", "--since=1s", pod), output: &bytes.Buffer{}}
		started.command.Stdout = started.output
		if assert.NoError(t, started.command.Start()) {
			followers = append(followers, started)
		}
	}
	return func() {
		stop()
		var lines []logged
		for _, followed := range followers {
			_ = followed.command.Wait() // the stop ended it, or its container did
			lines = append(lines, read(followed.pod, followed.output.String(), start)...)
		}
		for _, pod := range names() {
			output, err := kubectl(t.Context(), "--since-time="+start.UTC().Format(time.RFC3339), pod).Output()
			assert.NoError(t, err)
			lines = append(lines, read(pod, string(output), start)...)
		}
		slices.SortFunc(lines, func(one, other logged) int { return one.at.Compare(other.at) })
		for _, line := range slices.CompactFunc(lines, func(one, other logged) bool { return one == other }) {
			t.Logf("%+8.2fs %s %s", line.at.Sub(start).Seconds(), line.pod, line.said)
		}
	}
}

// logged is a line of a server's log that the timeline tells.
type logged struct {
	at        time.Time
	pod, said string
}

// read picks, of a server's log with timestamps, the events of its start, its leadership and the leader's
// address, and its last line, which is as near to its end as the log says.
func read(pod, log string, start time.Time) []logged {
	var found []logged
	var last logged
	for line := range strings.Lines(log) {
		stamp, content, _ := strings.Cut(strings.TrimSpace(line), " ")
		written, err := time.Parse(time.RFC3339Nano, stamp)
		if err != nil || written.Before(start) {
			continue
		}
		var event map[string]any
		if json.Unmarshal([]byte(content), &event) != nil {
			continue
		}
		name, _ := event["name"].(string)
		last = logged{at: written, pod: pod, said: "last line so far: " + name}
		if slices.ContainsFunc([]string{"leadership.", "leader_address.", "startup.", "shutdown."}, func(prefix string) bool { return strings.HasPrefix(name, prefix) }) {
			delete(event, "name")
			told, err := json.Marshal(event)
			if err == nil {
				found = append(found, logged{at: written, pod: pod, said: name + " " + string(told)})
			}
		}
	}
	if !last.at.IsZero() {
		found = append(found, last)
	}
	return found
}
