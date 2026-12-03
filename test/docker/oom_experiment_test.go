//go:build docker

package docker_test

import (
	"bufio"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestExperimentOOMEvidence is an experiment, not a test: it records for a memory hog that is
// PID 1 and one that is a child of PID 1 when the runtime's oom and die events arrive and when
// the container's State.OOMKilled turns true, so the executor can wait for the right evidence.
func TestExperimentOOMEvidence(t *testing.T) { //nolint:paralleltest // timing
	commands := map[string]string{
		"child":         `x=$(head -c 268435456 /dev/zero | tr '\0' a); echo ${#x}`,
		"pid1":          `x=a; while :; do x="$x$x"; done`,
		"child-delayed": `sleep 2; x=$(head -c 268435456 /dev/zero | tr '\0' a); echo ${#x}`,
		"pid1-delayed":  `sleep 2; x=a; while :; do x="$x$x"; done`,
	}
	for _, kind := range []string{"child", "pid1", "child-delayed", "pid1-delayed"} {
		for trial := range 15 {
			name := "builder-oom-experiment-" + uuid.NewString()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			began := time.Now()
			events := exec.CommandContext(ctx, "docker", "events", "--filter", "container="+name, "--format", "{{.TimeNano}} {{.Action}}") //nolint:gosec // G204: the experiment's own name
			output, err := events.StdoutPipe()
			require.NoError(t, err)
			require.NoError(t, events.Start())
			seen := make(chan string, 64)
			go func() {
				lines := bufio.NewScanner(output)
				for lines.Scan() {
					seen <- lines.Text()
				}
				close(seen)
			}()
			time.Sleep(200 * time.Millisecond) // the experiment's stream is subscribed before the run
			run := exec.CommandContext(ctx, "docker", "run", "--name", name, "--label", "builder.test=1", "--memory", "16777216", "--memory-swap", "16777216", //nolint:gosec // G204: the experiment's own
				"alpine:3.22", "sh", "-c", commands[kind])
			runOutput, runError := run.CombinedOutput()
			exited := time.Since(began)
			var states []string
			for _, after := range []time.Duration{0, 50 * time.Millisecond, 200 * time.Millisecond, time.Second, 3 * time.Second} {
				time.Sleep(after)
				state, _ := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.OOMKilled}}/{{.State.ExitCode}}", name).Output() //nolint:gosec // G204: the experiment's own
				states = append(states, fmt.Sprintf("+%s:%s", after, strings.TrimSpace(string(state))))
			}
			time.Sleep(2 * time.Second)
			cancel()
			var actions []string
			for line := range seen {
				stamp, action, _ := strings.Cut(line, " ")
				var nano int64
				_, _ = fmt.Sscan(stamp, &nano)
				actions = append(actions, fmt.Sprintf("%s@%dms", action, time.Unix(0, nano).Sub(began).Milliseconds()))
			}
			_ = events.Wait()
			t.Errorf("EXPERIMENT %s %d: run exited after %dms (%v, %q); events %v; state %v", kind, trial, exited.Milliseconds(), runError, strings.TrimSpace(string(runOutput)), actions, states)
			_ = exec.Command("docker", "rm", "-f", name).Run() //nolint:gosec,noctx // G204: the experiment's own
		}
	}
}
