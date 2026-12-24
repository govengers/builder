//go:build e2e

package e2e

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// With standbys a server whose standard error nobody reads answers on and stays the leader
// (B173): the disk under a container's log must not end a leadership, or hold one up.
func TestAServerWhoseOutputNobodyReadsGoesOn(t *testing.T) {
	t.Parallel()
	command := serverCommand(t, launch{
		database: postgres.Database(t), data: t.TempDir(),
		environment: []string{"STANDBYS=true", "AGENT_GRACE_SECONDS=150"},
	})
	pipe, err := command.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	waited := sync.OnceValue(command.Wait) // the test and its cleanup both want the end
	t.Cleanup(func() {
		_ = command.Process.Kill() // gone already unless the test failed
		_ = waited()
	})

	// read up to the leadership, then no further: the pipe fills and the next write to it hangs
	var api, metrics string
	lines := bufio.NewScanner(pipe)
	lines.Buffer(make([]byte, 0, 1<<16), 1<<20)
	leads := false
	for !leads && lines.Scan() {
		var event startupEvent
		if json.Unmarshal(lines.Bytes(), &event) != nil {
			continue
		}
		if event.Name == "startup.listen" {
			api, metrics = "http://"+event.Listen.API, "http://"+event.Listen.Metrics+"/metrics"
		}
		leads = event.Name == "startup.lead"
	}
	require.True(t, leads, "the server does not lead")

	client := &http.Client{Timeout: 5 * time.Second}
	get := func(url string) (int, string) {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		require.NoError(t, err)
		response, err := client.Do(request)
		require.NoError(t, err, "the server answers no more")
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		return response.StatusCode, string(body)
	}
	// each refused request is an event of a few hundred bytes: far more than a pipe holds
	speak := func() {
		for range 50 {
			status, _ := get(api + "/api/v1/projects?" + strings.Repeat("x", 512))
			require.Equal(t, http.StatusUnauthorized, status)
		}
	}
	for range 10 {
		speak()
	}
	for until := time.Now().Add(30 * time.Second); time.Now().Before(until); time.Sleep(time.Second) {
		speak()
		status, body := get(api + "/api/ready")
		require.Equal(t, http.StatusOK, status, body)
		_, figures := get(metrics)
		require.Contains(t, figures, `builder_leadership_state{state="leading"} 1`)
		require.NotRegexp(t, `builder_leadership_pauses_total\{[^}]*\} [1-9]`, figures)
	}

	require.NoError(t, command.Process.Signal(syscall.SIGTERM))
	exited := make(chan error, 1)
	go func() { exited <- waited() }()
	select {
	case err := <-exited:
		require.NoError(t, err)
	case <-time.After(stopTimeout):
		t.Fatal("the server does not end while its output hangs")
	}
}
