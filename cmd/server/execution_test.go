package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/process"
)

func TestTheInstallationIdIsWrittenOnceAndReadByEverySpellingOfItsDirectory(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := installationOf(directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, first)
	again, err := installationOf(filepath.Join(directory, ".", "sub", ".."), wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	require.Equal(t, first, again, "another spelling of the same directory, the same installation")

	for _, content := range []string{"", "not an id\n"} {
		broken := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(broken, installationFile), []byte(content), 0o600))
		var events bytes.Buffer
		replaced, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}))
		require.NoError(t, err, "an id that never was is replaced")
		require.NotEqual(t, uuid.Nil, replaced)
		require.Contains(t, events.String(), "startup.installation", "loudly")
		kept, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
		require.NoError(t, err)
		require.Equal(t, replaced, kept)
	}
}

func TestASecondServerOnTheDataDirectoryWaitsForTheFirstOne(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := lockDataDirectory(t.Context(), directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	waiting := make(chan string, 1)
	emitter := wideevent.EmitterFunc(func(event *wideevent.Event) { waiting <- fmt.Sprint(event.FieldsMap()["name"]) })
	second := make(chan error, 1)
	var secondLock *os.File
	go func() {
		var err error
		secondLock, err = lockDataDirectory(t.Context(), directory, emitter)
		second <- err
	}()
	require.Equal(t, "startup.data_lock", <-waiting, "the second server says it waits, a standby (B81)")
	select {
	case err := <-second:
		t.Fatalf("the second server took the data directory while the first held it: %v", err)
	default:
	}
	require.NoError(t, first.Close(), "the first server ends")
	require.NoError(t, <-second, "the lock goes with the server that held it, to the one that waited")
	require.NoError(t, secondLock.Close())

	stopping, stop := context.WithCancel(t.Context())
	held, err := lockDataDirectory(t.Context(), directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	stop()
	_, err = lockDataDirectory(stopping, directory, wideevent.EmitterFunc(func(*wideevent.Event) {}))
	require.ErrorIs(t, err, context.Canceled, "a standby stopped while it waits ends its start")
	require.NoError(t, held.Close())
}

// engineRunner answers `docker version` with its version, or fails.
type engineRunner struct {
	version string
	fail    bool
}

func (e engineRunner) Run(_ context.Context, _ process.Invocation) (process.Result, error) {
	if e.fail {
		return process.Result{}, &process.ExitError{Program: "docker", Code: 1, Stderr: "Cannot connect to the Docker daemon", Argument: "version"}
	}
	return process.Result{Stdout: []byte(e.version + "\n")}, nil
}

func TestTheStartSaysWhetherTheEngineReportsEveryMemoryKill(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		runner   engineRunner
		reported bool
	}{
		"supported":           {runner: engineRunner{version: "29.6.1"}, reported: true},
		"old":                 {runner: engineRunner{version: "28.0.4"}},
		"malformed":           {runner: engineRunner{version: "29.6.1garbage"}},
		"failed read":         {runner: engineRunner{fail: true}},
		"a newer pre-release": {runner: engineRunner{version: "29.7.0-rc1"}, reported: true},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sandboxes, err := docker.New(&docker.Options{Runner: testCase.runner, Program: "docker", Instance: "test", CPUs: 1, MemoryBytes: 1 << 20, Processes: 1})
			require.NoError(t, err)
			var events bytes.Buffer
			registry := prometheus.NewRegistry()

			require.NoError(t, reportEngine(sandboxes, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}), registry), "never fatal")

			var event map[string]any
			require.NoError(t, json.Unmarshal(events.Bytes(), &event))
			require.Equal(t, "startup.runtime", event["name"])
			engine := event["engine"].(map[string]any)
			require.Equal(t, testCase.reported, engine["reports_every_memory_kill"])
			require.Equal(t, docker.MinimumReliableEngine, engine["minimum_reliable"])
			require.Equal(t, !testCase.reported, event["degraded"] == true)
			if testCase.runner.fail {
				require.NotEmpty(t, engine["error"])
			}
			expected := 0.0
			if testCase.reported {
				expected = 1
			}
			require.InDelta(t, expected, gaugeValue(t, registry), 0)
		})
	}
}

// gaugeValue is the value of the registry's one gauge, builder_runtime_memory_kills_reported.
func gaugeValue(t *testing.T, registry *prometheus.Registry) float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.Equal(t, "builder_runtime_memory_kills_reported", families[0].GetName())
	return families[0].GetMetric()[0].GetGauge().GetValue()
}

// DOCKER_ENGINE_API with an engine the Engine API cannot pin refuses the start: a host that is no
// unix socket, or a command line other than Docker's, which DOCKER_HOST does not pin (B74).
// Without DOCKER_ENGINE_API the command line alone is asked, whatever it is configured to.
func TestTheEngineAPIRefusesAnEngineItCannotPin(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("DOCKER_HOST", "tcp://engine.example.com:2376")
	_, err := engineSocket(executionConfiguration{dockerEngineAPI: true, dockerProgram: "docker"})
	require.ErrorIs(t, err, docker.ErrEngineUnreachable)
	require.ErrorContains(t, err, "DOCKER_ENGINE_API")
	socket, err := engineSocket(executionConfiguration{dockerProgram: "docker"})
	require.NoError(t, err)
	require.Empty(t, socket, "the command line only")

	t.Setenv("DOCKER_HOST", "unix:///run/builder-test.sock")
	_, err = engineSocket(executionConfiguration{dockerEngineAPI: true, dockerProgram: "/usr/bin/podman"})
	require.ErrorIs(t, err, docker.ErrEngineUnreachable, "podman follows its own connections")
	socket, err = engineSocket(executionConfiguration{dockerEngineAPI: true, dockerProgram: "/usr/local/bin/docker"})
	require.NoError(t, err)
	require.Equal(t, "/run/builder-test.sock", socket)
}
