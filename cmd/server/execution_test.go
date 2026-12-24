package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/govengers/config/v2"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/service"
)

// The installation's id and the data directory's lock are internal/datadir's (tested there); the
// server says on its wide events when it replaces a broken id and when it waits as a standby.
func TestTheServerSaysWhenItReplacesItsIDAndWhenItWaits(t *testing.T) {
	t.Parallel()
	broken := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(broken, installationFile), []byte("not an id\n"), 0o600))
	var events bytes.Buffer
	replaced, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}))
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, replaced)
	require.Contains(t, events.String(), "startup.installation", "loudly")

	directory := t.TempDir()
	first, err := lockDataDirectory(t.Context(), directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	waiting := make(chan string, 1)
	emitter := wideevent.EmitterFunc(func(event *wideevent.Event) { waiting <- fmt.Sprint(event.FieldsMap()["name"]) })
	second := make(chan error, 1)
	go func() {
		lock, err := lockDataDirectory(t.Context(), directory, emitter)
		if err == nil {
			err = lock.Unlock()
		}
		second <- err
	}()
	require.Equal(t, "startup.data_lock", <-waiting, "the second server says it waits, a standby (B81)")
	require.NoError(t, first.Unlock())
	require.NoError(t, <-second)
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
		"a newer pre-release": {runner: engineRunner{version: "29.7.0-rc1"}, reported: true},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sandboxes, err := docker.New(&docker.Options{Runner: testCase.runner, Program: "docker", Instance: "test", CPUs: 1, MemoryBytes: 1 << 20, Processes: 1})
			require.NoError(t, err)
			var events bytes.Buffer
			registry := prometheus.NewRegistry()

			require.NoError(t, reportEngine(sandboxes, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}), registry), "an old engine is no failure")

			var event map[string]any
			require.NoError(t, json.Unmarshal(events.Bytes(), &event))
			require.Equal(t, "startup.runtime", event["name"])
			engine := event["engine"].(map[string]any)
			require.Equal(t, testCase.reported, engine["reports_every_memory_kill"])
			require.Equal(t, docker.MinimumReliableEngine, engine["minimum_reliable"])
			require.Equal(t, !testCase.reported, event["degraded"] == true)
			expected := 0.0
			if testCase.reported {
				expected = 1
			}
			require.InDelta(t, expected, gaugeValue(t, registry), 0)
		})
	}
}

// An engine the server cannot read at all fails a start that executes on it, and names the
// override file a compose host lacks then (W8g).
func TestAnUnreachableEngineFailsTheStart(t *testing.T) {
	t.Parallel()
	sandboxes, err := docker.New(&docker.Options{Runner: engineRunner{fail: true}, Program: "docker", Instance: "test", CPUs: 1, MemoryBytes: 1 << 20, Processes: 1})
	require.NoError(t, err)
	var events bytes.Buffer
	err = reportEngine(sandboxes, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}), prometheus.NewRegistry())
	require.ErrorContains(t, err, "compose.server-execution.yaml")
	require.Contains(t, events.String(), `"startup.runtime"`)
	require.Contains(t, events.String(), "Cannot connect to the Docker daemon")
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

// versionRunner answers git version --build-options.
type versionRunner struct{ output string }

func (r versionRunner) Run(context.Context, process.Invocation) (process.Result, error) {
	return process.Result{Stdout: []byte(r.output)}, nil
}

func TestTheStartSaysWhetherTheServerCanMirror(t *testing.T) {
	t.Parallel()
	for output, available := range map[string]bool{
		"git version 2.52.1\nSHA-1: SHA1_DC\n": true,
		"git version 2.49.1\n":                 false,
	} {
		remote, err := git.New(&git.Options{Runner: versionRunner{output: output}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1})
		require.NoError(t, err)
		var events bytes.Buffer

		err = reportMirror(remote, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}))

		var event map[string]any
		require.NoError(t, json.Unmarshal(events.Bytes(), &event))
		require.Equal(t, "startup.mirror", event["name"])
		require.Equal(t, available, event["mirror"].(map[string]any)["available"])
		require.Equal(t, !available, event["degraded"] == true)
		require.Equal(t, available, err == nil)
	}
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

// SANDBOX_TMPFS_MEBIBYTES is refused at the start when the tmpfs is more than half of the sandbox's
// memory, whose limit its pages count against (B70): the default 4096 of 8192 is the edge; 0 is no
// tmpfs.
func TestASandboxTmpfsMustFitTheSandboxsMemory(t *testing.T) {
	t.Parallel()
	valid := executionConfiguration{
		executionMode: executionServer, dataDirectory: "/data", dockerProgram: "docker", runsAtOnce: 1, sandboxCPUs: 1,
		sandboxMemoryMebibytes: 8192, sandboxProcesses: 1, sandboxTmpfsMebibytes: 4096, packMaximumMebibytes: 1,
		workspaceMaximumMebibytes: 1, workspaceMaximumFiles: 1, waitingDeadlineSeconds: 1, answerMaximumAgeHours: 1,
	}
	require.NoError(t, valid.validate())
	none := valid
	none.sandboxTmpfsMebibytes = 0
	require.NoError(t, none.validate(), "0 is no tmpfs")
	for _, size := range []int{4097, 8192, -1} {
		broken := valid
		broken.sandboxTmpfsMebibytes = size
		require.ErrorContains(t, broken.validate(), fmt.Sprintf("SANDBOX_TMPFS_MEBIBYTES is %d, SANDBOX_MEMORY_MEBIBYTES 8192", size), "in the operator's MiB")
	}
}

// A release of the data directory's lock that failed at the server's end is told, degraded, with
// what comes of the lock instead (LOG-002).
func TestAFailedReleaseOfTheDataLockIsTold(t *testing.T) {
	t.Parallel()
	lock, err := lockDataDirectory(t.Context(), t.TempDir(), wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	var told []map[string]any
	ended := &front{
		emitter:  wideevent.EmitterFunc(func(event *wideevent.Event) { told = append(told, event.FieldsMap()) }),
		dataLock: lock,
		release: func(held *datadir.Held) error {
			_ = held.Unlock()
			return errors.New("flock: an injected failure")
		},
	}

	ended.close()

	require.Len(t, told, 1)
	require.Equal(t, "shutdown.data_lock", told[0]["name"])
	require.Equal(t, true, told[0]["degraded"])
	release := told[0]["data_lock"].(map[string]any)
	require.Contains(t, fmt.Sprint(release["unlock_error"]), "an injected failure")
	require.Equal(t, "the lock goes with the process's end", release["fallback"])
}

// With the agents the server reaches no container runtime: it builds no client and asks no engine,
// so its container needs no socket (B80, W8g). M1's executor still needs one.
func TestTheServerReachesNoRuntimeWithTheAgents(t *testing.T) {
	t.Parallel()
	values := executionConfiguration{
		executionMode: executionAgent, dataDirectory: t.TempDir(), dockerProgram: "/nowhere/podman", dockerEngineAPI: true,
		runsAtOnce: 1, sandboxCPUs: 1, sandboxMemoryMebibytes: 64, sandboxProcesses: 1, packMaximumMebibytes: 1,
	}
	reached, err := newClients(values, uuid.New(), prometheus.NewRegistry(), wideevent.EmitterFunc(func(*wideevent.Event) {}), false)
	require.NoError(t, err, "no engine is asked for")
	require.Nil(t, reached.sandboxes)
	require.True(t, reached.serverSandboxes() == nil, "a nil interface, not a nil pointer in one")
	require.True(t, reached.images() == nil, "a nil interface, not a nil pointer in one")
	require.Nil(t, reached.sandboxPolicy())

	values.executionMode, values.dataDirectory = executionServer, t.TempDir()
	_, err = newClients(values, uuid.New(), prometheus.NewRegistry(), wideevent.EmitterFunc(func(*wideevent.Event) {}), false)
	require.ErrorIs(t, err, docker.ErrEngineUnreachable, "M1's executor needs its engine")
}

// EXECUTION defaults to the agents since W8g, and the server knows whether the default chose: an
// unset EXECUTION switched a host with its upgrade, which its start says (docs/deployment.md).
func TestTheExecutionDefaultsToTheAgentsAndSaysSo(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("DATABASE_URL", "postgres://builder@db.example.com/builder")
	t.Setenv("EXECUTION", "")
	require.NoError(t, os.Unsetenv("EXECUTION")) // t.Setenv restores it after the test
	values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	require.NoError(t, err)
	require.Equal(t, executionAgent, values.execution.executionMode)
	require.True(t, values.execution.executionDefaulted)

	t.Setenv("EXECUTION", "server")
	values, err = loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	require.NoError(t, err)
	require.Equal(t, executionServer, values.execution.executionMode)
	require.False(t, values.execution.executionDefaulted)

	var said map[string]any
	registry := prometheus.NewRegistry()
	require.NoError(t, reportExecution(wideevent.EmitterFunc(func(we *wideevent.Event) { said = we.FieldsMap() }), registry, values.execution))
	require.Equal(t, map[string]any{"mode": "server", "defaulted": false}, said["execution"])
	require.Nil(t, said["degraded"], "a chosen mode is no degraded start")
	defaulted := values.execution
	defaulted.executionMode, defaulted.executionDefaulted = executionAgent, true
	require.NoError(t, reportExecution(wideevent.EmitterFunc(func(we *wideevent.Event) { said = we.FieldsMap() }), prometheus.NewRegistry(), defaulted))
	require.Equal(t, true, said["degraded"], "the default's choice stands out")
	families, err := registry.Gather()
	require.NoError(t, err)
	modes := map[string]float64{}
	for _, metric := range families[0].GetMetric() {
		modes[metric.GetLabel()[0].GetValue()] = metric.GetGauge().GetValue()
	}
	require.Equal(t, "builder_execution", families[0].GetName())
	require.Equal(t, map[string]float64{"agent": 0, "server": 1}, modes)
}

// The record's answers ask the agents with EXECUTION=agent and M1's runtime with EXECUTION=server
// (B74, B83).
func TestTheAnswersAskWhoExecutes(t *testing.T) {
	t.Parallel()
	agents, server := namedExecutors("agents"), namedExecutors("server")
	require.Equal(t, agents, answerExecutors(executionAgent, agents, server))
	require.Equal(t, server, answerExecutors(executionServer, agents, server))
}

// namedExecutors are Executors told apart by their name.
type namedExecutors string

func (namedExecutors) ExecutorKeys(context.Context, model.Run) ([]service.ExecutorKey, error) {
	return nil, nil
}

// STANDBYS raises the grace's lower bound to 150 s; without it the bound stays 75 (B85).
func TestStandbysNeedALongerAgentGrace(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("DATABASE_URL", "postgres://builder@db.example.com/builder")
	t.Setenv("SEAL_KEYS", "")
	load := func(standbys, grace string) (*configuration, error) {
		t.Setenv("STANDBYS", standbys)
		t.Setenv("AGENT_GRACE_SECONDS", grace)
		return loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	}

	values, err := load("false", "75")
	require.NoError(t, err)
	require.False(t, values.standbys)

	_, err = load("true", "149")
	require.ErrorContains(t, err, "150 to 600 with STANDBYS")

	_, err = load("true", "150")
	require.ErrorContains(t, err, "POD_ADDRESS is required with STANDBYS")
	t.Setenv("POD_ADDRESS", "192.0.2.1")
	_, err = load("true", "150")
	require.ErrorContains(t, err, "SEAL_KEYS is required with STANDBYS")
	t.Setenv("SEAL_KEYS", "e2e:"+base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210")))

	_, err = load("true", "601")
	require.ErrorContains(t, err, "150 to 600 with STANDBYS")

	// Without standbys every grace that started before starts still, one no duration holds apart.
	values, err = load("false", "7200")
	require.NoError(t, err)
	require.Equal(t, 7200, values.agentGraceSeconds)
	for _, standbys := range []string{"false", "true"} {
		_, err = load(standbys, "18446744105")
		require.ErrorContains(t, err, "at most", standbys)
	}

	for _, grace := range []string{"150", "600"} {
		values, err = load("true", grace)
		require.NoError(t, err)
		require.True(t, values.standbys)
	}
}

// The dispatch counts its graces from the leadership's acquisition (B85).
func TestTheDispatchReadsTheLeadersAcquisition(t *testing.T) {
	t.Parallel()
	options := agentDispatchOptions(&applicationOptions{}, &services{}, &dispatching{reached: &clients{}})

	require.NotNil(t, options.Acquired)
	require.Contains(t, runtime.FuncForPC(reflect.ValueOf(options.Acquired).Pointer()).Name(), "(*Leader).AcquiredAt")
}

// BLOBS_MAXIMUM_GIBIBYTES is refused at the start outside what its bytes can be counted in, and
// the refusal names the range (CFG-003).
func TestTheFilesTotalMustBeInItsRange(t *testing.T) {
	t.Parallel()
	valid := executionConfiguration{
		executionMode: executionServer, dataDirectory: "/data", dockerProgram: "docker", runsAtOnce: 1, sandboxCPUs: 1,
		sandboxMemoryMebibytes: 8192, sandboxProcesses: 1, packMaximumMebibytes: 1,
		workspaceMaximumMebibytes: 1, workspaceMaximumFiles: 1, waitingDeadlineSeconds: 1, answerMaximumAgeHours: 1,
	}
	for _, total := range []int{0, 8589934591} {
		valid.blobsMaximumGibibytes = total
		require.NoError(t, valid.validate(), total)
	}
	for _, total := range []int{-1, 8589934592} {
		valid.blobsMaximumGibibytes = total
		require.ErrorContains(t, valid.validate(), "BLOBS_MAXIMUM_GIBIBYTES must be 0 to 8589934591", total)
	}
}

// With standbys the dispatcher confirms after it read the record, and the dispatch keeps its
// promised grace there (B162, B85).
func TestTheDispatchersConfirmTheLeadershipAndKeepThePromisedGrace(t *testing.T) {
	t.Parallel()
	pool, err := pgxpool.New(t.Context(), "postgres://nobody@localhost/none") // connects to nothing here
	require.NoError(t, err)
	defer pool.Close()
	options := &applicationOptions{Pool: pool, Leader: &leadership.Leader{}}
	with := &dispatching{reached: &clients{}}

	require.NotNil(t, dispatcherOptions(options, &services{}, with).Confirm)
	agents, err := promisingDispatchOptions(options, &services{}, with)
	require.NoError(t, err)
	require.NotNil(t, agents.GracePromises)
}

// A setting only the leader puts to use stops the start before any leadership: a server that
// failed on it later would have raised the epoch first (B160).
func TestASettingOfTheLeadersIsCheckedAtTheStart(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("DATABASE_URL", "postgres://builder@db.example.com/builder")
	load := func(name, value string) error {
		t.Setenv(name, value)
		defer t.Setenv(name, "")
		_, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
		return err
	}
	for _, origin := range []string{"https://example.com/path", "example.com", "ftp://example.com", "https://someone@example.com", "https://example.com/"} {
		require.ErrorContains(t, load("ALLOWED_ORIGINS", origin), "ALLOWED_ORIGINS", origin)
	}
	require.NoError(t, load("ALLOWED_ORIGINS", "https://example.com,http://localhost:5173"))
	require.ErrorContains(t, load("BOOTSTRAP_ADMIN_KEY", "short"), "BOOTSTRAP_ADMIN_KEY")
}

// A size or a time too large to be converted stops the start at loading, before any leadership;
// the largest accepted is converted without overflowing.
func TestAnAbsurdMagnitudeStopsTheStart(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("DATABASE_URL", "postgres://builder@db.example.com/builder")
	for name, maximum := range map[string]int{
		"SANDBOX_MEMORY_MEBIBYTES": 1 << 30, "SANDBOX_TMPFS_MEBIBYTES": 1 << 30, "PACK_MAXIMUM_MEBIBYTES": 1 << 30,
		"WORKSPACE_MAXIMUM_MEBIBYTES": 1 << 30, "ORIGIN_PACK_MAXIMUM_MEBIBYTES": 1 << 30,
		"ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES": 1 << 30, "BLOB_DISK_FLOOR_GIBIBYTES": 1 << 20,
		"WAITING_DEADLINE_SECONDS": 100 * 365 * 24 * 3600, "ORIGIN_FETCH_INTERVAL_SECONDS": 100 * 365 * 24 * 3600,
	} {
		t.Run(name, func(t *testing.T) {
			for _, value := range []int{maximum + 1, math.MaxInt} {
				t.Setenv(name, strconv.Itoa(value))
				_, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
				require.ErrorContains(t, err, name+" must be at most "+strconv.Itoa(maximum))
			}
		})
	}
	t.Setenv("WAITING_DEADLINE_SECONDS", strconv.Itoa(100*365*24*3600))
	t.Setenv("BLOB_DISK_FLOOR_GIBIBYTES", strconv.Itoa(1<<20))
	_, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	require.NoError(t, err)
}
