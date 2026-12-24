package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

func TestExitCodeOf(t *testing.T) {
	testCases := []struct {
		state   RunState
		verdict Verdict
		timeout bool
		want    ExitCode
	}{
		{state: RunStateFinished, verdict: VerdictGreen, want: ExitGreen},
		{state: RunStateFinished, verdict: VerdictRed, want: ExitRed},
		{state: RunStateFinished, verdict: VerdictRed, timeout: true, want: ExitTimedOut},
		{state: RunStateFinished, verdict: VerdictErrored, want: ExitErrored},
		{state: RunStateFinished, verdict: "", want: ExitFailure},
		{state: RunStateCancelled, verdict: "", want: ExitCancelled},
		{state: RunStateRunning, verdict: "", want: ExitFailure},
		{state: "", verdict: VerdictGreen, want: ExitFailure},
	}
	for _, testCase := range testCases {
		t.Run(fmt.Sprintf("%s %s %t", testCase.state, testCase.verdict, testCase.timeout), func(t *testing.T) {
			require.Equal(t, testCase.want, exitCodeOf(Run{State: testCase.state, Verdict: testCase.verdict, TimedOut: testCase.timeout}))
		})
	}
}

func TestStageDurations(t *testing.T) {
	requested := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	queued := requested.Add(time.Second)
	started := requested.Add(3 * time.Second)
	ended := requested.Add(10 * time.Second)
	testCases := []struct {
		name      string
		run       Run
		wantQueue *time.Duration
		wantRun   *time.Duration
		wantTotal time.Duration
	}{
		{name: "finished", run: Run{CreatedAt: requested, QueuedAt: &queued, StartedAt: &started, FinishedAt: &ended}, wantQueue: new(2 * time.Second), wantRun: new(7 * time.Second), wantTotal: 10 * time.Second},
		{name: "cancelled while running", run: Run{CreatedAt: requested, QueuedAt: &queued, StartedAt: &started, CancelledAt: &ended}, wantQueue: new(2 * time.Second), wantRun: new(7 * time.Second), wantTotal: 10 * time.Second},
		{name: "cancelled while waiting", run: Run{CreatedAt: requested, CancelledAt: &ended}, wantTotal: 10 * time.Second},
		{name: "unknown times", run: Run{}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			queue, running := stageDurations(testCase.run)
			require.Equal(t, testCase.wantQueue, queue)
			require.Equal(t, testCase.wantRun, running)
			require.Equal(t, testCase.wantTotal, runTotal(testCase.run))
		})
	}
}

func TestSettingSourcesResolve(t *testing.T) {
	testCases := []struct {
		name    string
		sources settingSources
		want    settings
	}{
		{
			name: "a flag wins",
			sources: settingSources{
				flags:       settings{ServerURL: "flag", APIKey: "flag", Project: "flag"},
				environment: settings{ServerURL: "environment", APIKey: "environment", Project: "environment"},
				repository:  fileSettings{URL: "repository", Project: "repository"},
				user:        fileSettings{URL: "user", APIKey: "user", Project: "user"},
			},
			want: settings{ServerURL: "flag", APIKey: "flag", Project: "flag"},
		},
		{
			name: "the environment beats the files",
			sources: settingSources{
				environment: settings{ServerURL: "environment", APIKey: "environment", Project: "environment"},
				repository:  fileSettings{URL: "repository", Project: "repository"},
				user:        fileSettings{URL: "user", APIKey: "user", Project: "user"},
			},
			want: settings{ServerURL: "environment", APIKey: "environment", Project: "environment"},
		},
		{
			name: "the repository file beats the user's file",
			sources: settingSources{
				repository: fileSettings{URL: "repository", Project: "repository"},
				user:       fileSettings{URL: "user", APIKey: "user", Project: "user"},
			},
			want: settings{ServerURL: "repository", APIKey: "user", Project: "repository"},
		},
		{
			name: "the key never comes from the repository file",
			sources: settingSources{
				repository: fileSettings{APIKey: "committed"},
			},
			want: settings{},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.want, testCase.sources.resolve())
		})
	}
}

func TestRepositoryFilePathStopsAtTheRepositoryRoot(t *testing.T) {
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, repositoryFileName), []byte("project = \"outside\"\n"), 0o600))
	root := filepath.Join(outside, "repository")
	nested := filepath.Join(root, "a", "b")
	require.NoError(t, os.MkdirAll(nested, 0o750))
	require.NoError(t, os.Mkdir(filepath.Join(root, ".git"), 0o750))

	require.Empty(t, repositoryFilePath(nested), "a file above the repository is not the repository's")

	inside := filepath.Join(root, repositoryFileName)
	require.NoError(t, os.WriteFile(inside, []byte("project = \"inside\"\n"), 0o600))
	require.Equal(t, inside, repositoryFilePath(nested))
}

func TestUserConfigurationPath(t *testing.T) {
	require.Equal(t, filepath.Join("/home/someone", ".config", "builder", "config.toml"), userConfigurationPath(map[string]string{}, "/home/someone"))
	require.Equal(t, filepath.Join("/xdg", "builder", "config.toml"), userConfigurationPath(map[string]string{"XDG_CONFIG_HOME": "/xdg"}, "/home/someone"))
}

func TestLogLinesSplitsTheStreamIntoLines(t *testing.T) {
	var emitted []string
	lines := &logLines{emit: func(text string) error { emitted = append(emitted, text); return nil }}

	for _, chunk := range []string{"first", " line\r\nsecond\n", "\nthird ", "without a break"} {
		_, err := lines.Write([]byte(chunk))
		require.NoError(t, err)
	}
	require.Equal(t, []string{"first line", "second", ""}, emitted)
	require.NoError(t, lines.Close())

	require.Equal(t, []string{"first line", "second", "", "third without a break"}, emitted)
}

func TestLogLinesCutsAnOverlongLine(t *testing.T) {
	var emitted []string
	lines := &logLines{emit: func(text string) error { emitted = append(emitted, text); return nil }}

	_, err := lines.Write([]byte(strings.Repeat("x", maximumLogLine+10) + "\n"))
	require.NoError(t, err)

	require.Len(t, emitted, 2)
	require.Len(t, emitted[0], maximumLogLine)
	require.Equal(t, strings.Repeat("x", 10), emitted[1])
}

func TestHumanSummary(t *testing.T) {
	outcome := runOutcome{
		Run:       Run{ID: "run-1", State: RunStateFinished, Verdict: VerdictRed, ExitCode: new(2), Summary: "timed out after 60 s"},
		Durations: durations{Snapshot: new(123456 * time.Microsecond), Run: new(61234 * time.Millisecond), Total: 62 * time.Second},
	}

	require.Equal(t, "red  exit 2  run run-1  snapshot 123ms  run 1m1.23s  total 1m2s  timed out after 60 s", humanSummary(outcome))

	outcome.Run.TimedOut = true
	require.Equal(t, "timed out  exit 2  run run-1  snapshot 123ms  run 1m1.23s  total 1m2s  timed out after 60 s", humanSummary(outcome))
}

func TestLogLinesCutsAtACharacterBoundary(t *testing.T) {
	var emitted []string
	lines := &logLines{emit: func(text string) error { emitted = append(emitted, text); return nil }}
	line := strings.Repeat("x", maximumLogLine-1) + "ä" + "tail\n" // ä is two bytes and straddles the limit

	_, err := lines.Write([]byte(line))
	require.NoError(t, err)

	require.Equal(t, []string{strings.Repeat("x", maximumLogLine-1), "ätail"}, emitted)
}

func TestJSONReporterRecordsAnEventItCannotEncode(t *testing.T) {
	failures := &outputFailures{}
	var stdout strings.Builder
	reporter := newJSONReporter(&stdout, io.Discard, failures)

	reporter.emit(unencodable{})
	log := reporter.log("run-1")
	_, err := log.Write([]byte("line\n"))

	require.NoError(t, err)
	require.ErrorContains(t, failures.first(), "encode an event")
	require.Equal(t, "{\"event\":\"log\",\"run\":\"run-1\",\"text\":\"line\"}\n", stdout.String(), "later events still go out")
}

type unencodable struct{}

func (unencodable) MarshalJSON() ([]byte, error) { return nil, errors.New("cannot be encoded") }

func TestTheEndShowsTheServersStageTable(t *testing.T) {
	stages := []StageDuration{{Stage: "queue", Milliseconds: 12}, {Stage: "sandbox_create", Milliseconds: 1500}, {Stage: "verdict", Milliseconds: 61234}}
	outcome := runOutcome{Run: Run{ID: "run-1", State: RunStateFinished, Verdict: VerdictGreen, ExitCode: new(0), StageDurations: stages}}

	var stderr strings.Builder
	(&humanReporter{stdout: io.Discard, stderr: &stderr}).ended(outcome)
	require.Equal(t, "green  exit 0  run run-1  total 0s\n"+
		"  stage                 time\n"+
		"  queue                 12ms\n"+
		"  sandbox_create        1.5s\n"+
		"  verdict            1m1.23s\n", stderr.String())

	var stdout strings.Builder
	newJSONReporter(&stdout, io.Discard, &outputFailures{}).ended(outcome)
	var event struct {
		Stages []StageDuration `json:"stages"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout.String()), &event))
	require.Equal(t, stages, event.Stages, "the JSON end event carries the same stages (docs/cli.md)")

	stdout.Reset()
	newJSONReporter(&stdout, io.Discard, &outputFailures{}).ended(runOutcome{Run: Run{ID: "run-2", State: RunStateCancelled}})
	require.Contains(t, stdout.String(), `"stages":[]`, "no stages is an empty list, never null")
}

// The declaration is a split run's alone, and toRun is what says which run is one: a part run of one,
// and a run of a single command, carry none (B168).
func TestASplitRunAsTheAPIAnswersItKeepsItsDeclaredParts(t *testing.T) {
	declared := []api.RecipePart{{Name: "build"}, {Name: "service", Needs: []string{"build"}}}

	split := toRun(api.RunItem{Parts: declared})
	require.True(t, split.Split)
	require.Equal(t, declared, split.Declared)

	require.Nil(t, toRun(api.RunItem{Parts: declared, ParentRun: new(uuid.UUID{1})}).Declared)
	require.Empty(t, toRun(api.RunItem{}).Declared)
}
