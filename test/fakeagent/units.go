package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/units"
)

// The fake units' module and the failed test of its red one.
const (
	unitsModule = "example.com/journey"
	failedTest  = "TestAddsUp"
)

// unitsWorker takes one project's units runs, one assignment at a time: a build stores a made-up
// binary for every package of the plan, a unit fetches its binary, writes two lines of output and
// ends, green except for the unit of the directory FAKEAGENT_RED_UNIT. The unit of the directory
// FAKEAGENT_HELD_UNIT it takes and never ends: it writes one line and keeps its slot.
type unitsWorker struct {
	base, key      string
	project        uuid.UUID
	image, redUnit string
	heldUnit       string
}

// unitsWorkerFromEnvironment answers nil without FAKEAGENT_UNITS_PROJECT. FAKEAGENT_IMAGE is the
// project's image, which the agent reports to hold.
func unitsWorkerFromEnvironment(base, key string) (*unitsWorker, error) {
	id := os.Getenv("FAKEAGENT_UNITS_PROJECT")
	if id == "" {
		return nil, nil //nolint:nilnil // no worker is the agent that takes no run
	}
	project, err := uuid.Parse(id)
	if err != nil {
		return nil, fmt.Errorf("FAKEAGENT_UNITS_PROJECT: %w", err)
	}
	return &unitsWorker{base: base, key: key, project: project, image: os.Getenv("FAKEAGENT_IMAGE"), redUnit: os.Getenv("FAKEAGENT_RED_UNIT"), heldUnit: os.Getenv("FAKEAGENT_HELD_UNIT")}, nil
}

// offer reports the project's image and one free slot.
func (w *unitsWorker) offer(connection *websocket.Conn) error {
	digest := sha256.Sum256([]byte(w.image))
	pool := protocol.Pool{Type: protocol.TypePool, Projects: []protocol.PoolProject{{
		Project: w.project, Digests: map[string]string{w.image: "sha256:" + hex.EncodeToString(digest[:])},
	}}}
	if err := connection.WriteJSON(pool); err != nil {
		return fmt.Errorf("pool: %w", err)
	}
	return free(connection, 0)
}

func free(connection *websocket.Conn, seenSeq int64) error {
	report := protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 1, Free: 1, SeenSeq: seenSeq, Occupied: []uuid.UUID{}}
	if err := connection.WriteJSON(report); err != nil {
		return fmt.Errorf("capacity: %w", err)
	}
	return nil
}

// take ends an assignment at once and offers the slot again; other frames are ignored.
func (w *unitsWorker) take(ctx context.Context, connection *websocket.Conn, frame []byte) error {
	kind, err := protocol.TypeOf(frame)
	if err != nil || kind != protocol.TypeAssign {
		return err
	}
	var assign protocol.Assign
	if err := protocol.DecodeFrame(frame, &assign); err != nil {
		return err
	}
	switch assign.Kind {
	case protocol.KindBuild:
		err = w.build(ctx, connection, assign)
	case protocol.KindUnit:
		if assign.Unit.Directory == w.heldUnit {
			return send(connection, assign, "held by the first agent\n") // its slot stays taken
		}
		err = w.unit(ctx, connection, assign)
	default:
		err = errors.New("not a units run's")
	}
	if err != nil {
		return fmt.Errorf("assignment of kind %s: %w", assign.Kind, err)
	}
	return free(connection, assign.Seq)
}

func binaryOf(directory string) []byte { return []byte("test binary of " + directory) }

func (w *unitsWorker) build(ctx context.Context, connection *websocket.Conn, assign protocol.Assign) error {
	var report []units.ReportEntry
	var binaries []units.BuiltBinary
	for index, directory := range assign.Build.Plan.Candidates {
		content := binaryOf(directory)
		sum := sha256.Sum256(content)
		sha := hex.EncodeToString(sum[:])
		query := url.Values{"assignment": {assign.Assignment.String()}, "name": {"binaries/" + units.BinaryName(index)}}
		if err := w.transfer(ctx, http.MethodPut, sha, query, content); err != nil {
			return err
		}
		report = append(report, units.ReportEntry{
			Directory: directory, ImportPath: path.Join(unitsModule, directory), State: units.StateCompiled, Tests: true, Binary: &index,
		})
		binaries = append(binaries, units.BuiltBinary{Index: index, SHA256: sha, Bytes: int64(len(content))})
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		return err
	}
	results, err := units.EncodeBuildResults(units.BuildResults{Report: encoded, Binaries: binaries, Logs: []units.CompileLog{}})
	if err != nil {
		return err
	}
	return finish(connection, assign, units.OutcomeGreen, results)
}

func (w *unitsWorker) unit(ctx context.Context, connection *websocket.Conn, assign protocol.Assign) error {
	if err := w.transfer(ctx, http.MethodGet, assign.Unit.Binary.SHA256, url.Values{"assignment": {assign.Assignment.String()}}, nil); err != nil {
		return err
	}
	directory := assign.Unit.Directory
	outcome, exit, output := units.OutcomeGreen, 0, "=== RUN   "+failedTest+"\n--- PASS: "+failedTest+"\nPASS\n"
	evidence := units.Evidence{Complete: true, Passed: 1}
	if directory == w.redUnit {
		outcome, exit = units.OutcomeRed, 1
		output = "=== RUN   " + failedTest + "\n    sum_test.go:9: 2+2 = 5 in " + directory + "\n--- FAIL: " + failedTest + "\nFAIL\n"
		evidence = units.Evidence{Complete: true, Failed: 1, Tests: []units.TestResult{{Name: failedTest, Result: "FAIL", Elapsed: time.Millisecond}}}
	}
	evidence.Outcome = outcome
	if err := send(connection, assign, output); err != nil {
		return err
	}
	results, err := units.EncodeUnitRunResults(units.UnitRunResults{ExitStatus: exit, Evidence: evidence, Notice: units.NotCachedNotice})
	if err != nil {
		return err
	}
	return finish(connection, assign, outcome, results)
}

// send writes output as the start of the assignment's log.
func send(connection *websocket.Conn, assign protocol.Assign, output string) error {
	log := protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte(output)}
	if err := connection.WriteMessage(websocket.BinaryMessage, protocol.EncodeLog(log)); err != nil {
		return fmt.Errorf("log: %w", err)
	}
	return nil
}

// finish ends the assignment with its results and its log, as an agent does (B123).
func finish(connection *websocket.Conn, assign protocol.Assign, outcome units.Outcome, results []byte) error {
	frame, reference, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, results)
	if err != nil {
		return err
	}
	exit := 0
	if outcome == units.OutcomeRed {
		exit = 1
	}
	for _, message := range []any{
		frame,
		protocol.Finished{
			Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
			Outcome: protocol.Outcome{Verdict: string(outcome), ExitCode: &exit}, UnitResults: &reference,
		},
		protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence},
	} {
		if err := connection.WriteJSON(message); err != nil {
			return fmt.Errorf("finish: %w", err)
		}
	}
	return nil
}

// transfer moves a test binary between the agent and the server for an assignment (B144).
func (w *unitsWorker) transfer(ctx context.Context, method, sha string, query url.Values, content []byte) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, w.base+"/api/v1/agents/blobs/"+sha+"?"+query.Encode(), bytes.NewReader(content)) //nolint:gosec // G704: the journey's own server, from its environment
	if err != nil {
		return err
	}
	request.SetBasicAuth("agent", w.key)
	response, err := http.DefaultClient.Do(request) //nolint:gosec // G704: as above
	if err != nil {
		return fmt.Errorf("%s the binary: %w", method, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("%s the binary: %w", method, err)
	}
	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%s the binary: %s: %s", method, response.Status, body)
	}
	return nil
}
