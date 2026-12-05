package execute

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
)

// The files of a run in the agent's directory `<data>/agent/runs/<run id>/` (B84, B86, B89).
const (
	outcomeFile  = "outcome.json"
	releasedFile = "released"
)

// Outcome is a run's decided verdict as the agent keeps it until `settled` (B86): written and
// synced before `finished` is sent, and held in every hello after a restart.
type Outcome struct {
	Run      uuid.UUID        `json:"run"`
	Fence    int64            `json:"fence"`
	Outcome  protocol.Outcome `json:"outcome"`
	Digest   string           `json:"digest"`
	LogBytes int64            `json:"logBytes"`
	Stages   json.RawMessage  `json:"stages"`
}

// Released is a sandbox's removal as the agent keeps it until the leader acknowledges it (B84).
type Released struct {
	Run     uuid.UUID       `json:"run"`
	Fence   int64           `json:"fence"`
	Sandbox uuid.UUID       `json:"sandbox"`
	Facts   json.RawMessage `json:"facts"`
}

// RunDirectory is the run's directory in the agent's directory.
func RunDirectory(agentDirectory string, run uuid.UUID) string {
	return filepath.Join(agentDirectory, "runs", run.String())
}

// WriteOutcome keeps the run's outcome durably: written to a temporary file, synced, renamed over
// outcome.json and the directory synced, so a crash leaves either none or the whole of it.
func WriteOutcome(directory string, outcome Outcome) error {
	return writeDurably(directory, outcomeFile, outcome)
}

// ReadOutcome reads the run's kept outcome; os.ErrNotExist when there is none.
func ReadOutcome(directory string) (Outcome, error) {
	var outcome Outcome
	return outcome, readJSON(filepath.Join(directory, outcomeFile), &outcome)
}

// WriteReleased keeps the sandbox's removal durably, as WriteOutcome does.
func WriteReleased(directory string, released Released) error {
	return writeDurably(directory, releasedFile, released)
}

// ReadReleased reads the run's kept release; os.ErrNotExist when there is none.
func ReadReleased(directory string) (Released, error) {
	var released Released
	return released, readJSON(filepath.Join(directory, releasedFile), &released)
}

func writeDurably(directory, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return fmt.Errorf("create %s: %w", directory, err)
	}
	temporary, err := os.CreateTemp(directory, name+".*")
	if err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	_, err = temporary.Write(data)
	err = errors.Join(err, temporary.Sync(), temporary.Close())
	if err == nil {
		err = os.Rename(temporary.Name(), filepath.Join(directory, name))
	}
	if err != nil {
		_ = os.Remove(temporary.Name())
		return fmt.Errorf("write %s: %w", name, err)
	}
	return syncUp(directory)
}

// durableAncestors is how many ancestors of a run's directory a write syncs: `runs/`, the agent's
// directory and the data directory, whose own entry the operator made durable before the agent
// started (B80): the known durable root.
const durableAncestors = 3

// syncUp syncs the run's directory, then each ancestor up to the data directory, at every write:
// whoever created a directory on the path, this write or another, and whether an earlier write's
// sync failed, the file's whole path is durable once it answers nil (B86).
func syncUp(directory string) error {
	if err := syncDirectory(directory); err != nil {
		return err
	}
	for range durableAncestors {
		parent := filepath.Dir(directory)
		if parent == directory {
			return nil
		}
		if err := syncDirectory(parent); err != nil {
			return err
		}
		directory = parent
	}
	return nil
}

// syncDirectory syncs a directory's entries; a variable, the tests' seam (export_test.go).
var syncDirectory = syncDirectoryEntries

func syncDirectoryEntries(directory string) error {
	handle, err := os.Open(directory) //nolint:gosec // G304: the agent's own directory
	if err != nil {
		return fmt.Errorf("sync %s: %w", directory, err)
	}
	return errors.Join(handle.Sync(), handle.Close())
}

func readJSON(path string, value any) error {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the agent's own directory
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	return nil
}
