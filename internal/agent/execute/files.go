package execute

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
)

// The files of a run in the agent's directory `<data>/agent/runs/<run id>/` (B84, B86, B89).
const (
	outcomeFile  = "outcome.json"
	releasedFile = "released"
	logName      = "log" // runlog's, rooted at the agent's directory
)

// RunDirectory is the run's directory in the agent's directory.
func RunDirectory(agentDirectory string, run uuid.UUID) string {
	return filepath.Join(agentDirectory, "runs", run.String())
}

// WriteOutcome keeps the run's decided verdict durably until `settled` (B86), as the hello holds
// it after a restart: written to a temporary file, synced, renamed over outcome.json and the path
// synced, so a crash leaves either none or the whole of it.
func WriteOutcome(directory string, outcome protocol.Held) error {
	return writeDurably(directory, outcomeFile, outcome)
}

// ReadOutcome reads the run's kept outcome; os.ErrNotExist when there is none.
func ReadOutcome(directory string) (protocol.Held, error) {
	var outcome protocol.Held
	return outcome, readJSON(filepath.Join(directory, outcomeFile), &outcome)
}

// WriteReleased keeps the sandbox's removal durably until the leader acknowledges it (B84), as
// WriteOutcome does.
func WriteReleased(directory string, released protocol.Released) error {
	return writeDurably(directory, releasedFile, released)
}

// ReadReleased reads the run's kept release; os.ErrNotExist when there is none.
func ReadReleased(directory string) (protocol.Released, error) {
	var released protocol.Released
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

// RemoveOutcome removes the run's kept outcome once the leader settled it (B86); none is no error.
func RemoveOutcome(directory string) error {
	return removeDurably(directory, outcomeFile)
}

// RemoveReleased removes the run's kept release once a delivered capacity reflected it (B84); none
// is no error.
func RemoveReleased(directory string) error {
	return removeDurably(directory, releasedFile)
}

// RemoveLog removes the run's log once the leader wants no more of it (B89): the relay's, after
// the pair was settled and its log copied; none is no error.
func RemoveLog(directory string) error {
	return removeDurably(directory, logName)
}

// removeDurably removes name from directory and syncs the directory, so a restart does not find it
// again; then it removes the directory if it is empty, the last of the run's files gone.
func removeDurably(directory, name string) error {
	if err := os.Remove(filepath.Join(directory, name)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("remove %s: %w", name, err)
	}
	if err := syncDirectory(directory); err != nil {
		return err
	}
	if err := os.Remove(directory); err != nil {
		if errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, os.ErrExist) {
			return nil // another file of the run is still there
		}
		return fmt.Errorf("remove the run's directory: %w", err)
	}
	return syncDirectory(filepath.Dir(directory)) // the directory's removal durable, as its creation is
}
