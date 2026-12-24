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

// The files of an assignment in the agent's directory `<data>/agent/runs/<assignment id>/` (B84,
// B86, B89, B130).
const (
	outcomeFile  = "outcome.json"
	resultsFile  = "units.json"
	releasedFile = "released"
	logName      = "log" // runlog's, rooted at the agent's directory
)

// RunDirectory is the assignment's directory in the agent's directory.
func RunDirectory(agentDirectory string, assignment uuid.UUID) string {
	return filepath.Join(agentDirectory, "runs", assignment.String())
}

// WriteOutcome keeps the run's decided verdict durably until `settled` (B86), as the hello holds
// it after a restart: written to a temporary file, synced, renamed over outcome.json and the path
// synced, so a crash leaves either none or the whole of it.
func WriteOutcome(directory string, outcome protocol.Held) error {
	return writeDurably(directory, outcomeFile, struct {
		protocol.Held
		Run uuid.UUID `json:"run"`
	}{outcome, outcome.Assignment})
}

// ReadOutcome reads the run's kept outcome; os.ErrNotExist when there is none.
func ReadOutcome(directory string) (protocol.Held, error) {
	var outcome protocol.Held
	return outcome, readKept(filepath.Join(directory, outcomeFile), &outcome, &outcome.Assignment)
}

// WriteUnitResults keeps an assignment's results durably before its outcome names them (B123), as
// WriteOutcome does.
func WriteUnitResults(directory string, results protocol.UnitResults) error {
	return writeDurably(directory, resultsFile, results)
}

// ReadUnitResults reads the assignment's kept results; os.ErrNotExist when there are none.
func ReadUnitResults(directory string) (protocol.UnitResults, error) {
	var results protocol.UnitResults
	_, err := readJSON(filepath.Join(directory, resultsFile), &results)
	return results, err
}

// WriteReleased keeps the sandbox's removal durably until the leader acknowledges it (B84), as
// WriteOutcome does.
func WriteReleased(directory string, released protocol.Released) error {
	return writeDurably(directory, releasedFile, struct {
		protocol.Released
		Run uuid.UUID `json:"run"`
	}{released, released.Assignment})
}

// ReadReleased reads the run's kept release; os.ErrNotExist when there is none.
func ReadReleased(directory string) (protocol.Released, error) {
	var released protocol.Released
	return released, readKept(filepath.Join(directory, releasedFile), &released, &released.Assignment)
}

func writeDurably(directory, name string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	return writeFileDurably(directory, name, data)
}

// writeFileDurably replaces directory's file name with data: a reader finds the old content or the
// whole new one, and the new one is on the drive once it answers nil.
func writeFileDurably(directory, name string, data []byte) error {
	temporary, err := createIn(directory, name)
	if err != nil {
		return err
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

// createAttempts bounds how often a run's directory is made again when it went between its
// creation and the temporary file's: a removal of the run's last file removes its empty directory
// (removeDurably), and a newer fence of the run may write in it meanwhile (B89).
const createAttempts = 3

// directoryMade, nil outside tests, is called between a run's directory and its temporary file.
var directoryMade func()

// createIn makes the directory and a temporary file for name in it, making the directory again
// when it was removed in between; once the file is in it, no removal of an empty directory takes it.
func createIn(directory, name string) (*os.File, error) {
	var err error
	for range createAttempts {
		if err = os.MkdirAll(directory, 0o750); err != nil {
			return nil, fmt.Errorf("create %s: %w", directory, err)
		}
		if directoryMade != nil {
			directoryMade()
		}
		var temporary *os.File
		if temporary, err = os.CreateTemp(directory, name+".*"); err == nil {
			return temporary, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			break
		}
	}
	return nil, fmt.Errorf("write %s: %w", name, err)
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

// WriteOutcome and WriteReleased also write the assignment's id as "run", the field a version-1
// agent reads: while an assignment's id is its run's (M3, B130) a downgrade finds its kept files.
// W11's assignments of units have ids of their own; their files drop the field.

// readKept reads a kept file into value, whose assignment id is at assignment. A file a version-1
// agent wrote names it "run" (B130): an M3 assignment's id is its run's, so it reads unchanged.
func readKept(path string, value any, assignment *uuid.UUID) error {
	data, err := readJSON(path, value)
	if err != nil || *assignment != uuid.Nil {
		return err
	}
	var legacy struct {
		Run uuid.UUID `json:"run"`
	}
	if err := json.Unmarshal(data, &legacy); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}
	if legacy.Run == uuid.Nil { // a hello holding it would be refused with 1007 at every dial
		return fmt.Errorf("decode %s: it names no assignment", path)
	}
	*assignment = legacy.Run
	return nil
}

func readJSON(path string, value any) ([]byte, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the agent's own directory
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	return data, nil
}

// RemoveOutcome removes the run's kept outcome once the leader settled it (B86); none is no error.
func RemoveOutcome(directory string) error {
	return removeDurably(directory, outcomeFile)
}

// RemoveUnitResults removes the assignment's kept results with its outcome (B123); none is no
// error. Either order recovers from an end between the two: an outcome without its results is not
// restored and is removed at the next start, results without an outcome go with the start's sweep
// (Executor.RemoveOrphanLogs).
func RemoveUnitResults(directory string) error {
	return removeDurably(directory, resultsFile)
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
// again; then it removes the directory if it is empty, the last of the run's files gone, and syncs
// its parent. A file already gone is no error, and its directory's sync and removal are done all
// the same: a retry after a failed sync finishes them. A directory already gone is none either:
// the run's files have removers of their own, and two may find it empty at once.
func removeDurably(directory, name string) error {
	if err := os.Remove(filepath.Join(directory, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove %s: %w", name, err)
	}
	if err := syncDirectory(directory); err != nil {
		if errors.Is(err, os.ErrNotExist) { // the directory is gone too: its parent's sync may not be
			return syncDirectory(filepath.Dir(directory))
		}
		return err
	}
	if err := os.Remove(directory); err != nil && !errors.Is(err, os.ErrNotExist) {
		if errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, os.ErrExist) {
			return nil // another file of the run is still there
		}
		return fmt.Errorf("remove the run's directory: %w", err)
	}
	return syncDirectory(filepath.Dir(directory)) // the directory's removal durable, as its creation is
}
