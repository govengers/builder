package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
)

// FileStore keeps the state machine's outcomes and releases in the run directories of
// `<agent directory>/runs/` (B84, B86): one outcome and one release per run, of the fence it names.
// A file that cannot be read is said on a wide event and left out, so one damaged run does not
// keep the agent from starting.
type FileStore struct {
	directory string
	emitter   wideevent.Emitter
	// mutex keeps a removal of one fence's file from removing another fence's written meanwhile.
	mutex sync.Mutex
}

var _ runs.Store = (*FileStore)(nil)

// NewFileStore keeps the files below agentDirectory, `<data>/agent`.
func NewFileStore(agentDirectory string, emitter wideevent.Emitter) *FileStore {
	return &FileStore{directory: agentDirectory, emitter: emitter}
}

// WriteOutcome implements runs.Store.
func (s *FileStore) WriteOutcome(held protocol.Held) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return execute.WriteOutcome(execute.RunDirectory(s.directory, held.Assignment), held)
}

// RemoveOutcome implements runs.Store: only the outcome of the pair's fence.
func (s *FileStore) RemoveOutcome(pair runs.Pair) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	directory := execute.RunDirectory(s.directory, pair.Assignment)
	// The results first, each file by its own fence: a late removal of an older fence never takes
	// the next fence's (B123).
	results, err := execute.ReadUnitResults(directory)
	removable, guarded := guard(err, results.Fence, pair)
	if guarded != nil {
		return guarded
	}
	if removable {
		if err := execute.RemoveUnitResults(directory); err != nil {
			return err
		}
	}
	held, err := execute.ReadOutcome(directory)
	if removable, guarded := guard(err, held.Fence, pair); !removable {
		return guarded
	}
	return execute.RemoveOutcome(directory)
}

// Outcomes implements runs.Store.
func (s *FileStore) Outcomes() ([]protocol.Held, error) {
	var outcomes []protocol.Held
	err := s.each("agent.store.outcome", func(directory string) error {
		held, err := execute.ReadOutcome(directory)
		if err == nil {
			outcomes = append(outcomes, held)
		}
		return err
	})
	return outcomes, err
}

// WriteUnitResults implements runs.Store.
func (s *FileStore) WriteUnitResults(results protocol.UnitResults) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return execute.WriteUnitResults(execute.RunDirectory(s.directory, results.Assignment), results)
}

// UnitResults implements runs.Store.
func (s *FileStore) UnitResults(pair runs.Pair) (protocol.UnitResults, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return execute.ReadUnitResults(execute.RunDirectory(s.directory, pair.Assignment))
}

// WriteReleased implements runs.Store.
func (s *FileStore) WriteReleased(released protocol.Released) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return execute.WriteReleased(execute.RunDirectory(s.directory, released.Assignment), released)
}

// RemoveReleased implements runs.Store: only the release of the pair's fence.
func (s *FileStore) RemoveReleased(pair runs.Pair) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	directory := execute.RunDirectory(s.directory, pair.Assignment)
	released, err := execute.ReadReleased(directory)
	if removable, guarded := guard(err, released.Fence, pair); !removable {
		return guarded
	}
	return execute.RemoveReleased(directory)
}

// guard decides a removal of the pair's file whose read answered err and fence: removable when the
// file is the pair's fence, gone (its directory's durability is finished all the same) or not
// JSON at all (no fence's: never restored, B86); another fence's stays; a file that cannot be read
// or decoded (valid JSON of a field's wrong type may still be another fence's) stays and its error
// is answered, as its fence cannot be verified.
func guard(err error, fence int64, pair runs.Pair) (removable bool, answer error) {
	var syntax *json.SyntaxError
	switch {
	case err == nil:
		return fence == pair.Fence, nil // another fence's stays
	case errors.Is(err, os.ErrNotExist), errors.As(err, &syntax):
		return true, nil
	default:
		return false, fmt.Errorf("read the file of %v to verify its fence: %w", pair, err)
	}
}

// Releases implements runs.Store.
func (s *FileStore) Releases() ([]protocol.Released, error) {
	var releases []protocol.Released
	err := s.each("agent.store.release", func(directory string) error {
		released, err := execute.ReadReleased(directory)
		if err == nil {
			releases = append(releases, released)
		}
		return err
	})
	return releases, err
}

// each reads every run directory with read; a missing file is none, another error is said on the
// wide event name and the run left out. Only the listing's own failure is an error.
func (s *FileStore) each(name string, read func(directory string) error) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	root := filepath.Join(s.directory, "runs")
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("list the runs' directories: %w", err)
	}
	for _, entry := range entries {
		assignment, parseErr := uuid.Parse(entry.Name())
		if !entry.IsDir() || parseErr != nil {
			continue
		}
		if err := read(filepath.Join(root, entry.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			we := wideevent.Begin(s.emitter, name)
			we.UUID("assignment.id", assignment).Bool("degraded", true).Failure(err)
			we.Emit()
		}
	}
	return nil
}
