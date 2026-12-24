package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
)

// AssignedRun is what an agent's running assignment is of: the run, its project, and whether the
// assignment is a unit run's build, with the fence it runs under. Authorize names the assignment
// besides, and who the agent acts as.
type AssignedRun struct {
	Run     uuid.UUID
	Project uuid.UUID
	Build   bool
	Fence   int64

	Assignment uuid.UUID
	Caller     *auth.Identity
}

// holder is the assignment as the record checks it, for an upload and a read alike.
func (a AssignedRun) holder() model.BlobWriter {
	return model.BlobWriter{Assignment: a.Assignment, Agent: a.Caller.UserID, Fence: a.Fence}
}

// AgentAssignments says what an agent's running assignment is of.
type AgentAssignments interface {
	Assigned(agent, assignment uuid.UUID) (AssignedRun, bool)
}

// RunBlobs is the record of which files a run has (repository.RunBlobRepository).
type RunBlobs interface {
	Record(ctx context.Context, blob model.RunBlob, writer model.BlobWriter, maximum int64, publish func() error) error
	Held(ctx context.Context, run uuid.UUID, name string) (int64, error)
	Size(ctx context.Context, run uuid.UUID, sha256 string, reader model.BlobWriter) (int64, error)
	Named(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error)
	DropEndedTransient(ctx context.Context) (int64, error)
	RemoveOverTotal(ctx context.Context, maximum int64) (model.BlobTrim, error)
	RemoveExpiredPartFiles(ctx context.Context, kept, preparing time.Duration) (model.BlobTrim, error)
	NamedBytes(ctx context.Context) (named, open int64, err error)
}

// BlobRoom reserves room on the data volume for an upload (RoomLedger).
type BlobRoom interface {
	ReserveAbove(size, floor int64) (func(), error)
}

// AgentBlobs takes and serves the files between agents (design B144): a run's agent puts files of
// its run and reads them back, by their sha256. A run has no parts yet, so it reads its own only.
type AgentBlobs struct {
	gate        ProjectGate
	complete    func() bool // nil: always complete
	keys        *KeyService
	assignments AgentAssignments
	record      RunBlobs
	store       *blobs.Store
	room        BlobRoom
	bounds      model.BlobBounds
}

// AgentBlobsOptions are NewAgentBlobs' dependencies, all required.
type AgentBlobsOptions struct {
	// Gate, when set, keeps the downloads of a project out until the server has caught up with it
	// (B166).
	Gate ProjectGate
	// Complete, when set, says false while a file the record names may still be on its way here
	// from another replica (B166): then it is not lost, the agent asks again.
	Complete    func() bool
	KeyService  *KeyService
	Assignments AgentAssignments
	Record      RunBlobs
	Store       *blobs.Store
	Room        BlobRoom
	Bounds      model.BlobBounds
}

// NewAgentBlobs checks the options.
func NewAgentBlobs(options *AgentBlobsOptions) (*AgentBlobs, error) {
	if options == nil || options.KeyService == nil || options.Assignments == nil || options.Record == nil || options.Store == nil || options.Room == nil {
		return nil, errors.New("agent blobs: KeyService, Assignments, Record, Store and Room are required")
	}
	if options.Bounds.FileBytes <= 0 || options.Bounds.RunBytes <= 0 || options.Bounds.DiskFloor < 0 {
		return nil, errors.New("agent blobs: bounds are required")
	}
	return &AgentBlobs{
		keys: options.KeyService, assignments: options.Assignments, record: options.Record,
		store: options.Store, room: options.Room, bounds: options.Bounds, gate: cmp.Or(options.Gate, ProjectGate(openGate{})), complete: options.Complete,
	}, nil
}

// Authorize answers what the assignment of the agent key that secret is, is of:
// auth.ErrUnauthenticated for anything but an active key of the role agent, model.ErrNotFound for
// an assignment the agent does not hold or one of a project its key does not allow (B175), an
// unknown one alike.
func (a *AgentBlobs) Authorize(ctx context.Context, secret string, assignment uuid.UUID) (AssignedRun, error) {
	key, err := authenticateAgent(ctx, a.keys, secret)
	if err != nil {
		return AssignedRun{}, fmt.Errorf("agent blobs: %w", err)
	}
	wideevent.FromContext(ctx).UUID("agent.key", key.ID).UUID("assignment.id", assignment)
	assigned, held := a.assignments.Assigned(key.ID, assignment)
	if !held {
		return AssignedRun{}, fmt.Errorf("agent blobs: the agent holds no assignment %s: %w", assignment, model.ErrNotFound)
	}
	wideevent.FromContext(ctx).UUID("run.id", assigned.Run).UUID("project.id", assigned.Project)
	if err := allowedByKey(ctx, a.keys, *key, assigned.Project); err != nil {
		return AssignedRun{}, fmt.Errorf("agent blobs: %w", err)
	}
	assigned.Assignment, assigned.Caller = assignment, actor.IdentityOf(*key)
	return assigned, nil
}

// Upload is one file an agent puts: the run's name for it, the sha256 and count of its bytes, and
// the bytes, which are not read when the project has them already.
type Upload struct {
	Name       string
	SHA256     string
	Bytes      int64
	Executable bool
	Content    io.Reader
}

// Put records the file for the assignment's run and says whether its bytes were read and kept.
// model.ErrNotFound when the assignment ended while the bytes came, model.ErrTooLarge over a bound, model.ErrNoRoom when the data volume would fall under its floor,
// blobs.ErrMismatch for other bytes than the hash's.
func (a *AgentBlobs) Put(ctx context.Context, assigned AssignedRun, upload Upload) (bool, error) {
	// The write is the agent's: its key, revoked meanwhile, ends it, and the audit names it.
	ctx = auth.WithIdentity(ctx, assigned.Caller)
	writer := assigned.holder()
	blob := model.RunBlob{Run: assigned.Run, Name: upload.Name, SHA256: upload.SHA256, Executable: upload.Executable, Transient: assigned.Build}
	size, known, err := a.store.Keep(assigned.Project, upload.SHA256)
	if err != nil {
		return false, err
	}
	// one of another size is damaged (or the upload names other bytes): read and put in its place
	if known && size == upload.Bytes {
		blob.Bytes = size
		return false, a.record.Record(ctx, blob, writer, a.bounds.RunBytes, func() error { return nil })
	}
	// Refused before a byte is read; the record decides again under the run's lock.
	held, err := a.record.Held(ctx, assigned.Run, upload.Name)
	if err != nil {
		return false, err
	}
	if upload.Bytes > a.bounds.FileBytes || held+upload.Bytes > a.bounds.RunBytes {
		return false, fmt.Errorf("agent blobs: %d bytes beside the run's %d: %w", upload.Bytes, held, model.ErrTooLarge)
	}
	release, err := a.room.ReserveAbove(upload.Bytes, a.bounds.DiskFloor)
	if err != nil {
		return false, err
	}
	defer release()
	staged, err := a.store.Stage(assigned.Project, upload.SHA256, upload.Content)
	if err != nil {
		return false, err
	}
	blob.Bytes = staged.Size
	err = a.record.Record(ctx, blob, writer, a.bounds.RunBytes, staged.Publish)
	if err := errors.Join(err, staged.Discard()); err != nil {
		return false, err
	}
	return true, nil
}

// DropEndedTransient, RemoveExpiredPartFiles, RemoveOverTotal, NamedBytes, Named and Removing are housekeeping's sweep of the files
// (BlobSweeper).
func (a *AgentBlobs) DropEndedTransient(ctx context.Context) (int64, error) {
	return a.record.DropEndedTransient(ctx)
}

// RemoveExpiredPartFiles takes the files of parts whose split run ended longer than they keep them
// (B140).
func (a *AgentBlobs) RemoveExpiredPartFiles(ctx context.Context, kept, preparing time.Duration) (model.BlobTrim, error) {
	return a.record.RemoveExpiredPartFiles(ctx, kept, preparing)
}

// NamedBytes is what the record names, and how much of it runs that have not ended hold (B144).
func (a *AgentBlobs) NamedBytes(ctx context.Context) (named, open int64, err error) {
	return a.record.NamedBytes(ctx)
}

// RemoveOverTotal takes ended runs' files until the record names at most maximum bytes (B144).
func (a *AgentBlobs) RemoveOverTotal(ctx context.Context, maximum int64) (model.BlobTrim, error) {
	return a.record.RemoveOverTotal(ctx, maximum)
}

// Named answers which of the hashes a run of the project names.
func (a *AgentBlobs) Named(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error) {
	return a.record.Named(ctx, project, hashes)
}

// Removing runs remove, which may take the project's file name, with no blob being kept or
// published meanwhile.
func (a *AgentBlobs) Removing(project uuid.UUID, name string, remove func(gone func())) {
	a.store.Removing(project, name, remove)
}

// Publish tells publisher of every file put and removed from now on (B166). It is set before
// anything serves.
func (a *AgentBlobs) Publish(publisher blobs.Publisher) {
	a.store.Publish(publisher)
}

// Open opens a file of the assignment's run by its hash, model.ErrNotFound when the run has none
// of it.
func (a *AgentBlobs) Open(ctx context.Context, assigned AssignedRun, sha256 string) (*os.File, int64, error) {
	if err := a.gate.Ready(assigned.Project); err != nil {
		return nil, 0, err
	}
	if !a.gate.Assignable(assigned.Run, uuid.Nil) {
		return nil, 0, model.ErrCatchingUp
	}
	size, err := a.record.Size(ctx, assigned.Run, sha256, assigned.holder())
	if err != nil {
		return nil, 0, err
	}
	// asked before the open: a file that arrives between the two is not answered as lost
	complete := a.complete == nil || a.complete()
	file, err := a.openWhole(assigned.Project, sha256, size)
	if errors.Is(err, model.ErrNotFound) && !complete {
		return nil, 0, model.ErrCatchingUp
	}
	if err != nil {
		return nil, 0, err
	}
	return file, size, nil
}

// openWhole opens the project's file of that hash, model.ErrNotFound also for one that has not the
// size the record names: cut or torn, as good as missing.
func (a *AgentBlobs) openWhole(project uuid.UUID, sha256 string, size int64) (*os.File, error) {
	file, err := a.store.Open(project, sha256)
	if err != nil {
		return nil, err
	}
	information, err := file.Stat()
	if err == nil && information.Size() != size {
		err = fmt.Errorf("agent blobs: the file %s has %d bytes of %d: %w", sha256, information.Size(), size, model.ErrNotFound)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}
