// Package blobs keeps the files between agents (design B144) on the data volume, each once per
// project under its sha256: <directory>/<project id>/<sha256>.
package blobs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
)

const (
	// DirectoryName is the store's directory in the data directory.
	DirectoryName = "blobs"
	// uploadPrefix names a file that is still being written; no sha256 starts with a dot.
	uploadPrefix = ".upload-"
)

// ErrMismatch is content that does not have the hash it was given under.
var ErrMismatch = errors.New("the content does not have the hash")

// Publisher is told of every blob a store put in place or removed, by its path below the data
// directory, from where that was done: what a standby copies (design B166). *replica.Feed
// satisfies it.
type Publisher interface {
	FilePut(name string, size int64)
	FileRemoved(name string)
}

// Store is the blobs of one data directory.
type Store struct {
	directory string
	// publisher, when set, is told of every blob put and removed (Publish).
	publisher Publisher
	// removing holds a blob's last look and its removal together against Keep.
	removing sync.Mutex
	// sync makes a directory's entries durable.
	sync func(directory string) error
}

// NewStore is the store in directory, which the first write creates.
func NewStore(directory string) (*Store, error) {
	if directory == "" {
		return nil, errors.New("blobs: a directory is required")
	}
	return &Store{directory: directory, sync: datadir.SyncDirectory}, nil
}

// Keep answers the size of a blob the project has, and marks it as used now, so no sweep takes it
// while its row is being written; false when the project has none of the hash. Its entry is synced
// again: the upload that put it there may have failed to, and a row is about to name it.
func (s *Store) Keep(project uuid.UUID, hash string) (int64, bool, error) {
	size, known, err := s.claim(project, hash)
	if err == nil && known {
		err = s.syncEntries(project)
	}
	if err != nil {
		return 0, false, err
	}
	return size, known, nil
}

// claim marks a blob the project has as used now, against a removal.
func (s *Store) claim(project uuid.UUID, hash string) (int64, bool, error) {
	s.removing.Lock()
	defer s.removing.Unlock()
	path := s.path(project, hash)
	information, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err == nil {
		now := time.Now()
		err = os.Chtimes(path, now, now)
	}
	if err != nil {
		return 0, false, fmt.Errorf("blobs: keep %s: %w", hash, err)
	}
	return information.Size(), true, nil
}

// Staged is a blob's bytes, read and checked, not yet in place.
type Staged struct {
	store     *Store
	project   uuid.UUID
	hash      string
	temporary string
	published bool
	Size      int64
}

// Stage reads content to its end into a file beside the project's blobs: ErrMismatch for other
// bytes than the hash's, which leaves nothing, as does any other failure. Discard what is staged.
func (s *Store) Stage(project uuid.UUID, hash string, content io.Reader) (staged *Staged, err error) {
	directory := filepath.Join(s.directory, project.String())
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("blobs: %w", err)
	}
	file, err := os.CreateTemp(directory, uploadPrefix+"*")
	if err != nil {
		return nil, fmt.Errorf("blobs: %w", err)
	}
	staged = &Staged{store: s, project: project, hash: hash, temporary: file.Name()}
	digest := sha256.New()
	staged.Size, err = io.Copy(io.MultiWriter(file, digest), content)
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		err = fmt.Errorf("blobs: write %s: %w", hash, err)
	} else if written := hex.EncodeToString(digest.Sum(nil)); written != hash {
		err = fmt.Errorf("blobs: %s was sent as %s: %w", written, hash, ErrMismatch)
	}
	if err != nil {
		return nil, errors.Join(err, staged.Discard())
	}
	return staged, nil
}

// Publish puts the staged bytes in place as the project's blob of their hash, durably. The
// publisher is told once the file is there, whatever the sync after it answers: a retry finds the
// file and tells nobody.
func (s *Staged) Publish() error {
	if s.published {
		return nil
	}
	store := s.store
	store.removing.Lock()
	defer store.removing.Unlock()
	now := time.Now() // used now: no sweep takes it while its row is being written
	if err := os.Chtimes(s.temporary, now, now); err != nil {
		return fmt.Errorf("blobs: %w", err)
	}
	if err := os.Rename(s.temporary, store.path(s.project, s.hash)); err != nil {
		return fmt.Errorf("blobs: %w", err)
	}
	s.published = true
	if store.publisher != nil {
		store.publisher.FilePut(published(s.project, s.hash), s.Size)
	}
	return store.syncEntries(s.project)
}

// Publish tells publisher from now on. It is set before anything serves.
func (s *Store) Publish(publisher Publisher) {
	s.publisher = publisher
}

// published is a blob's path below the data directory.
func published(project uuid.UUID, hash string) string {
	return path.Join(DirectoryName, project.String(), hash)
}

// syncEntries makes a blob's entry durable, as the row that names it is: the file's, its project's
// and the store's, whichever upload made them.
func (s *Store) syncEntries(project uuid.UUID) error {
	for _, made := range []string{filepath.Join(s.directory, project.String()), s.directory, filepath.Dir(s.directory)} {
		if err := s.sync(made); err != nil {
			return fmt.Errorf("blobs: sync %s: %w", made, err)
		}
	}
	return nil
}

// Discard removes what was not published.
func (s *Staged) Discard() error {
	if s.published {
		return nil
	}
	if err := os.Remove(s.temporary); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("blobs: %w", err)
	}
	return nil
}

// Open opens the project's blob of hash, model.ErrNotFound when it has none. What is open stays
// readable when a sweep removes it.
func (s *Store) Open(project uuid.UUID, hash string) (*os.File, error) {
	file, err := os.Open(s.path(project, hash))
	if errors.Is(err, fs.ErrNotExist) {
		err = model.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("blobs: open %s: %w", hash, err)
	}
	return file, nil
}

// Size is the size of the project's blob of hash as its file has it, false when it has none. Its
// bytes are not read.
func (s *Store) Size(project uuid.UUID, hash string) (int64, bool, error) {
	information, err := os.Stat(s.path(project, hash))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("blobs: size %s: %w", hash, err)
	}
	return information.Size(), true, nil
}

// Removing runs remove, which may take the project's file name, with no blob being kept or
// published meanwhile: a removal looks at a blob last and takes it inside one call. It calls gone
// once the file left its place, which is told to the publisher; an unfinished upload was never a
// blob.
func (s *Store) Removing(project uuid.UUID, name string, remove func(gone func())) {
	s.removing.Lock()
	defer s.removing.Unlock()
	remove(func() {
		if s.publisher != nil && !IsUpload(name) {
			s.publisher.FileRemoved(published(project, name))
		}
	})
}

// IsUpload says whether the name is of a file that was still being written.
func IsUpload(name string) bool {
	return strings.HasPrefix(name, uploadPrefix)
}

func (s *Store) path(project uuid.UUID, name string) string {
	return filepath.Join(s.directory, project.String(), name)
}
