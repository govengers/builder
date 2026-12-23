// Package blobs keeps the files between agents (design B144) on the data volume, each once per
// project under its sha256: <directory>/<project id>/<sha256>.
package blobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

const (
	// DirectoryName is the store's directory in the data directory.
	DirectoryName = "blobs"
	// uploadPrefix names a file that is still being written; no sha256 starts with a dot.
	uploadPrefix = ".upload-"
	// sweepBatch bounds the hashes one question for the named ones carries.
	sweepBatch = 500
)

// ErrMismatch is content that does not have the hash it was given under.
var ErrMismatch = errors.New("the content does not have the hash")

// Store is the blobs of one data directory.
type Store struct {
	directory string
	// removing holds a blob's last look and its removal together against Keep.
	removing sync.Mutex
}

// NewStore is the store in directory, which the first write creates.
func NewStore(directory string) (*Store, error) {
	if directory == "" {
		return nil, errors.New("blobs: a directory is required")
	}
	return &Store{directory: directory}, nil
}

// Keep answers the size of a blob the project has, and marks it as used now, so no sweep takes it
// while its row is being written; false when the project has none of the hash.
func (s *Store) Keep(project uuid.UUID, hash string) (int64, bool, error) {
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

// Write reads content to its end into the project's blob of hash: ErrMismatch for other bytes,
// which leaves nothing, as does any other failure.
func (s *Store) Write(project uuid.UUID, hash string, content io.Reader) (size int64, err error) {
	directory := filepath.Join(s.directory, project.String())
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return 0, fmt.Errorf("blobs: %w", err)
	}
	file, err := os.CreateTemp(directory, uploadPrefix+"*")
	if err != nil {
		return 0, fmt.Errorf("blobs: %w", err)
	}
	kept := false
	defer func() {
		if !kept {
			err = errors.Join(err, os.Remove(file.Name()))
		}
	}()
	digest := sha256.New()
	size, err = io.Copy(io.MultiWriter(file, digest), content)
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return 0, fmt.Errorf("blobs: write %s: %w", hash, err)
	}
	if written := hex.EncodeToString(digest.Sum(nil)); written != hash {
		return 0, fmt.Errorf("blobs: %s was sent as %s: %w", written, hash, ErrMismatch)
	}
	if err := os.Rename(file.Name(), s.path(project, hash)); err != nil {
		return 0, fmt.Errorf("blobs: %w", err)
	}
	kept = true
	return size, nil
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

// Named answers which of the hashes a row of the project still names.
type Named func(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error)

// Swept is one file a Sweep removed.
type Swept struct {
	Project uuid.UUID
	Name    string
	Bytes   int64
}

// Sweep removes the blobs that were last used before the time and that no row names, and the
// uploads nobody finished since then. It goes on past a failure and answers every one.
func (s *Store) Sweep(ctx context.Context, before time.Time, named Named) ([]Swept, error) {
	projects, err := os.ReadDir(s.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("blobs: %w", err)
	}
	var swept []Swept
	var failures error
	for _, entry := range projects {
		project, err := uuid.Parse(entry.Name())
		if err != nil || !entry.IsDir() {
			continue
		}
		removed, err := s.sweepProject(ctx, project, before, named)
		swept, failures = append(swept, removed...), errors.Join(failures, err)
	}
	return swept, failures
}

func (s *Store) sweepProject(ctx context.Context, project uuid.UUID, before time.Time, named Named) ([]Swept, error) {
	entries, err := os.ReadDir(filepath.Join(s.directory, project.String()))
	if err != nil {
		return nil, fmt.Errorf("blobs: %w", err)
	}
	var old, abandoned []string
	for _, entry := range entries {
		information, err := entry.Info()
		if err != nil || !information.Mode().IsRegular() || !information.ModTime().Before(before) {
			continue // gone meanwhile, or too young
		}
		switch {
		case strings.HasPrefix(entry.Name(), uploadPrefix):
			abandoned = append(abandoned, entry.Name())
		case model.IsSHA256(entry.Name()):
			old = append(old, entry.Name())
		}
	}
	candidates := abandoned
	for len(old) > 0 {
		batch := old[:min(len(old), sweepBatch)]
		old = old[len(batch):]
		kept, err := named(ctx, project, batch)
		if err != nil {
			return nil, err
		}
		for _, hash := range batch {
			if !kept[hash] {
				candidates = append(candidates, hash)
			}
		}
	}
	var swept []Swept
	var failures error
	for _, name := range candidates {
		size, removed, err := s.remove(s.path(project, name), before)
		failures = errors.Join(failures, err)
		if removed {
			swept = append(swept, Swept{Project: project, Name: name, Bytes: size})
		}
	}
	return swept, failures
}

// remove removes the file unless it was used since before.
func (s *Store) remove(path string, before time.Time) (int64, bool, error) {
	s.removing.Lock()
	defer s.removing.Unlock()
	information, err := os.Stat(path)
	if err == nil && !information.ModTime().Before(before) {
		return 0, false, nil
	}
	if err == nil {
		err = os.Remove(path)
	}
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("blobs: %w", err)
	}
	return information.Size(), true, nil
}

func (s *Store) path(project uuid.UUID, name string) string {
	return filepath.Join(s.directory, project.String(), name)
}
