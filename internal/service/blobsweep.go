package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
)

// blobGrace is how long a blob no row names is left alone: its row may still be on its way.
const blobGrace = time.Hour

// sweepBlobs drops the build files of ended runs, then removes the blobs no row names and the
// unfinished uploads, neither used within blobGrace (B144): the rows of a pruned run go with its
// files, their bytes here. It removes as every step of a pass does (B75): through the data
// directory's handle, following no link, each file by its identity. A project that failed does
// not stop the others.
func (s *HousekeepingService) sweepBlobs(ctx context.Context, removing remover, report *passReport) error {
	if _, err := s.blobs.DropEndedTransient(ctx); err != nil {
		report.failures = append(report.failures, err)
	}
	root, _, err := removing.openDirectory(removing.data, blobs.DirectoryName, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		report.failures = append(report.failures, err)
		return nil
	}
	defer func() { _ = root.Close() }() // a directory handle
	projects, err := directoryIDs(ctx, root)
	if err != nil {
		return err
	}
	for _, project := range projects {
		if err := s.sweepProjectBlobs(ctx, removing, root, project, report); err != nil {
			report.failures = append(report.failures, fmt.Errorf("sweep the files of project %s: %w", project, err))
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *HousekeepingService) sweepProjectBlobs(ctx context.Context, removing remover, root *os.Root, project uuid.UUID, report *passReport) error {
	directory, _, err := removing.openDirectory(root, project.String(), false)
	if err != nil {
		return err
	}
	defer func() { _ = directory.Close() }() // a directory handle
	names, err := directoryNames(ctx, directory, func(name string) bool { return blobs.IsUpload(name) || model.IsSHA256(name) })
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(names, recordBatch) {
		if err := ctx.Err(); err != nil {
			return err
		}
		var hashes []string
		for _, name := range batch {
			if !blobs.IsUpload(name) {
				hashes = append(hashes, name)
			}
		}
		named, err := s.blobs.Named(ctx, project, hashes)
		if err != nil {
			return err
		}
		for _, name := range batch {
			if !named[name] {
				s.removeBlob(ctx, removing, directory, filepath.Join(blobs.DirectoryName, project.String(), name), report)
			}
		}
	}
	return nil
}

// removeBlob removes the file at path, in the directory, unless it was used since the grace.
func (s *HousekeepingService) removeBlob(ctx context.Context, removing remover, directory *os.Root, path string, report *passReport) {
	if ctx.Err() != nil {
		return
	}
	s.blobs.Removing(func() {
		information, err := directory.Lstat(filepath.Base(path))
		if errors.Is(err, fs.ErrNotExist) || err == nil && !information.ModTime().Before(s.now().Add(-blobGrace)) {
			return
		}
		if err != nil {
			report.failures = append(report.failures, err)
			return
		}
		report.discard(ctx, removing, path, information, model.RemovedBlob)
	})
}
