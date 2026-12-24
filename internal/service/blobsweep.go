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
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
)

// blobGrace is how long a blob no row names is left alone: its row may still be on its way.
const blobGrace = time.Hour

// blobTotalTimeout bounds one removal between the passes.
const blobTotalTimeout = 5 * time.Minute

// KeepBlobTotal is the removal between the passes (B144): what sweepBlobs does, every few
// minutes, so ended unit runs' binaries and the files over the total do not wait for the daily
// pass.
func (s *HousekeepingService) KeepBlobTotal(ctx context.Context) error {
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, blobTotalTimeout)
	defer cancel()
	data, err := os.OpenRoot(s.data)
	if err != nil {
		return fmt.Errorf("open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	removing, err := s.remover.within(data)
	if err != nil {
		return err
	}
	defer func() { _ = removing.close() }() // a directory handle
	report := newPassReport()
	err = s.sweepBlobs(ctx, removing, report)
	s.metrics.observeRemovals(report)
	return errors.Join(err, errors.Join(report.failures...))
}

// removeFiles takes the files of parts past their time and then, with overTotal and a total set,
// the oldest ended runs' files, and says so on the event and in the metrics.
func (s *HousekeepingService) removeFiles(ctx context.Context, overTotal bool) error {
	we := wideevent.FromContext(ctx)
	// A removal that fails part way answers what it took until then.
	expired, err := s.blobs.RemoveExpiredPartFiles(ctx, model.PartFilesKept, model.PreparingFilesKept)
	s.metrics.trimmedRuns.Add(float64(len(expired.Runs)))
	if len(expired.Runs) > 0 {
		we.Int("housekeeping.blobs.expired_runs", len(expired.Runs)).Int64("housekeeping.blobs.expired_bytes", expired.Freed)
	}
	if err != nil {
		return err
	}
	if overTotal && s.blobsMaximum > 0 {
		trim, err := s.blobs.RemoveOverTotal(ctx, s.blobsMaximum)
		s.metrics.trimmedRuns.Add(float64(len(trim.Runs)))
		if len(trim.Runs) > 0 {
			we.Int("housekeeping.blobs.removed_runs", len(trim.Runs)).Int64("housekeeping.blobs.removed_files", trim.Files).
				Int64("housekeeping.blobs.removed_bytes", trim.Freed).String("housekeeping.blobs.oldest_removed_run", trim.Runs[0].String())
		}
		if err != nil {
			return err
		}
	}
	named, open, err := s.blobs.NamedBytes(ctx)
	if err != nil {
		return err
	}
	s.metrics.observeNamed(named, open, s.blobsMaximum)
	we.Int64("housekeeping.blobs.held_bytes", named)
	return nil
}

// sweepBlobs drops the build files of ended runs, the files of parts past their time and what is
// over the files' total, then removes the blobs no row names and the unfinished uploads, neither
// used within blobGrace (B144): the rows of a pruned run go with its files, their bytes here. It
// removes as every step of a pass does (B75): through the data directory's handle, following no
// link, each file by its identity. A project that failed does not stop the others.
func (s *HousekeepingService) sweepBlobs(ctx context.Context, removing remover, report *passReport) error {
	_, dropped := s.blobs.DropEndedTransient(ctx)
	if dropped != nil {
		// What a build alone needed goes before any run's files do: while it stays, the total is not
		// kept, and the next removal tries both again.
		report.failures = append(report.failures, dropped)
		wideevent.FromContext(ctx).Bool("housekeeping.blobs.total_skipped", true)
	}
	if err := s.removeFiles(ctx, dropped == nil); err != nil {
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
				s.removeBlob(ctx, removing, directory, storedFile{project: project, name: name}, report)
			}
		}
	}
	return nil
}

// storedFile is one file of the store's directory: a project's blob or unfinished upload.
type storedFile struct {
	project uuid.UUID
	name    string
}

// removeBlob removes the file, in its project's directory, unless it was used since the grace.
func (s *HousekeepingService) removeBlob(ctx context.Context, removing remover, directory *os.Root, file storedFile, report *passReport) {
	if ctx.Err() != nil {
		return
	}
	s.blobs.Removing(file.project, file.name, func(gone func()) {
		information, err := directory.Lstat(file.name)
		if errors.Is(err, fs.ErrNotExist) || err == nil && !information.ModTime().Before(s.now().Add(-blobGrace)) {
			return
		}
		if err != nil {
			report.failures = append(report.failures, err)
			return
		}
		report.discardBlobThen(ctx, removing, filepath.Join(blobs.DirectoryName, file.project.String(), file.name), information, gone)
	})
}
