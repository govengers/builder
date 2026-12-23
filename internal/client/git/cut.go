package git

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// cutsDirectory holds the scratch files of running cuts, below the data directory.
const cutsDirectory = "cuts"

// staleCut is how old a scratch directory is once no cut can still use it: well past a push's
// duration.
const staleCut = time.Hour

// Cut writes, for each of keeps, the tree that holds only the entries of tree it accepts, at
// their paths and with their modes, and the commit P of it (B141), and answers them in the order
// of keeps, each with its totals. Equal kept entries give an equal tree, whatever else tree
// holds. tree is listed once for all of them. Nothing written is referenced: the caller pins the
// commits under its hold.
func (r *Repositories) Cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(name string) bool) ([]model.CutTree, error) {
	cut, err := r.cut(ctx, project, tree, keeps)
	if err != nil {
		return nil, fmt.Errorf("cut the tree %s: %w", tree, err)
	}
	return cut, nil
}

func (r *Repositories) cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(name string) bool) ([]model.CutTree, error) {
	if err := r.Ensure(ctx, project); err != nil {
		return nil, err
	}
	ctx, release, err := r.cutPlaceAndHold(ctx, project)
	if err != nil {
		return nil, err
	}
	defer release()
	directory, err := r.cutDirectory()
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	listing := filepath.Join(directory, "listing")
	if err := r.writeListing(ctx, r.Path(project), tree, listing); err != nil {
		return nil, err
	}
	cut := make([]model.CutTree, len(keeps))
	for index, keep := range keeps {
		if cut[index], err = r.cutOne(ctx, r.Path(project), listing, filepath.Join(directory, strconv.Itoa(index)), keep); err != nil {
			return nil, err
		}
	}
	return cut, nil
}

// cutPlaceAndHold takes the place of the one cut that runs and then a hold of the project's
// objects (B117). One cut at a time in the whole server: git holds a cut's index in memory, 129 MB
// in update-index and 245 MB with write-tree for 30,000 paths of 3,864 bytes, and the server's
// container has 1 GiB, so cuts side by side could exhaust it. A collection's window never keeps
// the place: on a closed gate it goes back, the hold is waited for alone, and both are taken
// again, so one project's window holds up no other project's cuts (as a count's slot does).
func (r *Repositories) cutPlaceAndHold(ctx context.Context, project uuid.UUID) (context.Context, func(), error) {
	for {
		select {
		case r.cutting <- struct{}{}:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		free := func() { <-r.cutting }
		held, release, err := r.TryHold(ctx, project, model.HoldIntake)
		if err == nil {
			return held, func() { release(); free() }, nil
		}
		free()
		if !errors.Is(err, model.ErrObjectsCollected) {
			return nil, nil, err
		}
		r.cutWaits.Add(1)
		_, waited, err := r.Hold(ctx, project, model.HoldIntake)
		r.cutWaits.Add(-1)
		if err != nil {
			return nil, nil, err
		}
		waited()
	}
}

// cutDirectory makes the scratch directory of one cut below the data directory, on disk: the
// files of a large tree do not fit a temporary directory held in memory. It first removes those
// a server that stopped left behind.
func (r *Repositories) cutDirectory() (string, error) {
	scratch := filepath.Join(r.dataDirectory, cutsDirectory)
	if err := os.MkdirAll(scratch, 0o750); err != nil {
		return "", err
	}
	left, err := os.ReadDir(scratch)
	if err != nil {
		return "", err
	}
	for _, entry := range left {
		if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) > staleCut {
			_ = os.RemoveAll(filepath.Join(scratch, entry.Name()))
		}
	}
	return os.MkdirTemp(scratch, "cut-")
}

// writeListing lists tree into the file listing: once for all cuts of a call.
func (r *Repositories) writeListing(ctx context.Context, path, tree, listing string) (err error) {
	file, err := os.Create(listing) //nolint:gosec // G304: a name of this call's own directory
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	arguments := []string{"ls-tree", "-r", "-z", "--long", "--full-tree", tree}
	_, err = r.git(ctx, path, gitCall{arguments: arguments, stdout: file, ownGroup: true})
	return err
}

// cutOne writes the tree of the listed entries keep accepts, and answers it. Its files lie in directory,
// which is gone when it returns: never more than one cut's files exist at a time.
func (r *Repositories) cutOne(ctx context.Context, path, listing, directory string, keep func(string) bool) (cut model.CutTree, err error) {
	if err := os.Mkdir(directory, 0o750); err != nil {
		return cut, err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	entries := filepath.Join(directory, "entries")
	if cut.Totals, err = keepEntries(ctx, listing, entries, keep); err != nil {
		return cut, err
	}
	err = r.writeCut(ctx, path, entries, &cut)
	return cut, err
}

// keepEntries writes to the file entries those of listing that keep accepts, as
// `update-index -z --index-info` reads them, and counts them as Walk does, directories apart:
// files and their bytes, a submodule entry without bytes. Both files are streamed: a tree within
// B71's bounds has a listing of many megabytes.
func keepEntries(ctx context.Context, listing, entries string, keep func(string) bool) (totals model.TreeTotals, err error) {
	listed, err := os.Open(listing) //nolint:gosec // G304: a name of this call's own directory
	if err != nil {
		return totals, err
	}
	defer func() { err = errors.Join(err, listed.Close()) }()
	file, err := os.Create(entries) //nolint:gosec // G304: a name of this call's own directory
	if err != nil {
		return totals, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	writer := bufio.NewWriter(file)
	err = readListing(bufio.NewReaderSize(listed, listingRecord), 4, func(fields [][]byte, entryPath []byte) error { // mode, type, object, size
		if err := ctx.Err(); err != nil {
			return err // a large listing is not read to its end for a caller that has gone
		}
		name := string(entryPath)
		if !keep(name) {
			return nil
		}
		if err := count(&totals, fields); err != nil {
			return err
		}
		_, err := fmt.Fprintf(writer, "%s %s\t%s\x00", fields[0], fields[2], name)
		return err
	})
	if err != nil {
		return totals, err
	}
	return totals, writer.Flush()
}

// count adds one record of a long listing to totals.
func count(totals *model.TreeTotals, fields [][]byte) error {
	totals.Files++
	if string(fields[1]) == "commit" {
		totals.Submodules++
		return nil
	}
	size, err := strconv.ParseInt(string(fields[3]), 10, 64)
	if err != nil {
		return fmt.Errorf("%w: the size %q", errMalformedObjects, fields[3])
	}
	totals.Bytes += size
	return nil
}

// writeCut writes the tree of the entries the file holds, and its commit, into cut.
func (r *Repositories) writeCut(ctx context.Context, path, entries string, cut *model.CutTree) (err error) {
	file, err := os.Open(entries) //nolint:gosec // G304: a name of this call's own directory
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	index := []string{"GIT_INDEX_FILE=" + entries + ".index"}
	if _, err := r.git(ctx, path, gitCall{arguments: []string{"update-index", "-z", "--index-info"}, environment: index, stdin: file}); err != nil {
		return err
	}
	written, err := r.git(ctx, path, gitCall{arguments: []string{"write-tree"}, environment: index})
	if err != nil {
		return err
	}
	cut.Snapshot.Tree = string(bytes.TrimSpace(written))
	cut.Snapshot.Commit, err = r.writeBase(ctx, path, cut.Snapshot.Tree)
	return err
}
