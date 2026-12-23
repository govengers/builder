package git

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/units"
)

// errMalformedObjects is a listing or an object git answered in a shape the reader does not know,
// or one it cut short.
var errMalformedObjects = errors.New("git: a malformed or cut answer of ls-tree or cat-file")

// listingRecord bounds one record of `ls-tree -z`: a mode, a type, an id and a path of at most
// 4096 bytes (B92). A longer record is refused, never cut.
const listingRecord = 8 << 10

// Tree answers a run's tree in a project's repository as the units' plan reads it (B120, B121):
// its entries and its blobs, git objects of the bare repository, no checkout. Both reads stream
// from git's output, record by record, and nothing of it is captured whole. The run's refs keep
// its tree reachable, so an object collection (B117) leaves every object it reads.
func (r *Repositories) Tree(project uuid.UUID, tree string) units.Tree {
	return &objectTree{repositories: r, project: project, tree: tree}
}

type objectTree struct {
	repositories *Repositories
	project      uuid.UUID
	tree         string
}

// Root answers the tree's id.
func (t *objectTree) Root() string { return t.tree }

// Entries streams the tree's listing (`ls-tree -r -t -z`) to visit, record by record.
func (t *objectTree) Entries(ctx context.Context, visit func(units.Entry) error) error {
	arguments := []string{"ls-tree", "-r", "-t", "-z", "--full-tree", t.tree}
	return t.repositories.streamListing(ctx, t.project, arguments, 3, func(fields [][]byte, entryPath []byte) error {
		return visit(units.Entry{Path: string(entryPath), Mode: string(fields[0]), ID: string(fields[2])})
	})
}

// recordVisitor takes one record of a listing: the fields before the tab, and the path. Both are
// the reader's buffer, valid only during the call.
type recordVisitor func(fields [][]byte, entryPath []byte) error

// streamListing streams git's `ls-tree -z` answer to visit, record by record: a record that is
// cut, longer than the bound or not of fields fields, or a git that fails, is an error.
func (r *Repositories) streamListing(ctx context.Context, project uuid.UUID, arguments []string, fields int, visit recordVisitor) error {
	answered, gitOutput, err := os.Pipe()
	if err != nil {
		return err
	}
	listing, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		defer func() { // CON-001: a panic here ends the listing, not the server
			if recovered := recover(); recovered != nil {
				done <- errors.Join(fmt.Errorf("the listing panicked: %v", recovered), gitOutput.Close())
			}
		}()
		_, err := r.git(listing, r.Path(project), gitCall{arguments: arguments, stdout: gitOutput, ownGroup: true})
		done <- errors.Join(err, gitOutput.Close())
	}()
	readErr := readListing(bufio.NewReaderSize(answered, listingRecord), fields, visit)
	cancelled := ctx.Err() != nil // read before the stop, as the object reader's close does
	if readErr != nil {
		stop() // git is killed; its end is waited for below
	}
	err = <-done
	if errors.Is(err, context.Canceled) && !cancelled {
		err = nil // killed by the stop above after a failed read, the error; a caller's cancel is the caller's
	}
	return errors.Join(readErr, err, answered.Close())
}

// readListing parses `ls-tree -z` records, "<field> ... <field>\t<path>\x00", until the end.
func readListing(answers *bufio.Reader, count int, visit recordVisitor) error {
	for {
		record, err := answers.ReadSlice(0)
		switch {
		case errors.Is(err, io.EOF) && len(record) == 0:
			return nil
		case errors.Is(err, bufio.ErrBufferFull):
			return fmt.Errorf("%w: a record over %d bytes", errMalformedObjects, listingRecord)
		case err != nil:
			return fmt.Errorf("%w: a record without its end: %w", errMalformedObjects, err)
		}
		header, entryPath, found := bytes.Cut(record[:len(record)-1], []byte{'\t'})
		fields := bytes.Fields(header)
		if !found || len(fields) != count || len(entryPath) == 0 {
			return fmt.Errorf("%w: %q", errMalformedObjects, record)
		}
		if err := visit(fields, entryPath); err != nil {
			return err
		}
	}
}

// Blobs reads each blob through one `cat-file --batch-command`, one at a time: at most maximum
// bytes of its head are kept, the rest is read past, so a blob of any size costs the head's memory.
func (t *objectTree) Blobs(ctx context.Context, ids []string, maximum int, visit func(id string, head []byte, complete bool) error) error {
	if len(ids) == 0 {
		return nil
	}
	reader, err := t.repositories.openObjects(ctx, t.project)
	if err != nil {
		return err
	}
	head := make([]byte, 0, min(maximum, 64<<10))
	readErr := func() error {
		for _, text := range ids {
			id, err := parseID(text)
			if err != nil {
				return err
			}
			kind, size, err := reader.header("contents", id)
			if err != nil {
				return err
			}
			if kind != "blob" {
				reader.broken = true
				return fmt.Errorf("%w: object %s is a %s where a blob is named", errMalformedObjects, text, kind)
			}
			kept := min(size, int64(maximum))
			head = head[:0]
			if head, err = readHead(reader.answers, head, kept, size); err != nil {
				reader.broken = true
				return err
			}
			if err := visit(text, head, size <= int64(maximum)); err != nil {
				return err
			}
		}
		return nil
	}()
	return errors.Join(readErr, reader.close())
}

// readHead reads kept bytes of an object's size into head, reads past the rest and the answer's
// closing newline.
func readHead(answers *bufio.Reader, head []byte, kept, size int64) ([]byte, error) {
	head = append(head, make([]byte, kept)...)
	if _, err := io.ReadFull(answers, head); err != nil {
		return nil, fmt.Errorf("%w: a blob's content: %w", errMalformedObjects, err)
	}
	if _, err := answers.Discard(int(size - kept)); err != nil {
		return nil, fmt.Errorf("%w: a blob's rest: %w", errMalformedObjects, err)
	}
	if _, err := answers.Discard(1); err != nil {
		return nil, fmt.Errorf("%w: a blob's end: %w", errMalformedObjects, err)
	}
	return head, nil
}
