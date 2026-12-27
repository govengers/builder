package execute

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
)

// removeTree removes a sandbox's directory whatever its job left in it (B90). The job runs as the
// agent's uid 1000, so it can leave directories without permission (`chmod 000`, `chmod -R a-w`,
// a Go module cache) and a tree deeper than PATH_MAX, where every call by path fails. So nothing
// here works by a path longer than two names: the tree is flattened into its root. An empty
// directory goes at once. Another at the top is given u+rwx, its entries moved up into the top
// under fresh names (a directory among them given u+rwx first, as moving it needs), and it is
// removed once empty; files and links go at once, a link never followed. Only the top and one
// directory are open at a time. The job is gone by then: its container was removed first.
//
// An entry that cannot be removed or moved stays, with the directories around it; all else is
// removed, and the answer is what kept it. So of what another user owns, the mount points a runtime
// makes as root in the workspace, only an empty directory goes.
func removeTree(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.Remove(path)
	}
	if err := os.Chmod(path, 0o700); err != nil { //nolint:gosec // G302: the agent's own directory, about to be removed
		return err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	err = flatten(root)
	err = errors.Join(err, root.Close())
	if err != nil {
		return fmt.Errorf("remove %s: %w", path, err)
	}
	return os.Remove(path)
}

// tree is what flatten asks of the directory it empties, an *os.Root.
type tree interface {
	Open(name string) (*os.File, error)
	Lstat(name string) (os.FileInfo, error)
	Chmod(name string, mode os.FileMode) error
	Remove(name string) error
	Rename(from, to string) error
}

// listBatch bounds the entries a removal lists at once: a directory of millions costs no more
// memory than this many entries.
const listBatch = 1024

// flatten empties the root: see removeTree. Each round lists at most listBatch entries of the top
// and handles them: a file or a link removed, a directory emptied into the top and removed. A
// round that changes something removes an entry of the tree or moves one to the top, where it is
// not moved again, so the rounds end: with the top empty, or with a round that could change
// nothing of what stays.
func flatten(root tree) error {
	hoist := &hoister{root: root}
	for {
		entries, err := readBatch(root, ".")
		if err != nil || len(entries) == 0 {
			return err
		}
		before := hoist.changes
		var kept error
		for _, entry := range entries {
			if !entry.IsDir() { // a file or a link: the link itself goes
				err = hoist.remove(entry.Name())
			} else {
				err = hoist.empty(entry.Name())
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) { // a hoisted entry the batch named may be gone
				kept = err
			}
		}
		if kept != nil && hoist.changes == before {
			return kept
		}
	}
}

// hoister moves a directory's entries up into the root under fresh names.
type hoister struct {
	root    tree
	hoisted int // the last fresh name's number
	changes int // entries removed or moved
}

func (h *hoister) remove(name string) error {
	err := h.root.Remove(name)
	if err == nil {
		h.changes++
	}
	return err
}

// empty removes the directory at the top: at once when it is empty, otherwise by giving it u+rwx
// and moving its entries up, a batch at a time. An entry that stays for its owner keeps none of
// the others.
func (h *hoister) empty(directory string) error {
	if h.remove(directory) == nil {
		return nil
	}
	if err := h.root.Chmod(directory, 0o700); err != nil {
		return err
	}
	for {
		children, err := readBatch(h.root, directory)
		if err != nil {
			return err
		}
		if len(children) == 0 {
			return h.remove(directory)
		}
		before := h.changes
		var kept error
		for _, child := range children {
			if err := h.up(directory+"/"+child.Name(), child.IsDir()); err != nil {
				kept = err
			}
		}
		if kept != nil && h.changes == before {
			return kept
		}
	}
}

// up removes an empty directory where it is and moves every other entry into the top under a fresh
// name; a directory is given u+rwx first, as moving it rewrites its "..".
func (h *hoister) up(inner string, isDirectory bool) error {
	if isDirectory {
		// by its parent's right alone, so it goes even where another user owns it
		if h.remove(inner) == nil {
			return nil
		}
		if err := h.root.Chmod(inner, 0o700); err != nil {
			return err
		}
	}
	name, err := h.fresh()
	if err != nil {
		return err
	}
	if err := h.root.Rename(inner, name); err != nil {
		return err
	}
	h.changes++
	return nil
}

// fresh is a name nothing at the top has.
func (h *hoister) fresh() (string, error) {
	for {
		h.hoisted++
		name := ".removing-" + strconv.Itoa(h.hoisted)
		if _, err := h.root.Lstat(name); errors.Is(err, os.ErrNotExist) {
			return name, nil
		} else if err != nil {
			return "", err
		}
	}
}

// readBatch lists at most listBatch entries of a directory of the root, never following a link;
// the directory is opened afresh each time, so entries moved or removed meanwhile are not reread.
func readBatch(root tree, name string) ([]os.DirEntry, error) {
	directory, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	entries, err := directory.ReadDir(listBatch)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return entries, errors.Join(err, directory.Close())
}
