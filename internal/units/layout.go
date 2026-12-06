package units

import (
	"errors"
	"fmt"
	"strings"
)

// errListing is a listing whose entry names a parent the listing did not hand over first.
var errListing = errors.New("units: an entry of the listing before its directory")

// child is one entry of a directory: its mode, its object id, and for a directory its index.
type child struct {
	mode string
	id   string
	dir  int32 // the directory's index, -1 for anything else
}

// directory holds its entries by name and its parent's index, never a path: the layout's memory
// grows with the sum of the names, not of the paths (a deep tree of long names repeats each
// directory's path in every path below it).
type directory struct {
	parent   int32 // -1 for the root
	name     string
	children map[string]child
	goFiles  []string // the names of its .go files
}

// add files one listed entry under its directory, which the listing handed over before it
// (`ls-tree -r -t` lists a directory before its entries).
func (l *Layout) add(entry Entry) error {
	parent := int32(0)
	rest := entry.Path
	for {
		name, below, found := strings.Cut(rest, "/")
		if !found {
			break
		}
		next, holds := l.dirs[parent].children[name]
		if !holds || next.dir < 0 {
			return fmt.Errorf("%w: %q", errListing, entry.Path)
		}
		parent, rest = next.dir, below
	}
	name := strings.Clone(rest) // the name alone stays, not the path's backing array
	added := child{mode: internMode(entry.Mode), id: entry.ID, dir: -1}
	if added.mode == ModeDirectory {
		added.dir = int32(len(l.dirs)) //nolint:gosec // G115: B92 bounds a tree's entries far below 2^31
		l.dirs = append(l.dirs, directory{parent: parent, name: name, children: map[string]child{}})
	}
	l.dirs[parent].children[name] = added
	if added.mode != ModeDirectory && added.mode != ModeSubmodule && strings.HasSuffix(name, ".go") {
		l.dirs[parent].goFiles = append(l.dirs[parent].goFiles, name)
	}
	if name == "go.mod" && parent != 0 && added.mode != ModeDirectory {
		l.modules[parent] = true
	}
	return nil
}

// internMode answers the mode as one of the package's constants, so no entry keeps its own copy.
func internMode(mode string) string {
	for _, known := range []string{ModeFile, ModeExecutable, ModeSymlink, ModeDirectory, ModeSubmodule} {
		if mode == known {
			return known
		}
	}
	return strings.Clone(mode)
}

// pathOf builds a directory's path ("" for the root).
func (l *Layout) pathOf(index int32) string {
	var names []string
	for current := index; current > 0; current = l.dirs[current].parent {
		names = append(names, l.dirs[current].name)
	}
	for left, right := 0, len(names)-1; left < right; left, right = left+1, right-1 {
		names[left], names[right] = names[right], names[left]
	}
	return strings.Join(names, "/")
}

// directoryAt answers the index of the directory at a path, following no link.
func (l *Layout) directoryAt(directoryPath string) (int32, bool) {
	current := int32(0)
	for name := range strings.SplitSeq(directoryPath, "/") {
		if name == "" {
			continue
		}
		next, holds := l.dirs[current].children[name]
		if !holds || next.dir < 0 {
			return 0, false
		}
		current = next.dir
	}
	return current, true
}

// entryOf answers a directory's entry, the root's with the tree's own id.
func (l *Layout) entryOf(index int32) Entry {
	if index == 0 {
		return Entry{Path: "", Mode: ModeDirectory, ID: l.tree.Root()}
	}
	parent := l.dirs[index].parent
	found := l.dirs[parent].children[l.dirs[index].name]
	return Entry{Path: l.pathOf(index), Mode: ModeDirectory, ID: found.id}
}

// join joins a directory's path and a name.
func join(directoryPath, name string) string {
	if directoryPath == "" {
		return name
	}
	return directoryPath + "/" + name
}
