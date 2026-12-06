package units

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"path"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/mod/modfile"
)

// ErrPattern is a recipe's package pattern that selects no package of the main module (B120):
// the run ends red at planning, never with the pattern silently dropped.
var ErrPattern = errors.New("units: a pattern selects no package of the main module")

// Layout is a run's tree as the plan reads it: its entries by path, its directories' .go files,
// the directories of other modules and the main module's path (B120, `GOWORK=off`: the module
// whose go.mod sits at the tree's root).
type Layout struct {
	tree       Tree
	modulePath string
	entries    map[string]Entry
	children   map[string][]string // a directory's direct entries' paths; "" is the root
	goFiles    map[string][]Entry  // a directory's direct .go files
	modules    map[string]bool     // directories, the root excluded, with a go.mod of their own
	imports    map[string][]string // a directory's import paths, read once (readImports)
	unparsed   bool                // a .go file whose import clauses do not parse: every closure is the whole module
}

// Read lists the tree and its main module's path.
func Read(ctx context.Context, tree Tree) (*Layout, error) {
	listed, err := tree.Entries(ctx)
	if err != nil {
		return nil, fmt.Errorf("units: list the tree: %w", err)
	}
	layout := &Layout{
		tree: tree, entries: make(map[string]Entry, len(listed)), children: map[string][]string{},
		goFiles: map[string][]Entry{}, modules: map[string]bool{},
	}
	for _, entry := range listed {
		layout.entries[entry.Path] = entry
		directory := parentOf(entry.Path)
		layout.children[directory] = append(layout.children[directory], entry.Path)
		name := path.Base(entry.Path)
		if entry.Mode != ModeDirectory && entry.Mode != ModeSubmodule && strings.HasSuffix(name, ".go") {
			layout.goFiles[directory] = append(layout.goFiles[directory], entry)
		}
		if name == "go.mod" && directory != "" && entry.Mode != ModeDirectory {
			layout.modules[directory] = true
		}
	}
	module, found := layout.entries["go.mod"]
	if !found || module.Mode == ModeDirectory {
		return nil, fmt.Errorf("%w: the tree has no go.mod at its root", ErrPattern)
	}
	blobs, err := tree.Blobs(ctx, []string{module.ID})
	if err != nil {
		return nil, fmt.Errorf("units: read go.mod: %w", err)
	}
	if layout.modulePath = modfile.ModulePath(blobs[module.ID]); layout.modulePath == "" {
		return nil, fmt.Errorf("%w: go.mod names no module", ErrPattern)
	}
	return layout, nil
}

// ModulePath is the main module's path.
func (l *Layout) ModulePath() string { return l.modulePath }

// ImportPath is the import path of the package in directory.
func (l *Layout) ImportPath(directory string) string {
	if directory == "" {
		return l.modulePath
	}
	return l.modulePath + "/" + directory
}

// Candidates answers the directories under the patterns that hold a .go file whatever its build
// constraints (B120's candidates, which the build lists in the image's toolchain): `testdata`,
// `vendor`, directories starting with `.` or `_` and other modules excluded with their subtrees,
// as `go list` excludes them. A pattern whose root lies in another module, or that names no
// candidate, is ErrPattern.
func (l *Layout) Candidates(patterns []string) ([]string, error) {
	found := map[string]bool{}
	for _, pattern := range patterns {
		root, recursive := patternRoot(pattern)
		if l.inOtherModule(root) {
			return nil, fmt.Errorf("%w: the pattern %s lies in another module", ErrPattern, pattern)
		}
		matched := false
		for directory := range l.goFiles {
			if l.excluded(directory) || (directory != root && (!recursive || !within(directory, root))) {
				continue
			}
			found[directory], matched = true, true
		}
		if !matched {
			return nil, fmt.Errorf("%w: the pattern %s names no package directory", ErrPattern, pattern)
		}
	}
	return slices.Sorted(func(yield func(string) bool) {
		for directory := range found {
			if !yield(directory) {
				return
			}
		}
	}), nil
}

// Closure answers the directories of the package in directory and of every package of the main
// module it imports, transitively, sorted: from the import clauses of every .go file whatever its
// build constraints (B121), so it is a superset of any build's. A .go file of the module whose
// import clauses do not parse makes every closure the whole module.
func (l *Layout) Closure(ctx context.Context, directory string) ([]string, error) {
	if err := l.readImports(ctx); err != nil {
		return nil, err
	}
	if l.unparsed {
		return l.moduleDirectories(), nil
	}
	seen := map[string]bool{directory: true}
	queue := []string{directory}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, imported := range l.imports[current] {
			next, inModule := l.directoryOf(imported)
			if !inModule || seen[next] {
				continue
			}
			seen[next] = true
			queue = append(queue, next)
		}
	}
	return slices.Sorted(func(yield func(string) bool) {
		for found := range seen {
			if !yield(found) {
				return
			}
		}
	}), nil
}

// readImports parses the import clauses of every .go file of the main module once.
func (l *Layout) readImports(ctx context.Context) error {
	if l.imports != nil {
		return nil
	}
	var ids []string
	for directory, files := range l.goFiles {
		if l.inOtherModule(directory) {
			continue
		}
		for _, file := range files {
			if file.Mode != ModeSymlink {
				ids = append(ids, file.ID)
			}
		}
	}
	blobs, err := l.tree.Blobs(ctx, ids)
	if err != nil {
		return fmt.Errorf("units: read the .go files: %w", err)
	}
	l.imports = map[string][]string{}
	files := token.NewFileSet()
	for directory, entries := range l.goFiles {
		if !l.inOtherModule(directory) {
			l.imports[directory] = l.importsOf(files, entries, blobs)
		}
	}
	return nil
}

// importsOf answers the import paths of a directory's .go files; a file whose import clauses do
// not parse, or a linked .go file, whose target is not read here, marks the layout unparsed.
func (l *Layout) importsOf(files *token.FileSet, entries []Entry, blobs map[string][]byte) []string {
	var imports []string
	for _, entry := range entries {
		if entry.Mode == ModeSymlink {
			l.unparsed = true
			continue
		}
		parsed, err := parser.ParseFile(files, entry.Path, blobs[entry.ID], parser.ImportsOnly)
		if err != nil {
			l.unparsed = true
			continue
		}
		for _, spec := range parsed.Imports {
			if imported, err := strconv.Unquote(spec.Path.Value); err == nil {
				imports = append(imports, imported)
			}
		}
	}
	return imports
}

// directoryOf answers the directory of an import path of the main module that the tree holds.
func (l *Layout) directoryOf(imported string) (string, bool) {
	var directory string
	switch {
	case imported == l.modulePath:
		directory = ""
	case strings.HasPrefix(imported, l.modulePath+"/"):
		directory = strings.TrimPrefix(imported, l.modulePath+"/")
	default:
		return "", false
	}
	if _, holds := l.goFiles[directory]; !holds || l.inOtherModule(directory) {
		return "", false
	}
	return directory, true
}

// moduleDirectories are every directory of the main module that holds a .go file.
func (l *Layout) moduleDirectories() []string {
	var directories []string
	for directory := range l.goFiles {
		if !l.inOtherModule(directory) {
			directories = append(directories, directory)
		}
	}
	slices.Sort(directories)
	return directories
}

// excluded: a directory `go list` never selects by a pattern: below `testdata` or `vendor`, a
// segment starting with `.` or `_`, or another module.
func (l *Layout) excluded(directory string) bool {
	if directory == "" {
		return false
	}
	for segment := range strings.SplitSeq(directory, "/") {
		if segment == "testdata" || segment == "vendor" || strings.HasPrefix(segment, ".") || strings.HasPrefix(segment, "_") {
			return true
		}
	}
	return l.inOtherModule(directory)
}

// inOtherModule: the directory or one of its ancestors, the root excluded, holds a go.mod.
func (l *Layout) inOtherModule(directory string) bool {
	for current := directory; current != ""; current = parentOf(current) {
		if l.modules[current] {
			return true
		}
	}
	return false
}

// patternRoot answers a pattern's root directory ("" for the tree's root) and whether it ends in
// "/..." (B119's patterns: ".", "./dir", either with "/...").
func patternRoot(pattern string) (string, bool) {
	rest := strings.TrimPrefix(pattern, ".")
	recursive := strings.HasSuffix(rest, "/...")
	rest = strings.TrimSuffix(rest, "/...")
	return strings.TrimPrefix(rest, "/"), recursive
}

// within: directory is root or below it ("" is the tree's root).
func within(directory, root string) bool {
	return root == "" || directory == root || strings.HasPrefix(directory, root+"/")
}

func parentOf(entryPath string) string {
	if parent := path.Dir(entryPath); parent != "." {
		return parent
	}
	return ""
}
