package units

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/scanner"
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

// The heads the plan reads: a .go file up to the end of its import clauses (its head beyond the
// bound and import clauses that do not end within it fall back, as an unparsed file), go.mod
// whole, and a symbolic link's text, which git and the file system bound at a path's length.
const (
	goHeadBytes   = 64 << 10
	goModBytes    = 1 << 20
	linkTextBytes = 4096
)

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
	imports    map[string][]string // a directory's import paths, once parsed
	unparsed   map[string]string   // a directory whose import clauses could not all be read: the file
	links      map[string]string   // a symbolic link's text, once read, by its object id
}

// Read lists the tree and its main module's path.
func Read(ctx context.Context, tree Tree) (*Layout, error) {
	layout := &Layout{
		tree: tree, entries: map[string]Entry{}, children: map[string][]string{}, goFiles: map[string][]Entry{},
		modules: map[string]bool{}, imports: map[string][]string{}, unparsed: map[string]string{}, links: map[string]string{},
	}
	err := tree.Entries(ctx, func(entry Entry) error {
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
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("units: list the tree: %w", err)
	}
	layout.entries[""] = Entry{Path: "", Mode: ModeDirectory, ID: tree.Root()}
	module, found := layout.entries["go.mod"]
	if !found || module.Mode == ModeDirectory {
		return nil, fmt.Errorf("%w: the tree has no go.mod at its root", ErrPattern)
	}
	var content []byte
	err = tree.Blobs(ctx, []string{module.ID}, goModBytes, func(_ string, head []byte, complete bool) error {
		if !complete {
			return fmt.Errorf("units: go.mod is over %d bytes", goModBytes)
		}
		content = head
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("units: read go.mod: %w", err)
	}
	if layout.modulePath = modfile.ModulePath(content); layout.modulePath == "" {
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
	return sortedSet(found), nil
}

// Closure is a package's closure (B121): its directory and the directories of every package of
// the main module it imports, transitively, sorted. Fallback names the file whose import clauses
// could not be read when the closure is every directory of the module for it.
type Closure struct {
	Directories []string
	Fallback    string
}

// Closure answers the closure of the package in directory, from the import clauses of every .go
// file whatever its build constraints, so it is a superset of any build's. A directory is parsed
// when the walk reaches it: a broken file below testdata, vendor or a directory starting with `.`
// or `_` counts only for a package that imports that directory by its path. A file the walk
// reaches whose import clauses cannot be read makes the closure every directory of the module.
func (l *Layout) Closure(ctx context.Context, directory string) (Closure, error) {
	seen := map[string]bool{directory: true}
	queue := []string{directory}
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		if err := l.parse(ctx, current); err != nil {
			return Closure{}, err
		}
		if file, broken := l.unparsed[current]; broken {
			return Closure{Directories: l.moduleDirectories(), Fallback: file}, nil
		}
		for _, imported := range l.imports[current] {
			next, inModule := l.directoryOf(imported)
			if !inModule || seen[next] {
				continue
			}
			seen[next] = true
			queue = append(queue, next)
		}
	}
	return Closure{Directories: sortedSet(seen)}, nil
}

// parse reads the import clauses of a directory's .go files once, each file's head only.
func (l *Layout) parse(ctx context.Context, directory string) error {
	if _, done := l.imports[directory]; done {
		return nil
	}
	l.imports[directory] = []string{}
	files := l.goFiles[directory]
	ids := make([]string, 0, len(files))
	paths := map[string][]string{}
	for _, file := range files {
		if file.Mode == ModeSymlink {
			l.unparsed[directory] = file.Path // a linked .go file: its target is not read here
			continue
		}
		ids = append(ids, file.ID)
		paths[file.ID] = append(paths[file.ID], file.Path)
	}
	positions := token.NewFileSet()
	return l.tree.Blobs(ctx, ids, goHeadBytes, func(id string, head []byte, complete bool) error {
		imports, ok := importClauses(positions, paths[id][0], head, complete)
		if !ok {
			l.unparsed[directory] = paths[id][0]
			return nil
		}
		for range paths[id] {
			l.imports[directory] = append(l.imports[directory], imports...)
		}
		return nil
	})
}

// importClauses answers a file's import paths from its head, false when they cannot be read: the
// clauses do not parse, or the head was cut before a token that ends them (another declaration).
func importClauses(positions *token.FileSet, name string, head []byte, complete bool) ([]string, bool) {
	parsed, err := parser.ParseFile(positions, name, head, parser.ImportsOnly)
	if err != nil {
		return nil, false
	}
	if !complete {
		end := parsed.Name.End()
		if len(parsed.Imports) > 0 {
			end = parsed.Decls[len(parsed.Decls)-1].End()
		}
		if !declarationFollows(head, positions.Position(end).Offset) {
			return nil, false
		}
	}
	var imports []string
	for _, spec := range parsed.Imports {
		if imported, err := strconv.Unquote(spec.Path.Value); err == nil {
			imports = append(imports, imported)
		}
	}
	return imports, true
}

// declarationFollows: after offset the head holds a token that is no import, so no import clause
// can follow beyond the head's cut.
func declarationFollows(head []byte, offset int) bool {
	if offset < 0 || offset > len(head) {
		return false
	}
	var lexer scanner.Scanner
	rest := token.NewFileSet().AddFile("", -1, len(head)-offset)
	lexer.Init(rest, head[offset:], nil, 0)
	for {
		_, found, literal := lexer.Scan()
		switch {
		case found == token.EOF:
			return false
		case found == token.SEMICOLON && literal == "\n":
			continue
		case found == token.SEMICOLON:
			continue
		default:
			return found != token.IMPORT
		}
	}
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
	if parent := path.Dir(entryPath); parent != "." && parent != "/" {
		return parent
	}
	return ""
}

func sortedSet(set map[string]bool) []string {
	sorted := make([]string, 0, len(set))
	for member := range set {
		sorted = append(sorted, member)
	}
	slices.Sort(sorted)
	return sorted
}
