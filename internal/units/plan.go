package units

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/scanner"
	"go/token"
	"slices"
	"strconv"
	"strings"
	"sync"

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

// Layout is a run's tree as the plan reads it: its directories by index with their entries by
// name, the directories of other modules and the main module's path (B120, `GOWORK=off`: the
// module whose go.mod sits at the tree's root).
type Layout struct {
	tree       Tree
	modulePath string
	dirs       []directory        // dirs[0] is the root
	names      map[string]string  // the names read so far, so equal names share one string; nil once read
	mutex      sync.Mutex         // guards imports, unparsed and links: a cached layout serves several plans; held across the git reads that fill them, which is accepted for now
	modules    map[int32]bool     // directories, the root excluded, with a go.mod of their own
	imports    map[int32][]string // a directory's import paths, once parsed
	unparsed   map[int32]string   // a directory whose import clauses could not all be read: the file
	links      map[string]string  // a symbolic link's text, once read, by its object id
}

// Read lists the tree and its main module's path.
func Read(ctx context.Context, tree Tree) (*Layout, error) {
	layout := &Layout{
		tree: tree, dirs: []directory{{parent: -1, children: map[string]child{}}}, modules: map[int32]bool{}, names: map[string]string{},
		imports: map[int32][]string{}, unparsed: map[int32]string{}, links: map[string]string{},
	}
	if err := tree.Entries(ctx, layout.add); err != nil {
		return nil, fmt.Errorf("units: list the tree: %w", err)
	}
	layout.names = nil // the listing is read: the interner goes
	module, found := layout.dirs[0].children["go.mod"]
	if !found || module.dir >= 0 {
		return nil, fmt.Errorf("%w: the tree has no go.mod at its root", ErrPattern)
	}
	var content []byte
	err := tree.Blobs(ctx, []string{module.hex()}, goModBytes, func(_ string, head []byte, complete bool) error {
		if !complete {
			return fmt.Errorf("%w: go.mod is over %d bytes", ErrPlanTooLarge, goModBytes)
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
func (l *Layout) ImportPath(directoryPath string) string {
	if directoryPath == "" {
		return l.modulePath
	}
	return l.modulePath + "/" + directoryPath
}

// Candidates answers the directories under the patterns that hold a .go file whatever its build
// constraints (B120's candidates, which the build lists in the image's toolchain): `testdata`,
// `vendor`, directories starting with `.` or `_` and other modules excluded with their subtrees,
// as `go list` excludes them. A pattern whose root lies in another module, or that names no
// candidate, is ErrPattern.
func (l *Layout) Candidates(patterns []string) ([]string, error) {
	found := map[string]bool{}
	for _, pattern := range patterns {
		rootPath, recursive := patternRoot(pattern)
		root, holds := l.directoryAt(rootPath)
		if holds && l.inOtherModule(root) {
			return nil, fmt.Errorf("%w: the pattern %s lies in another module", ErrPattern, pattern)
		}
		matched := false
		for index := range l.dirs {
			directoryIndex := int32(index)
			if !holds || len(l.dirs[index].goFiles) == 0 || l.excluded(directoryIndex) {
				continue
			}
			if directoryIndex != root && (!recursive || !l.below(directoryIndex, root)) {
				continue
			}
			found[l.pathOf(directoryIndex)], matched = true, true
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
func (l *Layout) Closure(ctx context.Context, directoryPath string) (Closure, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	start, holds := l.directoryAt(directoryPath)
	if !holds {
		return Closure{}, fmt.Errorf("%w: no directory %s", ErrPattern, directoryPath)
	}
	seen := map[int32]bool{start: true}
	queue := []int32{start}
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
	paths := map[string]bool{}
	for index := range seen {
		paths[l.pathOf(index)] = true
	}
	return Closure{Directories: sortedSet(paths)}, nil
}

// parse reads the import clauses of a directory's .go files once, each file's head only.
func (l *Layout) parse(ctx context.Context, index int32) error {
	if _, done := l.imports[index]; done {
		return nil
	}
	l.imports[index] = []string{}
	directoryPath := l.pathOf(index)
	ids := make([]string, 0, len(l.dirs[index].goFiles))
	names := map[string]string{}
	for _, name := range l.dirs[index].goFiles {
		file := l.dirs[index].children[name]
		if file.mode == ModeSymlink {
			l.unparsed[index] = join(directoryPath, name) // a linked .go file: its target is not read here
			continue
		}
		if _, listed := names[file.hex()]; !listed {
			ids = append(ids, file.hex())
			names[file.hex()] = name
		}
	}
	positions := token.NewFileSet()
	return l.tree.Blobs(ctx, ids, goHeadBytes, func(id string, head []byte, complete bool) error {
		imports, ok := importClauses(positions, join(directoryPath, names[id]), head, complete)
		if !ok {
			l.unparsed[index] = join(directoryPath, names[id])
			return nil
		}
		l.imports[index] = append(l.imports[index], imports...)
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

// declarationFollows: after offset the head holds a whole token that is no import, with at least
// one more token behind it, so no import clause can follow beyond the head's cut (a token that
// ends at the cut may be the start of the keyword import).
func declarationFollows(head []byte, offset int) bool {
	if offset < 0 || offset > len(head) {
		return false
	}
	var lexer scanner.Scanner
	rest := token.NewFileSet().AddFile("", -1, len(head)-offset)
	lexer.Init(rest, head[offset:], nil, 0)
	for {
		position, found, literal := lexer.Scan()
		switch found { //nolint:exhaustive // every other token is a declaration's
		case token.EOF, token.IMPORT:
			return false
		case token.SEMICOLON:
			continue
		}
		text := literal
		if text == "" {
			text = found.String()
		}
		return rest.Offset(position)+len(text) < len(head)-offset // a byte after it: the token is whole
	}
}

// directoryOf answers the directory of an import path of the main module that the tree holds.
func (l *Layout) directoryOf(imported string) (int32, bool) {
	var directoryPath string
	switch {
	case imported == l.modulePath:
	case strings.HasPrefix(imported, l.modulePath+"/"):
		directoryPath = strings.TrimPrefix(imported, l.modulePath+"/")
	default:
		return 0, false
	}
	index, holds := l.directoryAt(directoryPath)
	if !holds || len(l.dirs[index].goFiles) == 0 || l.inOtherModule(index) {
		return 0, false
	}
	return index, true
}

// moduleDirectories are every directory of the main module that holds a .go file.
func (l *Layout) moduleDirectories() []string {
	paths := map[string]bool{}
	for index := range l.dirs {
		directoryIndex := int32(index)
		if len(l.dirs[index].goFiles) > 0 && !l.inOtherModule(directoryIndex) {
			paths[l.pathOf(directoryIndex)] = true
		}
	}
	return sortedSet(paths)
}

// excluded: a directory `go list` never selects by a pattern: below `testdata` or `vendor`, a
// segment starting with `.` or `_`, or another module.
func (l *Layout) excluded(index int32) bool {
	for current := index; current > 0; current = l.dirs[current].parent {
		name := l.dirs[current].name
		if name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || l.modules[current] {
			return true
		}
	}
	return false
}

// inOtherModule: the directory or one of its ancestors, the root excluded, holds a go.mod.
func (l *Layout) inOtherModule(index int32) bool {
	for current := index; current > 0; current = l.dirs[current].parent {
		if l.modules[current] {
			return true
		}
	}
	return false
}

// below: index is root or a directory below it.
func (l *Layout) below(index, root int32) bool {
	for current := index; current >= 0; current = l.dirs[current].parent {
		if current == root {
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

func sortedSet(set map[string]bool) []string {
	sorted := make([]string, 0, len(set))
	for member := range set {
		sorted = append(sorted, member)
	}
	slices.Sort(sorted)
	return sorted
}
