package units

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Absent is the mode of a key entry for a path the tree does not hold (B121): its absence is keyed,
// so a file that appears later changes the key.
const Absent = "absent"

// maximumLinkHops bounds the symbolic links followed from one path, as the kernel does (40);
// the links crossed before the bound stay keyed by their text.
const maximumLinkHops = 40

// KeyEntry is one entry of a unit's key: a path of the tree with its mode and object id, or with
// the mode Absent and no id.
type KeyEntry struct {
	Path string
	Mode string
	ID   string
}

// Static is the static part of a unit's key (B121): the binary as the agent hashed it, the unit's
// flags and timeout, the fixture key ("" without fixtures), the image digest of the run's
// sandboxes and the run's execution-policy fingerprint.
type Static struct {
	BinarySHA256 string
	Flags        []string
	Timeout      time.Duration
	FixtureKey   string
	ImageDigest  string
	Policy       string
}

// Key answers the static key, "sha256:<hex>": equal parts give equal keys, the flags in any order.
func (s Static) Key() string {
	flags := slices.Clone(s.Flags)
	slices.Sort(flags)
	fixture := s.FixtureKey
	if fixture == "" {
		fixture = "-"
	}
	return digest([]string{
		"static-1", s.BinarySHA256, strings.Join(flags, " "), strconv.FormatInt(int64(s.Timeout/time.Second), 10), fixture, s.ImageDigest, s.Policy,
	})
}

// FullKey answers a unit's full key (B121), "sha256:<hex>": the static key, the tree part and the
// environment variables its tests read with the values the job's environment gives them, every
// part sorted, so equal inputs in any order give the same key (B24).
func FullKey(static string, tree []KeyEntry, environment map[string]string) string {
	lines := make([]string, 0, 2+len(tree)+len(environment))
	lines = append(lines, "full-1", static)
	for _, entry := range sortedEntries(tree) {
		lines = append(lines, "path\x00"+entry.Path+"\x00"+entry.Mode+"\x00"+entry.ID)
	}
	names := make([]string, 0, len(environment))
	for name := range environment {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		lines = append(lines, "env\x00"+name+"\x00"+environment[name])
	}
	return digest(lines)
}

// Inputs are what a unit's tree part covers beyond its closure (B121): the recipe's `inputs` for
// its package, B119's dialect (a path.Match pattern relative to the root, optionally ending in
// "/..." for the subtree), and the paths outside the closure its static key's stored input set
// names. Extra holds tree paths, clean and relative to the root (TreePath turns a logged read
// into one); TreePart refuses any other.
type Inputs struct {
	Declared []string
	Extra    []string
}

// errExtraPath is an extra path that is no clean path of the tree.
var errExtraPath = errors.New("units: an extra path is no clean path of the tree")

// workspace is where a sandbox holds the tree (B92): an absolute path below it is a tree path.
const workspace = "/workspace"

// TreePath answers a read the input log records as a clean path of the tree: an absolute path
// below /workspace, or a relative one against the working directory the log's `chdir` entries left
// (a tree path itself); false for a path outside the tree, which the image digest keys (B121).
func TreePath(logged, workingDirectory string) (string, bool) {
	var joined string
	switch {
	case logged == workspace:
		return "", true
	case strings.HasPrefix(logged, workspace+"/"):
		joined = path.Clean(strings.TrimPrefix(logged, workspace+"/"))
	case strings.HasPrefix(logged, "/"):
		return "", false
	default:
		joined = path.Join(workingDirectory, logged)
	}
	if joined == "." {
		return "", true
	}
	if joined == ".." || strings.HasPrefix(joined, "../") {
		return "", false
	}
	return joined, true
}

// InClosure says whether a tree path is one of the closure's own entries as TreePart keys them: in
// a closure directory, or below one in subdirectories that are no package of their own. A read the
// closure keys this way needs no place in an input set.
func (l *Layout) InClosure(closure []string, treePath string) bool {
	for directory := parentOf(treePath); ; directory = parentOf(directory) {
		if slices.Contains(closure, directory) {
			return true
		}
		if directory == "" || l.ownPackage(directory) || l.modules[directory] {
			return false
		}
	}
}

// TreePart answers the tree part of a unit's key, sorted (B121): every file and symbolic link of
// each closure directory and of its subdirectories that are no package of their own (`testdata`
// among them), recursively; go.mod and go.sum; every path inputs name, or its absence; and for
// every symbolic link among them what it resolves to. Every path is resolved component by
// component as the file system would (resolve): a link at any component is followed and keyed by
// its own entry, its text; a directory is keyed by its own entry, whose tree id changes with
// anything below it; a path the tree does not hold is keyed as absent.
func (l *Layout) TreePart(ctx context.Context, closure []string, inputs Inputs) ([]KeyEntry, error) {
	keyed := map[string]KeyEntry{}
	add := func(entry Entry) { keyed[entry.Path] = KeyEntry(entry) }
	for _, directory := range closure {
		l.addDirectory(directory, add, true)
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		if err := l.keyPath(ctx, name, keyed); err != nil {
			return nil, err
		}
	}
	for _, glob := range inputs.Declared {
		if err := l.keyGlob(ctx, glob, keyed); err != nil {
			return nil, err
		}
	}
	for _, extra := range inputs.Extra {
		if extra != path.Clean(extra) || strings.HasPrefix(extra, "/") || extra == ".." || strings.HasPrefix(extra, "../") {
			return nil, fmt.Errorf("%w: %q", errExtraPath, extra)
		}
		if err := l.keyPath(ctx, extra, keyed); err != nil {
			return nil, err
		}
	}
	if err := l.keyLinkTargets(ctx, keyed); err != nil {
		return nil, err
	}
	return sortedEntries(slices.Collect(maps.Values(keyed))), nil
}

// addDirectory adds every file and symbolic link of directory, and recursively of its
// subdirectories that are no package of their own; another module is never added. top says the
// directory is a closure's own, whose .go files make it the package it is.
func (l *Layout) addDirectory(directory string, add func(Entry), top bool) {
	if !top && l.modules[directory] {
		return
	}
	for _, child := range l.children[directory] {
		entry := l.entries[child]
		switch {
		case entry.Mode == ModeDirectory:
			if l.ownPackage(child) {
				continue // a package of its own: keyed only when the closure holds it
			}
			l.addDirectory(child, add, false)
		case entry.Mode != ModeSubmodule:
			add(entry)
		}
	}
}

// ownPackage: a directory a pattern could select as a package of its own.
func (l *Layout) ownPackage(directory string) bool {
	_, holds := l.goFiles[directory]
	return holds && !l.excluded(directory)
}

// keyPath resolves a tree path and keys what it reaches (resolve).
func (l *Layout) keyPath(ctx context.Context, treePath string, keyed map[string]KeyEntry) error {
	reached, err := l.resolve(ctx, treePath, true, keyed)
	if err != nil {
		return err
	}
	switch {
	case reached.outside:
	case !reached.found:
		keyed[reached.path] = KeyEntry{Path: reached.path, Mode: Absent}
	default:
		keyed[reached.entry.Path] = KeyEntry(reached.entry)
	}
	return nil
}

// keyGlob keys every path a declared input matches, component by component below the literal part
// of the pattern (links followed as resolve follows them), and the files below each match for
// "/..."; a pattern that matches nothing is keyed as absent under its own text.
func (l *Layout) keyGlob(ctx context.Context, glob string, keyed map[string]KeyEntry) error {
	pattern, subtree := strings.CutSuffix(glob, "/...")
	matches, err := l.expand(ctx, "", strings.Split(pattern, "/"), keyed)
	if err != nil {
		return err
	}
	if len(matches) == 0 {
		keyed[glob] = KeyEntry{Path: glob, Mode: Absent}
		return nil
	}
	for _, match := range matches {
		if err := l.keyPath(ctx, match, keyed); err != nil {
			return err
		}
		if !subtree {
			continue
		}
		reached, err := l.resolve(ctx, match, true, keyed)
		if err != nil {
			return err
		}
		if reached.found && reached.entry.Mode == ModeDirectory {
			l.addSubtree(reached.entry.Path, func(found Entry) { keyed[found.Path] = KeyEntry(found) })
		}
	}
	return nil
}

// expand answers the tree paths that match the pattern's segments below prefix: a literal segment
// is taken as it is (resolve keys it present or absent), one with a pattern's metacharacters is
// matched against the children of the directory prefix resolves to.
func (l *Layout) expand(ctx context.Context, prefix string, segments []string, keyed map[string]KeyEntry) ([]string, error) {
	if len(segments) == 0 {
		if prefix == "" {
			return nil, nil
		}
		return []string{prefix}, nil
	}
	segment, rest := segments[0], segments[1:]
	if !strings.ContainsAny(segment, `*?[\`) {
		return l.expand(ctx, path.Join(prefix, segment), rest, keyed)
	}
	directory := prefix
	if prefix != "" {
		reached, err := l.resolve(ctx, prefix, true, keyed)
		if err != nil || !reached.found || reached.entry.Mode != ModeDirectory {
			return nil, err
		}
		directory = reached.entry.Path
	}
	var matches []string
	for _, child := range l.children[directory] {
		if matched, err := path.Match(segment, path.Base(child)); err != nil || !matched {
			continue
		}
		found, err := l.expand(ctx, path.Join(prefix, path.Base(child)), rest, keyed)
		if err != nil {
			return nil, err
		}
		matches = append(matches, found...)
	}
	return matches, nil
}

// addSubtree adds every file and symbolic link below directory, whatever packages it holds.
func (l *Layout) addSubtree(directory string, add func(Entry)) {
	for _, child := range l.children[directory] {
		entry := l.entries[child]
		switch entry.Mode {
		case ModeDirectory:
			l.addSubtree(child, add)
		case ModeSubmodule:
		default:
			add(entry)
		}
	}
}

// keyLinkTargets keys what every symbolic link keyed resolves to. The links resolve crosses are
// keyed as it crosses them; one that resolve reaches past its bound stays keyed by its text.
func (l *Layout) keyLinkTargets(ctx context.Context, keyed map[string]KeyEntry) error {
	var links []string
	for entryPath, entry := range keyed {
		if entry.Mode == ModeSymlink {
			links = append(links, entryPath)
		}
	}
	slices.Sort(links)
	for _, link := range links {
		if err := l.keyPath(ctx, link, keyed); err != nil {
			return err
		}
	}
	return nil
}

// reached is where resolve ends: the entry it reached, or the tree path the tree does not hold
// (found false), or outside the tree (a link that leaves it, or one past the bound of hops).
type reached struct {
	entry   Entry
	path    string
	found   bool
	outside bool
}

// resolve walks a tree path component by component as the file system does: a symbolic link at any
// component, the last one included when follow says so, is keyed by its own entry and replaced by
// its text, a relative text against the link's directory, an absolute one below /workspace against
// the root; ".." goes to the parent of the directory reached so far. A link that leaves the tree,
// or one past maximumLinkHops in all, ends the walk outside: the links crossed stay keyed by their
// text, as the kernel would refuse the read. A component the tree does not hold ends it absent.
func (l *Layout) resolve(ctx context.Context, treePath string, follow bool, keyed map[string]KeyEntry) (reached, error) {
	components := splitPath(treePath)
	current := ""
	for hops := 0; len(components) > 0; {
		component := components[0]
		components = components[1:]
		switch component {
		case ".":
			continue
		case "..":
			if current == "" {
				return reached{outside: true}, nil
			}
			current = parentOf(current)
			continue
		}
		next := path.Join(current, component)
		entry, found := l.entries[next]
		if !found {
			return reached{path: path.Join(append([]string{next}, components...)...)}, nil
		}
		if entry.Mode != ModeSymlink || (len(components) == 0 && !follow) {
			current = next
			continue
		}
		keyed[entry.Path] = KeyEntry(entry)
		if hops++; hops > maximumLinkHops {
			return reached{outside: true}, nil
		}
		text, err := l.linkText(ctx, entry)
		if err != nil {
			return reached{}, err
		}
		switch {
		case text == workspace || strings.HasPrefix(text, workspace+"/"):
			current, components = "", append(splitPath(strings.TrimPrefix(text, workspace)), components...)
		case strings.HasPrefix(text, "/"):
			return reached{outside: true}, nil
		default:
			components = append(splitPath(text), components...)
		}
	}
	return reached{entry: l.entries[current], path: current, found: true}, nil
}

// linkText reads a symbolic link's text once.
func (l *Layout) linkText(ctx context.Context, link Entry) (string, error) {
	if text, read := l.links[link.ID]; read {
		return text, nil
	}
	err := l.tree.Blobs(ctx, []string{link.ID}, linkTextBytes, func(_ string, head []byte, complete bool) error {
		if !complete {
			return fmt.Errorf("units: the link %s is over %d bytes", link.Path, linkTextBytes)
		}
		l.links[link.ID] = string(head)
		return nil
	})
	if err != nil {
		return "", err
	}
	return l.links[link.ID], nil
}

func splitPath(treePath string) []string {
	var components []string
	for component := range strings.SplitSeq(treePath, "/") {
		if component != "" {
			components = append(components, component)
		}
	}
	return components
}

func sortedEntries(entries []KeyEntry) []KeyEntry {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b KeyEntry) int { return strings.Compare(a.Path, b.Path) })
	return slices.CompactFunc(sorted, func(a, b KeyEntry) bool { return a == b })
}

// digest hashes lines, each prefixed by its length, so no path (git allows any byte but NUL in
// one, a newline included) can run into the next line.
func digest(lines []string) string {
	hash := sha256.New()
	length := make([]byte, binary.MaxVarintLen64)
	for _, line := range lines {
		hash.Write(length[:binary.PutUvarint(length, uint64(len(line)))])
		hash.Write([]byte(line))
	}
	return "sha256:" + hex.EncodeToString(hash.Sum(nil))
}
