package units

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Absent is the mode of a key entry for a path the tree does not hold (B121): its absence is keyed,
// so a file that appears later changes the key.
const Absent = "absent"

// maximumLinkHops bounds the symbolic links followed from one path, as the kernel does (40).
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
// names, each resolved against the working directory as the log's `chdir` entries left it.
type Inputs struct {
	Declared []string
	Extra    []string
}

// TreePart answers the tree part of a unit's key, sorted (B121): every file and symbolic link of
// each closure directory and of its subdirectories that are no package of their own (`testdata`
// among them), recursively; go.mod and go.sum; every path inputs name, or its absence; and for
// every symbolic link among them its target's entries, resolved within the tree as the file
// system would (a link that leaves the tree is keyed by its own entry, its text, alone).
func (l *Layout) TreePart(ctx context.Context, closure []string, inputs Inputs) ([]KeyEntry, error) {
	keyed := map[string]KeyEntry{}
	add := func(entry Entry) { keyed[entry.Path] = KeyEntry(entry) }
	for _, directory := range closure {
		l.addDirectory(directory, add, true)
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		l.addPath(name, keyed)
	}
	for _, glob := range inputs.Declared {
		if !l.addGlob(glob, add) {
			keyed[glob] = KeyEntry{Path: glob, Mode: Absent}
		}
	}
	for _, extra := range inputs.Extra {
		l.addPath(path.Clean(extra), keyed)
	}
	if err := l.addLinkTargets(ctx, keyed); err != nil {
		return nil, err
	}
	return sortedEntries(slices.Collect(func(yield func(KeyEntry) bool) {
		for _, entry := range keyed {
			if !yield(entry) {
				return
			}
		}
	})), nil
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
			if _, ownPackage := l.goFiles[child]; ownPackage && !l.excluded(child) {
				continue // a package of its own: keyed only when the closure holds it
			}
			l.addDirectory(child, add, false)
		case entry.Mode != ModeSubmodule:
			add(entry)
		}
	}
}

// addPath adds the entry at entryPath, every file below it for a directory, or its absence.
func (l *Layout) addPath(entryPath string, keyed map[string]KeyEntry) {
	entry, found := l.entries[entryPath]
	switch {
	case !found:
		keyed[entryPath] = KeyEntry{Path: entryPath, Mode: Absent}
	case entry.Mode == ModeDirectory:
		l.addSubtree(entryPath, func(found Entry) { keyed[found.Path] = KeyEntry(found) })
	default:
		keyed[entryPath] = KeyEntry(entry)
	}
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

// addGlob adds every entry a declared input matches, and the subtree below each for "/...";
// false when it matches nothing.
func (l *Layout) addGlob(glob string, add func(Entry)) bool {
	pattern, subtree := strings.CutSuffix(glob, "/...")
	matched := false
	for entryPath, entry := range l.entries {
		if ok, err := path.Match(pattern, entryPath); err != nil || !ok {
			continue
		}
		matched = true
		switch {
		case entry.Mode == ModeDirectory && subtree:
			l.addSubtree(entryPath, add)
		case entry.Mode != ModeDirectory && entry.Mode != ModeSubmodule:
			add(entry)
		}
	}
	return matched
}

// addLinkTargets adds, for every symbolic link keyed, its target's entries within the tree; a
// link among those is followed in the next round, at most maximumLinkHops rounds, as the kernel
// bounds a chain; a target the tree does not hold is keyed as absent (addPath).
func (l *Layout) addLinkTargets(ctx context.Context, keyed map[string]KeyEntry) error {
	followed := map[string]bool{}
	for range maximumLinkHops {
		pending := make([]string, 0)
		for entryPath, entry := range keyed {
			if entry.Mode == ModeSymlink && !followed[entryPath] {
				pending = append(pending, entryPath)
			}
		}
		if len(pending) == 0 {
			return nil
		}
		ids := make([]string, 0, len(pending))
		for _, link := range pending {
			ids = append(ids, l.entries[link].ID)
		}
		texts, err := l.tree.Blobs(ctx, ids)
		if err != nil {
			return fmt.Errorf("units: read the symbolic links: %w", err)
		}
		for _, link := range pending {
			followed[link] = true
			if target, inside := resolveLink(link, string(texts[l.entries[link].ID])); inside {
				l.addPath(target, keyed) // a link that leaves the tree: keyed by its own entry, its text
			}
		}
	}
	return nil
}

// resolveLink answers a link's target as a path of the tree, false when it leaves the tree.
func resolveLink(link, text string) (string, bool) {
	if strings.HasPrefix(text, "/") {
		return "", false
	}
	target := path.Join(parentOf(link), text)
	if target == ".." || strings.HasPrefix(target, "../") || target == "." {
		return "", false
	}
	return target, true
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
