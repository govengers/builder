package units

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/internal/glob"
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
// names. Extra holds tree paths as TreePath answers them: relative to the root, ".." kept for the
// resolver, which alone knows where it leads; TreePart refuses an absolute one, except
// SkeletonMark, which asks for the tree's skeleton.
type Inputs struct {
	Declared []string
	Extra    []string
}

// SkeletonMark is the path an input set holds when its binary changed directory (B121): Go logs
// the directory a chdir reached, not the way there, and that way depends on which names of the
// tree are directories and which are links, so TreePart keys the tree's skeleton for it. It is
// absolute, so no tree path is ever the mark.
const SkeletonMark = "/skeleton"

// The modes of a skeleton's entries: a directory by its path alone, a link by its path and text.
const (
	skeletonDirectory = "skeleton-directory"
	skeletonLink      = "skeleton-link"
)

// The errors of TreePart.
var (
	// errExtraPath is an extra path that is no tree path (TreePath).
	errExtraPath = errors.New("units: an extra path is no tree path")
	// ErrTooManyLinks is a tree part that would follow more than maximumLinksFollowed symbolic
	// links: the unit is not cached and says so.
	ErrTooManyLinks = errors.New("units: the key follows too many symbolic links")
	// ErrUnkeyedPath is a path that leaves the tree, through a link or a "..", and then goes where
	// the image decides, the tree among the places: on with a "..", or through a process's links
	// (/proc/<pid>/root and the like). Its read cannot be keyed, so the unit is not cached.
	ErrUnkeyedPath = errors.New("not cached: a path leaves the tree by a way the key cannot follow")
)

// maximumLinksFollowed bounds the symbolic links one tree part resolves, those inside the
// directories it reaches included.
const maximumLinksFollowed = 10_000

// workspace is where a sandbox holds the tree (B92): an absolute path below it is a tree path.
const workspace = "/workspace"

// TreePath answers a read the input log records as a tree path: an absolute path below
// /workspace, or a relative one behind the working directory, the resolved tree path the log's
// `chdir` entries left (ResolveDirectory). Only empty and "." components go; every ".." stays for
// the resolver, since a ".." behind a link climbs from where the link leads. False for an absolute
// path outside /workspace, which the image digest keys (B121); ErrUnkeyedPath for one through a
// process's links (throughProcess), which may read the tree (/proc/self/cwd lies in it).
func TreePath(logged, workingDirectory string) (string, bool, error) {
	if !strings.HasPrefix(logged, "/") {
		return strings.Join(splitPath(workingDirectory+"/"+logged), "/"), true, nil
	}
	inTree, inside := belowMount(logged)
	if !inside && throughProcess(atRoot(splitPath(logged))) {
		return "", false, fmt.Errorf("%w: %q", ErrUnkeyedPath, logged)
	}
	return strings.Join(inTree, "/"), inside, nil
}

// atRoot drops the ".." an absolute path's components start with: at "/" they stay there.
func atRoot(components []string) []string {
	for len(components) > 0 && components[0] == ".." {
		components = components[1:]
	}
	return components
}

// belowMount answers an absolute path's components below the mount point /workspace, as the file
// system reads the path: any number of slashes is one, and ".." at "/" stays at "/"; false for a
// path outside the tree.
func belowMount(absolute string) ([]string, bool) {
	components := atRoot(splitPath(absolute))
	if len(components) == 0 || components[0] != strings.TrimPrefix(workspace, "/") {
		return nil, false
	}
	return components[1:], true
}

// ResolveDirectory answers where a tree path that names a directory leads, every link on the way
// followed: the working directory a `chdir` into it leaves; false when it is no directory of the
// tree. It keys nothing: Go logs the directory a chdir reached, not the path it was given, so the
// input log's reader keys the links that lead there instead (ReadInputLog).
func (l *Layout) ResolveDirectory(ctx context.Context, treePath string) (string, bool, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	followed := 0
	reached, err := l.resolve(ctx, treePath, map[string]KeyEntry{}, &followed)
	if err != nil || !reached.found || reached.directory < 0 {
		return "", false, err
	}
	return reached.entry.Path, true, nil
}

// InClosure says whether a tree path is one of the closure's own entries as TreePart keys them: a
// file or symbolic link in a closure directory, or below one in subdirectories that are no package
// of their own, reached without a symbolic link or a ".." on the way (a read through a link may
// leave what the closure keys). A directory is never the closure's own: its listing names
// packages TreePart does not key, so its read belongs in the input set, keyed by its tree id.
func (l *Layout) InClosure(closure []string, treePath string) bool {
	components := splitPath(treePath)
	current := int32(0)
	for index, name := range components {
		found, holds := l.dirs[current].children[name]
		if name == ".." || !holds || found.mode == ModeSymlink || found.mode == ModeSubmodule {
			return false
		}
		if found.dir >= 0 && index == len(components)-1 {
			return false
		}
		if index < len(components)-1 {
			if found.dir < 0 {
				return false
			}
			current = found.dir
		}
	}
	if len(components) == 0 {
		return false
	}
	for directory := current; ; directory = l.dirs[directory].parent {
		if slices.Contains(closure, l.pathOf(directory)) {
			return true
		}
		if directory == 0 || l.ownPackage(directory) || l.otherSource(directory) {
			return false
		}
	}
}

// keyer gathers a tree part: the entries keyed by path, never an absence over a present entry, and
// the links followed against maximumLinksFollowed.
type keyer struct {
	layout   *Layout
	keyed    map[string]KeyEntry
	followed int            // links crossed by resolve
	links    int            // links keyed below directories reached
	expanded map[int32]bool // directories whose links were keyed
}

func (k *keyer) present(entry Entry) { k.keyed[entry.Path] = KeyEntry(entry) }

// absent keys a path the tree does not hold, and never over a present entry: a declared glob that
// matches nothing is keyed absent under its own text, which can name a file the closure keys (a
// name with pattern characters, `[a].txt`, that its glob does not match).
func (k *keyer) absent(treePath string) {
	if _, keyed := k.keyed[treePath]; !keyed {
		k.keyed[treePath] = KeyEntry{Path: treePath, Mode: Absent}
	}
}

// TreePart answers the tree part of a unit's key, sorted (B121): every file and symbolic link of
// each closure directory and of its subdirectories that are no package of their own (`testdata`
// among them), recursively; go.mod and go.sum; every path inputs name, or its absence; and for
// every symbolic link among them what it resolves to. Every path is resolved component by
// component as the file system would (resolve): a link at any component is followed and keyed by
// its own entry, its text; a directory is keyed by its own entry, whose tree id changes with
// anything below it, and by what every link below it resolves to; a path the tree does not hold
// is keyed as absent at its first missing component; with the SkeletonMark among the extra paths,
// the tree's skeleton too. Past maximumLinksFollowed it answers ErrTooManyLinks.
func (l *Layout) TreePart(ctx context.Context, closure []string, inputs Inputs) ([]KeyEntry, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	gathered := &keyer{layout: l, keyed: map[string]KeyEntry{}, expanded: map[int32]bool{}}
	for _, directoryPath := range closure {
		if index, holds := l.directoryAt(directoryPath); holds {
			l.addDirectory(index, directoryPath, gathered, true)
		}
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		if err := gathered.keyPath(ctx, name); err != nil {
			return nil, err
		}
	}
	for _, glob := range inputs.Declared {
		if err := gathered.keyGlob(ctx, glob); err != nil {
			return nil, err
		}
	}
	skeleton, err := gathered.keyExtra(ctx, inputs.Extra)
	if err != nil {
		return nil, err
	}
	if err := gathered.keyLinkTargets(ctx); err != nil {
		return nil, err
	}
	if err := gathered.overLinks(); err != nil {
		return nil, err
	}
	entries := slices.Collect(maps.Values(gathered.keyed))
	if skeleton {
		bones, err := l.skeleton()
		if err != nil {
			return nil, err
		}
		entries = append(entries, bones...)
	}
	return sortedEntries(entries), nil
}

// keyExtra keys the extra paths of an input set and says whether it holds the SkeletonMark.
func (k *keyer) keyExtra(ctx context.Context, extra []string) (bool, error) {
	skeleton := false
	for _, treePath := range extra {
		if treePath == SkeletonMark {
			skeleton = true
			continue
		}
		if strings.HasPrefix(treePath, "/") || treePath != strings.Join(splitPath(treePath), "/") {
			return false, fmt.Errorf("%w: %q", errExtraPath, treePath)
		}
		if err := k.keyPath(ctx, treePath); err != nil {
			return false, err
		}
	}
	return skeleton, nil
}

// skeleton answers the tree's skeleton: every directory by its path, every symbolic link by its
// path and text, no file. Whether a name is a directory, a link or absent decides where a chdir
// through it and back with ".." lands; the files' contents do not, so a unit keyed by it still
// replays across ordinary changes of content. ErrTooManyLinks past maximumLinksFollowed links.
func (l *Layout) skeleton() ([]KeyEntry, error) {
	var bones []KeyEntry
	links := 0
	for index := range l.dirs {
		directoryPath := l.pathOf(int32(index))
		if index > 0 {
			bones = append(bones, KeyEntry{Path: directoryPath, Mode: skeletonDirectory})
		}
		for name, found := range l.dirs[index].children {
			if found.mode != ModeSymlink {
				continue
			}
			if links++; links > maximumLinksFollowed {
				return nil, ErrTooManyLinks
			}
			bones = append(bones, KeyEntry{Path: join(directoryPath, name), Mode: skeletonLink, ID: found.hex()})
		}
	}
	return bones, nil
}

// addDirectory keys every file and symbolic link of a directory, and recursively of its
// subdirectories that are no package of their own; another module is never added. top says the
// directory is a closure's own, whose .go files make it the package it is.
func (l *Layout) addDirectory(index int32, directoryPath string, gathered *keyer, top bool) {
	if !top && l.otherSource(index) {
		return
	}
	for _, name := range sortedNames(l.dirs[index].children) {
		found, entryPath := l.dirs[index].children[name], join(directoryPath, name)
		switch {
		case found.dir >= 0:
			if l.ownPackage(found.dir) {
				continue // a package of its own: keyed only when the closure holds it
			}
			l.addDirectory(found.dir, entryPath, gathered, false)
		case found.mode != ModeSubmodule:
			gathered.present(l.entry(entryPath, found))
		}
	}
}

// otherSource: a directory with a module of its own, whose files are no part of a package above
// it. Below testdata it is that package's data like every other file there (B121): Go builds
// nothing of it, and its tests read it.
func (l *Layout) otherSource(index int32) bool {
	if !l.modules[index] {
		return false
	}
	for current := index; current > 0; current = l.dirs[current].parent {
		if l.dirs[current].name == "testdata" {
			return false
		}
	}
	return true
}

// ownPackage: a directory a pattern could select as a package of its own.
func (l *Layout) ownPackage(index int32) bool {
	return len(l.dirs[index].goFiles) > 0 && !l.excluded(index)
}

// keyPath resolves a tree path and keys what it reaches: a file or link, a directory with the
// links below it, an absence, or nothing beyond the links crossed for a path outside.
func (k *keyer) keyPath(ctx context.Context, treePath string) error {
	reached, err := k.layout.resolve(ctx, treePath, k.keyed, &k.followed)
	if err != nil {
		return err
	}
	switch {
	case reached.outside:
	case !reached.found:
		k.absent(reached.path)
	case reached.directory >= 0:
		k.present(reached.entry)
		if err := k.expandLinks(reached.directory, reached.entry.Path); err != nil {
			return err
		}
	default:
		k.present(reached.entry)
	}
	return k.overLinks()
}

// expandLinks keys every symbolic link below a directory keyed by its tree id, which covers the
// links' texts, not what they lead to outside it: keyLinkTargets resolves each, in one place.
func (k *keyer) expandLinks(index int32, directoryPath string) error {
	if k.expanded[index] {
		return nil
	}
	k.expanded[index] = true
	for _, name := range sortedNames(k.layout.dirs[index].children) {
		found, entryPath := k.layout.dirs[index].children[name], join(directoryPath, name)
		switch {
		case found.dir >= 0:
			if err := k.expandLinks(found.dir, entryPath); err != nil {
				return err
			}
		case found.mode == ModeSymlink:
			k.present(k.layout.entry(entryPath, found))
			if k.links++; k.links > maximumLinksFollowed {
				return fmt.Errorf("%w: over %d", ErrTooManyLinks, maximumLinksFollowed)
			}
		}
	}
	return nil
}

func (k *keyer) overLinks() error {
	if k.followed > maximumLinksFollowed || k.links > maximumLinksFollowed {
		return fmt.Errorf("%w: over %d", ErrTooManyLinks, maximumLinksFollowed)
	}
	return nil
}

// keyGlob keys every path a declared input matches, component by component below the literal part
// of the pattern (links followed as resolve follows them), and the files below each match for
// "/..."; a pattern that matches nothing is keyed as absent under its own text.
func (k *keyer) keyGlob(ctx context.Context, declared string) error {
	segments, subtree := glob.Split(declared)
	matches, err := k.expand(ctx, "", segments)
	if err != nil {
		return err
	}
	if len(matches) == 0 {
		k.absent(declared)
		return nil
	}
	for _, match := range matches {
		if err := k.keyPath(ctx, match); err != nil {
			return err
		}
		if !subtree {
			continue
		}
		reached, err := k.layout.resolve(ctx, match, k.keyed, &k.followed)
		if err != nil {
			return err
		}
		if reached.found && reached.directory >= 0 {
			k.layout.addSubtree(reached.directory, reached.entry.Path, k)
		}
	}
	return nil
}

// expand answers the tree paths that match the pattern's segments below prefix: a literal segment
// is taken as it is (resolve keys it present or absent), one with a pattern's metacharacters is
// matched against the children of the directory prefix resolves to.
func (k *keyer) expand(ctx context.Context, prefix string, segments []string) ([]string, error) {
	if len(segments) == 0 {
		if prefix == "" {
			return nil, nil
		}
		return []string{prefix}, nil
	}
	segment, rest := segments[0], segments[1:]
	if !strings.ContainsAny(segment, `*?[\`) {
		return k.expand(ctx, join(prefix, segment), rest)
	}
	reached, err := k.layout.resolve(ctx, prefix, k.keyed, &k.followed)
	if err != nil || !reached.found || reached.directory < 0 {
		return nil, err
	}
	var matches []string
	for _, name := range sortedNames(k.layout.dirs[reached.directory].children) {
		if !glob.MatchSegment(segment, name) {
			continue
		}
		found, err := k.expand(ctx, join(prefix, name), rest)
		if err != nil {
			return nil, err
		}
		matches = append(matches, found...)
	}
	slices.Sort(matches)
	return matches, nil
}

// addSubtree keys every file and symbolic link below a directory, whatever packages it holds.
func (l *Layout) addSubtree(index int32, directoryPath string, gathered *keyer) {
	for _, name := range sortedNames(l.dirs[index].children) {
		found, entryPath := l.dirs[index].children[name], join(directoryPath, name)
		switch {
		case found.dir >= 0:
			l.addSubtree(found.dir, entryPath, gathered)
		case found.mode != ModeSubmodule:
			gathered.present(l.entry(entryPath, found))
		}
	}
}

// keyLinkTargets keys what every symbolic link keyed resolves to, until no new link is keyed.
func (k *keyer) keyLinkTargets(ctx context.Context) error {
	done := map[string]bool{}
	for {
		var links []string
		for entryPath, entry := range k.keyed {
			if entry.Mode == ModeSymlink && !done[entryPath] {
				links = append(links, entryPath)
			}
		}
		if len(links) == 0 {
			return nil
		}
		slices.Sort(links)
		for _, link := range links {
			done[link] = true
			if err := k.keyPath(ctx, link); err != nil {
				return err
			}
		}
	}
}

// reached is where resolve ends: the entry it reached (directory its index, -1 for anything
// else), or the tree path of the first component the tree does not hold (found false), or outside
// the tree (a link that leaves it, or one past the bound of hops).
type reached struct {
	entry     Entry
	directory int32
	path      string
	found     bool
	outside   bool
}

// resolve walks a tree path component by component as the file system does: a symbolic link at any
// component, the last one included, is keyed by its own entry and replaced by its text, a relative
// text against the link's directory, an absolute one below /workspace against the root; ".." goes
// to the parent of the directory reached so far. A link that leaves the tree, or one past
// maximumLinkHops in all, ends the walk outside: the links crossed stay keyed by their text, as
// the kernel would refuse the read. A component the tree does not hold ends it absent there, and
// a file named as a directory ends it at the file.
func (l *Layout) resolve(ctx context.Context, treePath string, keyed map[string]KeyEntry, followed *int) (reached, error) {
	components := splitPath(treePath)
	current := int32(0)
	for hops := 0; len(components) > 0; {
		component := components[0]
		components = components[1:]
		switch component {
		case ".":
			continue
		case "..":
			var inside bool
			if current, components, inside = l.climb(current, components); !inside {
				return reached{outside: true, directory: -1}, leftByAnUnkeyedWay(treePath, components)
			}
			continue
		}
		found, holds := l.dirs[current].children[component]
		entryPath := join(l.pathOf(current), component)
		if !holds {
			return reached{path: entryPath, directory: -1}, nil
		}
		entry := l.entry(entryPath, found)
		switch {
		case found.mode == ModeSymlink:
			keyed[entryPath] = KeyEntry(entry)
			*followed++
			if hops++; hops > maximumLinkHops {
				return reached{outside: true, directory: -1}, nil
			}
			var err error
			if current, components, err = l.followLink(ctx, entry, current, components); err != nil || current < 0 {
				return reached{outside: true, directory: -1}, errors.Join(err, leftByAnUnkeyedWay(treePath, components))
			}
		case found.dir >= 0:
			current = found.dir
		default:
			return reached{entry: entry, path: entryPath, found: true, directory: -1}, nil // a file; named as a directory, the read fails at it
		}
	}
	return reached{entry: l.entryOf(current), path: l.pathOf(current), found: true, directory: current}, nil
}

// followLink replaces a link by its text: a relative text goes on from the link's directory
// (current), an absolute one below the mount point from the root; the directory -1 when the text
// leaves the tree, with the components the walk would go on with outside. An absolute text is
// judged with the components after it: a link to "/" followed by "workspace" leads into the tree.
func (l *Layout) followLink(ctx context.Context, link Entry, current int32, components []string) (int32, []string, error) {
	text, err := l.linkText(ctx, link)
	if err != nil {
		return 0, nil, err
	}
	if !strings.HasPrefix(text, "/") {
		return current, append(splitPath(text), components...), nil
	}
	// judged with what follows it, as the kernel walks it: "/" then "workspace" is the tree's root
	outside := append(splitPath(text), components...)
	inTree, inside := belowMount("/" + strings.Join(outside, "/"))
	if !inside {
		return -1, outside, nil
	}
	return 0, inTree, nil
}

// climb applies a ".." to the directory reached: its parent, or at the root "/", where further
// ".." stay, and when "workspace" follows, the mount point and so the root again; false when it
// leaves the tree.
func (l *Layout) climb(current int32, components []string) (int32, []string, bool) {
	if current != 0 {
		return l.dirs[current].parent, components, true
	}
	for len(components) > 0 && components[0] == ".." { // "/.." is "/": more climbing stays there
		components = components[1:]
	}
	if len(components) > 0 && components[0] == strings.TrimPrefix(workspace, "/") {
		return 0, components[1:], true
	}
	return 0, components, false
}

// leftByAnUnkeyedWay answers ErrUnkeyedPath for a walk that left the tree and goes on outside by
// a way that may lead back into it: a ".." still ahead, which the image's links decide, or a
// process's links.
func leftByAnUnkeyedWay(treePath string, outside []string) error {
	if slices.Contains(outside, "..") || throughProcess(outside) {
		return fmt.Errorf("%w: %q", ErrUnkeyedPath, treePath)
	}
	return nil
}

// throughProcess says whether a path goes through a process's links to its directories and files:
// /proc/<self, thread-self or a pid>, or one of its tasks /task/<tid>, then cwd or root, or past
// its fd directory (a descriptor); and past /dev/fd. The fd directories' own listings lead
// nowhere.
func throughProcess(components []string) bool {
	if len(components) > 2 && components[0] == "dev" && components[1] == "fd" {
		return true
	}
	if len(components) < 3 || components[0] != "proc" || !processID(components[1]) {
		return false
	}
	below := components[2:]
	if below[0] == "task" && len(below) > 2 && numeric(below[1]) {
		below = below[2:]
	}
	return below[0] == "cwd" || below[0] == "root" || below[0] == "fd" && len(below) > 1
}

// processID says whether a component of /proc names a process: self, thread-self or a pid.
func processID(component string) bool {
	return component == "self" || component == "thread-self" || numeric(component)
}

// numeric says whether a component is a number.
func numeric(component string) bool {
	return component != "" && strings.Trim(component, "0123456789") == ""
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

// splitPath answers a path's components without the empty and "." ones; ".." stays.
func splitPath(treePath string) []string {
	var components []string
	for component := range strings.SplitSeq(treePath, "/") {
		if component != "" && component != "." {
			components = append(components, component)
		}
	}
	return components
}

// sortedEntries answers the entries in a total order, path then mode then id, each once: the key
// hashes them in this order (B24), whatever order the maps they were gathered in gave. One path may
// stay twice with different modes, a directory keyed by its tree id beside its skeleton entry:
// they say different things, and keeping both keeps the order total without choosing between them.
func sortedEntries(entries []KeyEntry) []KeyEntry {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b KeyEntry) int {
		return cmp.Or(strings.Compare(a.Path, b.Path), strings.Compare(a.Mode, b.Mode), strings.Compare(a.ID, b.ID))
	})
	return slices.Compact(sorted)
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
