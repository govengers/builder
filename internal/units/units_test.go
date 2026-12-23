package units_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"path"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

// file is one path of a fixture tree: its content and its mode (a regular file when empty).
type file struct {
	content string
	mode    string
}

// fakeTree is a tree from paths, its object ids the contents' hashes, its directories implied.
type fakeTree struct {
	files        map[string]file
	largestAsked int
	byID         map[string]string
}

func treeOf(files map[string]string) *fakeTree {
	tree := &fakeTree{files: map[string]file{}}
	for name, content := range files {
		tree.files[name] = file{content: content}
	}
	return tree
}

func idOf(mode, content string) string {
	sum := sha256.Sum256([]byte(mode + "\x00" + content))
	return hex.EncodeToString(sum[:20])
}

// Root changes with anything in the tree, as git's tree id does.
func (t *fakeTree) Root() string {
	var all []string
	for name, found := range t.files {
		all = append(all, name+"\x00"+found.mode+"\x00"+found.content)
	}
	slices.Sort(all)
	return idOf("tree", strings.Join(all, "\x01"))
}

func (t *fakeTree) Entries(_ context.Context, visit func(units.Entry) error) error {
	directories := map[string]bool{}
	var entries []units.Entry
	for name, found := range t.files {
		mode := found.mode
		if mode == "" {
			mode = units.ModeFile
		}
		entries = append(entries, units.Entry{Path: name, Mode: mode, ID: idOf(mode, found.content)})
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			directories[parent] = true
		}
	}
	for directory := range directories {
		// a directory's id changes with anything below it, as git's tree id does
		var below []string
		for name, found := range t.files {
			if strings.HasPrefix(name, directory+"/") {
				below = append(below, name+"\x00"+found.mode+"\x00"+found.content)
			}
		}
		slices.Sort(below)
		entries = append(entries, units.Entry{Path: directory, Mode: units.ModeDirectory, ID: idOf("tree", strings.Join(below, "\x01"))})
	}
	// a directory before its entries, as ls-tree -r -t lists them
	slices.SortFunc(entries, func(a, b units.Entry) int { return strings.Compare(a.Path, b.Path) })
	for _, entry := range entries {
		if err := visit(entry); err != nil {
			return err
		}
	}
	return nil
}

func (t *fakeTree) Blobs(_ context.Context, ids []string, maximum int, visit func(string, []byte, bool) error) error {
	t.largestAsked = max(t.largestAsked, maximum)
	if t.byID == nil {
		t.byID = map[string]string{}
		for _, found := range t.files {
			mode := found.mode
			if mode == "" {
				mode = units.ModeFile
			}
			t.byID[idOf(mode, found.content)] = found.content
		}
	}
	for _, id := range ids {
		content, found := t.byID[id]
		if !found {
			continue
		}
		if err := visit(id, []byte(content)[:min(len(content), maximum)], len(content) <= maximum); err != nil {
			return err
		}
	}
	return nil
}

// module is a small module: a and b, a importing b, c on its own, with testdata, a tagged-out
// file importing c, a nested module and a package below b that is its own.
func module() map[string]string {
	return map[string]string{
		"go.mod":                "module example.com/m\n\ngo 1.27\n",
		"go.sum":                "",
		"a/a.go":                "package a\n\nimport \"example.com/m/b\"\n\nvar _ = b.B\n",
		"a/a_test.go":           "package a\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) {}\n",
		"a/tagged.go":           "//go:build never\n\npackage a\n\nimport _ \"example.com/m/c\"\n",
		"a/testdata/golden.txt": "golden\n",
		"a/testdata/mod/go.mod": "module example.com/fixture\n",
		"a/testdata/mod/m.go":   "package m\n",
		"b/b.go":                "package b\n\nconst B = 1\n",
		"b/sub/sub.go":          "package sub\n",
		"c/c.go":                "package c\n",
		"nested/go.mod":         "module example.com/nested\n",
		"nested/n.go":           "package n\n",
		"nested/inner/inner.go": "package inner\n",
		"_ignored/i.go":         "package i\n",
		"docs/readme.md":        "readme\n",
		"vendor/x/x.go":         "package x\n",
	}
}

func read(t *testing.T, files map[string]string) *units.Layout {
	t.Helper()
	layout, err := units.Read(t.Context(), treeOf(files))
	require.NoError(t, err)
	return layout
}

// The candidates are every directory under the patterns with a .go file, whatever its build
// constraints, testdata, vendor, '.', '_' and other modules excluded with their subtrees (B120).
func TestTheCandidatesAreThePatternsPackageDirectories(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	require.Equal(t, "example.com/m", layout.ModulePath())
	require.Equal(t, "example.com/m/a", layout.ImportPath("a"))

	all, err := layout.Candidates([]string{"./..."})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "b/sub", "c"}, all, "nested, _ignored and vendor excluded with their subtrees")
	one, err := layout.Candidates([]string{"./b"})
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, one)
	below, err := layout.Candidates([]string{"./b/...", "./a"})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b", "b/sub"}, below)

	for _, pattern := range []string{"./nested/...", "./nested/inner", "./docs", "./missing/..."} {
		_, err := layout.Candidates([]string{pattern})
		require.ErrorIs(t, err, units.ErrPattern, pattern)
	}
	_, err = units.Read(t.Context(), treeOf(map[string]string{"a/a.go": "package a\n"}))
	require.ErrorIs(t, err, units.ErrPattern, "no go.mod at the root")
}

// A package's closure is its directory and the module's packages it imports, transitively, from
// every .go file whatever its build constraints (B121): a superset of any build's.
func TestTheClosureFollowsEveryImportClause(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	closure, err := layout.Closure(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"a", "b", "c"}}, closure, "c through the tagged-out file")
	closure, err = layout.Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, closure.Directories)

	broken := module()
	broken["b/broken.go"] = "package b\n\nimport (\n"
	closure, err = read(t, broken).Closure(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"_ignored", "a", "b", "b/sub", "c", "vendor/x"}, Fallback: "b/broken.go"}, closure,
		"an import clause the walk reaches that does not parse makes the closure every directory of the module, and says which file")
	closure, err = read(t, broken).Closure(t.Context(), "c")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"c"}}, closure, "a package that does not reach it keeps its own")

	ignored := module()
	ignored["a/testdata/broken.go"], ignored["_ignored/broken.go"] = "package broken\n\nimport (\n", "package i\n\nimport (\n"
	closure, err = read(t, ignored).Closure(t.Context(), "a")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"a", "b", "c"}}, closure, "a broken file below testdata or _ counts for nothing that does not import it")
}

func keyOf(t *testing.T, files map[string]string, directory string, inputs units.Inputs) string {
	t.Helper()
	layout := read(t, files)
	closure, err := layout.Closure(t.Context(), directory)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), closure.Directories, inputs)
	require.NoError(t, err)
	return units.FullKey("static", part, nil)
}

// The tree part keys every file of the closure, testdata included, go.mod and go.sum, and nothing
// outside: a change inside changes the key, one outside does not (B121).
func TestTheTreePartKeysTheClosureAndNothingElse(t *testing.T) {
	t.Parallel()
	base := keyOf(t, module(), "a", units.Inputs{})
	changed := func(name, content string) string {
		files := module()
		files[name] = content
		return keyOf(t, files, "a", units.Inputs{})
	}
	for name, content := range map[string]string{
		"b/b.go": "package b\n\nconst B = 2\n", "a/testdata/golden.txt": "other\n", "go.sum": "x\n", "c/c.go": "package c // changed\n",
		"a/new.txt":           "a file the package's directory gains\n",
		"a/testdata/mod/m.go": "package m // a module below testdata is test data\n",
	} {
		require.NotEqual(t, base, changed(name, content), "%s is in the key", name)
	}
	for name, content := range map[string]string{
		"b/sub/sub.go": "package sub // its own package, outside the closure\n", "docs/readme.md": "other\n", "nested/n.go": "package n // another module\n",
	} {
		require.Equal(t, base, changed(name, content), "%s is not in the key", name)
	}
	executable := module()
	tree := treeOf(executable)
	tree.files["b/b.go"] = file{content: executable["b/b.go"], mode: units.ModeExecutable}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), []string{"a", "b", "c"}, units.Inputs{})
	require.NoError(t, err)
	require.NotEqual(t, base, units.FullKey("static", part, nil), "the mode is keyed")
}

// Declared inputs follow B119's dialect, a path that is absent is keyed as absent, and the extra
// paths of an input set are keyed whether they exist or not.
func TestInputsAndAbsentPathsAreKeyed(t *testing.T) {
	t.Parallel()
	files := module()
	declared := units.Inputs{Declared: []string{"docs/*.md", "config/..."}}
	base := keyOf(t, files, "b", declared)
	files["docs/readme.md"] = "changed\n"
	require.NotEqual(t, base, keyOf(t, files, "b", declared), "a declared glob's file")
	files["config/x.yaml"] = "appears\n"
	appeared := keyOf(t, files, "b", declared)
	require.NotEqual(t, keyOf(t, module(), "b", declared), appeared, "a subtree that appears is keyed, its absence was")
	files["config/deep/y.yaml"] = "deeper\n"
	require.NotEqual(t, appeared, keyOf(t, files, "b", declared), "the whole subtree")

	extra := units.Inputs{Extra: []string{"docs/readme.md", "config.local.yaml"}}
	without := keyOf(t, module(), "b", extra)
	withLocal := module()
	withLocal["config.local.yaml"] = "local\n"
	require.NotEqual(t, without, keyOf(t, withLocal, "b", extra), "an absent extra path that appears changes the key")
}

// keyOfTree keys package b's closure of a tree with links, and inputs.
func keyOfTree(t *testing.T, files map[string]string, links map[string]string, inputs units.Inputs) string {
	t.Helper()
	tree := treeOf(files)
	for link, text := range links {
		tree.files[link] = file{content: text, mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), []string{"b"}, inputs)
	require.NoError(t, err)
	return units.FullKey("static", part, nil)
}

// Every path is resolved component by component as the file system would (B121): for each case
// the key changes when the file read through the links changes, and not when another file does.
func TestPathsResolveAsTheFileSystemDoes(t *testing.T) {
	t.Parallel()
	withShared := func(change map[string]string) map[string]string {
		files := module()
		for name, content := range map[string]string{"shared/data.txt": "one\n", "shared/other.txt": "other\n", "conf/v2/app.yaml": "v2\n", "conf/v1/app.yaml": "v1\n"} {
			files[name] = content
		}
		for name, content := range change {
			files[name] = content
		}
		return files
	}
	cases := map[string]struct {
		links  map[string]string
		inputs units.Inputs
		read   string // the file the read reaches
		root   bool   // the walk keys the root, whose id changes with any file
	}{
		"an extra path through a linked directory":         {map[string]string{"conf/current": "v2"}, units.Inputs{Extra: []string{"conf/current/app.yaml"}}, "conf/v2/app.yaml", false},
		"a declared input through a linked directory":      {map[string]string{"conf/current": "v2"}, units.Inputs{Declared: []string{"conf/current/app.yaml"}}, "conf/v2/app.yaml", false},
		"a closure link through a linked directory":        {map[string]string{"conf/current": "v2", "b/config": "../conf/current/app.yaml"}, units.Inputs{}, "conf/v2/app.yaml", false},
		"a closure link written absolute below /workspace": {map[string]string{"b/data": "/workspace/shared/data.txt"}, units.Inputs{}, "shared/data.txt", false},
		"an extra path through a closure link to the root": {map[string]string{"b/root": ".."}, units.Inputs{Extra: []string{"b/root/shared/data.txt"}}, "shared/data.txt", true},
		"a chain of links":                         {map[string]string{"b/first": "../shared/second", "shared/second": "third", "shared/third": "data.txt"}, units.Inputs{}, "shared/data.txt", false},
		"a .. after a link":                        {map[string]string{"b/up": "../conf/v2", "b/through": "up/../v1/app.yaml"}, units.Inputs{}, "conf/v1/app.yaml", false},
		"a declared glob below a linked directory": {map[string]string{"conf/current": "v2"}, units.Inputs{Declared: []string{"conf/current/*.yaml"}}, "conf/v2/app.yaml", false},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			base := keyOfTree(t, withShared(nil), testCase.links, testCase.inputs)
			require.NotEqual(t, base, keyOfTree(t, withShared(map[string]string{testCase.read: "changed\n"}), testCase.links, testCase.inputs), "the file read")
			if !testCase.root {
				require.Equal(t, base, keyOfTree(t, withShared(map[string]string{"shared/other.txt": "changed\n"}), testCase.links, testCase.inputs), "another file")
			}
		})
	}

	// a link that leaves the tree is keyed by its text alone, an absolute one outside /workspace too
	for _, text := range []string{"../../etc/passwd", "/etc/passwd"} {
		links := map[string]string{"b/outside": text}
		base := keyOfTree(t, withShared(nil), links, units.Inputs{})
		require.Equal(t, base, keyOfTree(t, withShared(map[string]string{"shared/data.txt": "two\n"}), links, units.Inputs{}), text)
		require.NotEqual(t, base, keyOfTree(t, withShared(nil), map[string]string{"b/outside": text + "x"}, units.Inputs{}), "its text")
	}
	// a cycle ends at the bound of hops, keyed by the links' texts, without an error
	cycle := map[string]string{"b/loop": "../shared/loop", "shared/loop": "../b/loop"}
	require.NotEmpty(t, keyOfTree(t, withShared(nil), cycle, units.Inputs{}))
	// an absent target is keyed, and keyed differently once it appears
	missing := map[string]string{"b/missing": "../shared/missing.txt"}
	require.NotEqual(t, keyOfTree(t, withShared(nil), missing, units.Inputs{}), keyOfTree(t, withShared(map[string]string{"shared/missing.txt": "now\n"}), missing, units.Inputs{}))
}

// A declared input or an extra path that names a directory keys the directory's own entry, whose
// tree id changes with anything below it (B121).
func TestADirectoryNamedWithoutItsSubtreeIsKeyedByItsTreeID(t *testing.T) {
	t.Parallel()
	files := module()
	files["docs/guide/a.md"] = "a\n"
	for _, inputs := range []units.Inputs{{Declared: []string{"docs/guide"}}, {Extra: []string{"docs/guide"}}} {
		base := keyOf(t, files, "b", inputs)
		changed := module()
		changed["docs/guide/a.md"] = "changed\n"
		require.NotEqual(t, base, keyOf(t, changed, "b", inputs), "%+v", inputs)
	}
}

// Extra paths are tree paths: TreePath turns a logged read into one, every ".." kept for the
// resolver, and TreePart refuses an absolute one; InClosure is exactly what TreePart keys of the
// closure, reached without a link.
func TestExtraPathsAreTreePaths(t *testing.T) {
	t.Parallel()
	for logged, expected := range map[string]string{
		"/workspace/shared/data.txt": "shared/data.txt", "testdata/x": "a/testdata/x", "../b/b.go": "a/../b/b.go", "/workspace": "", "./x//y": "a/x/y",
	} {
		treePath, inside, err := units.TreePath(logged, "a")
		require.NoError(t, err, logged)
		require.True(t, inside, logged)
		require.Equal(t, expected, treePath, logged)
	}
	for _, logged := range []string{"/etc/passwd", "/workspacex/y"} {
		_, inside, err := units.TreePath(logged, "a")
		require.NoError(t, err, logged)
		require.False(t, inside, logged)
	}
	for _, logged := range []string{"/proc/self/cwd/shared/data.txt", "/proc/self/root/workspace/a", "/../proc/1/task/2/cwd", "/dev/fd/3/x"} {
		_, _, err := units.TreePath(logged, "a")
		require.ErrorIs(t, err, units.ErrUnkeyedPath, "%s may read the tree", logged)
	}
	for _, logged := range []string{"/proc/self/status", "/proc/self/fd", "/dev/fd"} {
		_, inside, err := units.TreePath(logged, "a")
		require.NoError(t, err, logged)
		require.False(t, inside, logged)
	}
	layout := read(t, module())
	for _, extra := range []string{"/workspace/a", "./a", "a//b"} {
		_, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{extra}})
		require.Error(t, err, extra)
	}
	closure := []string{"a", "b"}
	require.True(t, layout.InClosure(closure, "a/a.go"))
	require.True(t, layout.InClosure(closure, "a/testdata/mod/m.go"), "a module below testdata is test data")
	require.True(t, layout.InClosure(closure, "a/testdata/golden.txt"))
	require.False(t, layout.InClosure(closure, "a/../a/a.go"), "a .. on the way")
	require.False(t, layout.InClosure(closure, "b/sub/sub.go"), "a package of its own")
	require.False(t, layout.InClosure(closure, "docs/readme.md"))
	require.False(t, layout.InClosure(closure, "go.mod"), "the root is no closure directory here")
}

// A logged read with ".." behind a link, or relative to a working directory a chdir into a link
// left, reaches what the file system reads, and its key changes with that file.
func TestALoggedReadKeepsItsDotDotForTheResolver(t *testing.T) {
	t.Parallel()
	files := func(image string) map[string]string {
		changed := module()
		changed["static/sub/x.txt"], changed["static/img.txt"], changed["img.txt"] = "x\n", image, "decoy\n"
		changed["shared/assets/a.txt"], changed["shared/config.yaml"], changed["config.yaml"] = "a\n", image, "decoy\n"
		return changed
	}
	links := map[string]string{"x": "static/sub", "assets": "shared/assets"}
	through, inside, err := units.TreePath("x/../img.txt", "")
	require.NoError(t, err)
	require.True(t, inside)
	require.Equal(t, "x/../img.txt", through)
	require.NotEqual(t, keyOfTree(t, files("one\n"), links, units.Inputs{Extra: []string{through}}), keyOfTree(t, files("two\n"), links, units.Inputs{Extra: []string{through}}),
		"x/../img.txt reads static/img.txt")

	tree := treeOf(files("one\n"))
	for link, text := range links {
		tree.files[link] = file{content: text, mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	workingDirectory, isDirectory, err := layout.ResolveDirectory(t.Context(), "assets")
	require.NoError(t, err)
	require.True(t, isDirectory)
	require.Equal(t, "shared/assets", workingDirectory, "a chdir into a link works where it leads")
	afterChdir, inside, err := units.TreePath("../config.yaml", workingDirectory)
	require.NoError(t, err)
	require.True(t, inside)
	require.NotEqual(t, keyOfTree(t, files("one\n"), links, units.Inputs{Extra: []string{afterChdir}}), keyOfTree(t, files("two\n"), links, units.Inputs{Extra: []string{afterChdir}}),
		"../config.yaml after chdir(assets) reads shared/config.yaml")
}

// A directory keyed by its tree id is keyed with what the links inside it resolve to, so a link
// into a directory whose own links lead elsewhere keeps those targets in the key.
func TestADirectorysLinksAreResolvedToo(t *testing.T) {
	t.Parallel()
	files := func(data string) map[string]string {
		changed := module()
		changed["conf/plain.txt"], changed["shared/data.txt"] = "plain\n", data
		return changed
	}
	links := map[string]string{"b/testdata/conf": "../../conf", "conf/shared.txt": "../shared/data.txt"}
	require.NotEqual(t, keyOfTree(t, files("one\n"), links, units.Inputs{}), keyOfTree(t, files("two\n"), links, units.Inputs{}), "through a closure link to a directory")
	declared := units.Inputs{Declared: []string{"conf"}}
	only := map[string]string{"conf/shared.txt": "../shared/data.txt"}
	require.NotEqual(t, keyOfTree(t, files("one\n"), only, declared), keyOfTree(t, files("two\n"), only, declared), "a declared directory without /...")

	tree := treeOf(files("one\n"))
	for link, text := range links {
		tree.files[link] = file{content: text, mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	require.False(t, layout.InClosure([]string{"b"}, "b/testdata/conf/shared.txt"), "a read through a link is not the closure's own")
}

// The resolver keys every link it crosses, keys an absence at the first missing component without
// overwriting a present entry, and keys the root by the tree's own id.
func TestTheResolversEdges(t *testing.T) {
	t.Parallel()
	files := module()
	files["shared/d1/f.txt"], files["shared/data.txt"] = "same\n", "data\n"
	// a crossed link retargeted to the same place (another text) changes the key
	first := keyOfTree(t, files, map[string]string{"b/link": "../shared/mid/f.txt", "shared/mid": "d1"}, units.Inputs{})
	require.NotEqual(t, first, keyOfTree(t, files, map[string]string{"b/link": "../shared/mid/f.txt", "shared/mid": "./d1"}, units.Inputs{}), "a crossed link is keyed")
	// an absence through ".." never overwrites the present entry it climbs back to
	present := keyOfTree(t, files, map[string]string{"b/link": "../shared/nothere/../data.txt"}, units.Inputs{Extra: []string{"shared/data.txt"}})
	changed := module()
	changed["shared/d1/f.txt"], changed["shared/data.txt"] = "same\n", "changed\n"
	require.NotEqual(t, present, keyOfTree(t, changed, map[string]string{"b/link": "../shared/nothere/../data.txt"}, units.Inputs{Extra: []string{"shared/data.txt"}}))
	// a link to the root keys the tree's own id, which changes with anything
	root := map[string]string{"b/up": ".."}
	rootChanged := module()
	rootChanged["shared/d1/f.txt"], rootChanged["shared/data.txt"], rootChanged["docs/readme.md"] = "same\n", "data\n", "changed\n"
	require.NotEqual(t, keyOfTree(t, files, root, units.Inputs{}), keyOfTree(t, rootChanged, root, units.Inputs{}), "a file far from the closure, below the root the link reaches")
}

// A .go file is read up to the end of its import clauses only: a head cut before a declaration
// follows them falls back, and the plan asks for no more than the head's bound.
func TestAGoFileIsReadToItsImportClausesOnly(t *testing.T) {
	t.Parallel()
	files := module()
	files["b/big.go"] = "package b\n\nimport \"example.com/m/c\"\n\nvar padding = `" + strings.Repeat("x", 200<<10) + "`\n"
	tree := treeOf(files)
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	closure, err := layout.Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, units.Closure{Directories: []string{"b", "c"}}, closure, "its imports end within the head")
	require.LessOrEqual(t, tree.largestAsked, 1<<20, "never more than a bounded head")

	long := module()
	long["b/long.go"] = "package b\n\n/*" + strings.Repeat("y", 200<<10) + "*/\n\nimport \"example.com/m/c\"\n"
	closure, err = read(t, long).Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, "b/long.go", closure.Fallback, "import clauses that do not end within the head fall back")
}

// The keys: equal parts in any order give equal keys, and every part of the static key counts.
func TestTheKeysAreOrderFree(t *testing.T) {
	t.Parallel()
	static := units.Static{BinarySHA256: "b", Flags: []string{"-race", "-short"}, Timeout: time.Minute, FixtureKey: "", ImageDigest: "d", Policy: "p"}
	reordered := static
	reordered.Flags = []string{"-short", "-race"}
	require.Equal(t, static.Key(), reordered.Key())
	for name, change := range map[string]func(*units.Static){
		"binary": func(s *units.Static) { s.BinarySHA256 = "c" }, "flags": func(s *units.Static) { s.Flags = []string{"-race"} },
		"timeout": func(s *units.Static) { s.Timeout = 2 * time.Minute }, "fixtures": func(s *units.Static) { s.FixtureKey = "k" },
		"image": func(s *units.Static) { s.ImageDigest = "e" }, "policy": func(s *units.Static) { s.Policy = "q" },
	} {
		changed := static
		change(&changed)
		require.NotEqual(t, static.Key(), changed.Key(), name)
	}
	one := []units.KeyEntry{{Path: "a", Mode: units.ModeFile, ID: "1"}, {Path: "b", Mode: units.Absent}}
	two := []units.KeyEntry{one[1], one[0], one[0]}
	require.Equal(t, units.FullKey(static.Key(), one, map[string]string{"X": "1", "Y": "2"}), units.FullKey(static.Key(), two, map[string]string{"Y": "2", "X": "1"}))
	require.NotEqual(t, units.FullKey(static.Key(), one, map[string]string{"X": "1"}), units.FullKey(static.Key(), one, map[string]string{"X": "2"}), "an environment value")
	require.NotEqual(t, units.FullKey("s", []units.KeyEntry{{Path: "a\nb", Mode: units.ModeFile, ID: "1"}}, nil),
		units.FullKey("s", []units.KeyEntry{{Path: "a", Mode: units.ModeFile, ID: "1"}, {Path: "b", Mode: units.ModeFile, ID: "1"}}, nil), "a newline in a path runs into nothing")
}

// A head cut inside the keyword of a later import, or behind a complete import with another one
// beyond the bound, falls back: no import is lost to the cut.
func TestAHeadCutBeforeAnImportFallsBack(t *testing.T) {
	t.Parallel()
	const bound = 64 << 10
	prefix := "package b\n\nimport \"example.com/m/c\"\n\n"
	var padding strings.Builder
	for padding.Len()+len(prefix) < bound-200 {
		padding.WriteString("// " + strings.Repeat("p", 60) + "\n")
	}
	filler := bound - len(prefix) - padding.Len() - len("imp")
	head := prefix + padding.String() + "//" + strings.Repeat("q", filler-3) + "\n"
	require.Len(t, head+"imp", bound)
	cutAtImp := module()
	cutAtImp["b/cut.go"] = head + "import \"example.com/m/a\"\n"
	closure, err := read(t, cutAtImp).Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, "b/cut.go", closure.Fallback, "a head ending in imp proves nothing")

	behind := module()
	behind["b/behind.go"] = prefix + strings.Repeat("// "+strings.Repeat("r", 60)+"\n", 2000) + "import \"example.com/m/a\"\n"
	closure, err = read(t, behind).Closure(t.Context(), "b")
	require.NoError(t, err)
	require.Equal(t, "b/behind.go", closure.Fallback, "a second import beyond the bound")
}

// generatedTree lists a deep tree of long names without holding it: chains of directories of
// 240-byte names, a file at each level.
type generatedTree struct{ chains, depth int }

func (g generatedTree) Root() string { return idOf("tree", "generated") }

func (g generatedTree) Entries(_ context.Context, visit func(units.Entry) error) error {
	if err := visit(units.Entry{Path: "go.mod", Mode: units.ModeFile, ID: idOf(units.ModeFile, "module example.com/m\n")}); err != nil {
		return err
	}
	for chain := range g.chains {
		directory := ""
		for level := range g.depth {
			name := fmt.Sprintf("%06d-%02d-%s", chain, level, strings.Repeat("n", 230))
			directory = strings.TrimPrefix(directory+"/"+name, "/")
			if err := visit(units.Entry{Path: directory, Mode: units.ModeDirectory, ID: idOf("tree", directory)}); err != nil {
				return err
			}
			if err := visit(units.Entry{Path: directory + "/f.txt", Mode: units.ModeFile, ID: idOf(units.ModeFile, "f")}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g generatedTree) Blobs(_ context.Context, ids []string, _ int, visit func(string, []byte, bool) error) error {
	for _, id := range ids {
		if err := visit(id, []byte("module example.com/m\n"), true); err != nil {
			return err
		}
	}
	return nil
}

// The layout holds names, not paths: a tree whose paths add up to about 60 MB costs a few MB.
func TestTheLayoutHoldsNamesNotPaths(t *testing.T) {
	tree := generatedTree{chains: 1100, depth: 15} // 33 000 entries of 15-level paths, about 1800 bytes each
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	held := int64(after.HeapAlloc) - int64(before.HeapAlloc) //nolint:gosec // G115: heap sizes far below 2^63
	require.Less(t, held, int64(30<<20), "the layout holds %d bytes for paths of about 60 MB", held)
	require.Equal(t, "example.com/m", layout.ModulePath())
	runtime.KeepAlive(layout)
}

// Past the bound of links one key follows, the unit is not cached (ErrTooManyLinks).
func TestTooManyLinksLeaveTheUnitUncached(t *testing.T) {
	t.Parallel()
	files := module()
	files["shared/data.txt"] = "data\n"
	tree := treeOf(files)
	for index := range 10_001 {
		tree.files[fmt.Sprintf("b/testdata/link%05d", index)] = file{content: "../../shared/data.txt", mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	_, err = layout.TreePart(t.Context(), []string{"b"}, units.Inputs{})
	require.ErrorIs(t, err, units.ErrTooManyLinks)
}

// A directory read is never the closure's own: a root package's test that walks internal/ sees a
// package's new file, so the walk goes through Extra and keys the directory's tree id (B121).
func TestADirectoryIsNeverTheClosuresOwn(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"go.mod": "module example.com/m\n", "root.go": "package m\n", "root_test.go": "package m\n",
		"internal/foo/foo.go": "package foo\n", "internal/notes.txt": "notes\n",
	}
	layout := read(t, files)
	closure, err := layout.Closure(t.Context(), "")
	require.NoError(t, err)
	require.Equal(t, []string{""}, closure.Directories)
	require.False(t, layout.InClosure(closure.Directories, "internal"), "a directory below the closure")
	require.False(t, layout.InClosure(closure.Directories, "internal/foo/foo.go"), "a file of a package outside the closure")
	require.True(t, layout.InClosure(closure.Directories, "root.go"))

	walked := units.Inputs{Extra: []string{"internal"}}
	keyed := func(files map[string]string) string {
		layout := read(t, files)
		part, err := layout.TreePart(t.Context(), []string{""}, walked)
		require.NoError(t, err)
		return units.FullKey("static", part, nil)
	}
	grown := maps.Clone(files)
	grown["internal/foo/new.go"] = "package foo\n"
	require.NotEqual(t, keyed(files), keyed(grown), "WalkDir(internal) sees internal/foo/new.go")
}

// The bound of links holds for links into directories too, and a path that climbs past the root
// into workspace/ is the tree again.
func TestTheLinkBoundAndTheMountPoint(t *testing.T) {
	t.Parallel()
	files := module()
	files["shared/dir/data.txt"] = "data\n"
	tree := treeOf(files)
	for index := range 10_001 {
		tree.files[fmt.Sprintf("b/testdata/link%05d", index)] = file{content: "../../shared/dir", mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	part, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{})
	require.ErrorIs(t, err, units.ErrTooManyLinks, "links to a directory count as links to a file do")
	require.Nil(t, part)

	climbing := units.Inputs{Extra: []string{"../workspace/shared/dir/data.txt"}}
	changed := module()
	changed["shared/dir/data.txt"] = "changed\n"
	files = module()
	files["shared/dir/data.txt"] = "data\n"
	require.NotEqual(t, keyOf(t, files, "b", climbing), keyOf(t, changed, "b", climbing), "/ then workspace is the tree's root")
	twice := units.Inputs{Extra: []string{"../../workspace/shared/dir/data.txt"}}
	require.NotEqual(t, keyOf(t, files, "b", twice), keyOf(t, changed, "b", twice), "/.. is / again, then workspace")
	upLink := map[string]string{"b/up": "../../workspace/shared/dir/data.txt"}
	require.NotEqual(t, keyOfTree(t, files, upLink, units.Inputs{}), keyOfTree(t, changed, upLink, units.Inputs{}), "a link that climbs past the root to /workspace")
}

// A path that leaves the tree and goes on by a way the image decides, with a ".." (an outside
// link "/etc" followed by "../workspace/docs") or through a process's links (/proc/self/root), may
// land in the tree again: its read cannot be keyed, so the unit is not cached. A link to "/" or the
// mount point followed by "workspace" leads into the tree and is keyed there; a path that only
// leaves, or climbs back at the mount point itself, is keyed as before.
func TestAPathThatLeavesTheTreeAndClimbsIsUncached(t *testing.T) {
	t.Parallel()
	links := map[string]string{
		"away": "/etc", "dotted": "/etc/../workspace/docs", "up": "../../etc", "inside": "/workspace/docs",
		"root": "/", "slashes": "//", "dot": "/.", "kernel": "/proc/self/root", "init": "/proc/1/root/workspace",
		"cwd": "/proc/self/cwd", "task": "/proc/self/task/7/root", "descriptor": "/dev/fd/3", "relative": "../proc/self/root",
		"fds": "/proc/self/fd",
	}
	layout := func(readme string) *units.Layout {
		files := module()
		files["docs/readme.md"] = readme
		tree := treeOf(files)
		for link, text := range links {
			tree.files[link] = file{content: text, mode: units.ModeSymlink}
		}
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		return layout
	}
	before, after := layout("one\n"), layout("two\n")
	for _, extra := range []string{
		"away/../workspace/docs/readme.md", "dotted", "up/../workspace/docs", "../tmp/../workspace/docs",
		"kernel/workspace/docs/readme.md", "init/docs/readme.md", "cwd/readme.md", "task/workspace/docs", "descriptor", "relative/workspace", "kernel",
	} {
		_, err := before.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{extra}})
		require.ErrorIs(t, err, units.ErrUnkeyedPath, extra)
	}
	_, _, err := before.ResolveDirectory(t.Context(), "away/../workspace/docs")
	require.ErrorIs(t, err, units.ErrUnkeyedPath, "a working directory too")

	for _, extra := range []string{"root/workspace/docs/readme.md", "slashes/workspace/docs/readme.md", "dot/workspace/docs/readme.md", "root/../workspace/docs/readme.md"} {
		key := func(layout *units.Layout) string {
			part, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{extra}})
			require.NoError(t, err, extra)
			return units.FullKey("static", part, nil)
		}
		require.NotEqual(t, key(before), key(after), "%s leads into the tree", extra)
	}
	for _, extra := range []string{"away/passwd", "../workspace/docs/readme.md", "inside/../go.mod", "up", "root/etc", "fds"} {
		_, err := before.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{extra}})
		require.NoError(t, err, extra)
	}
}

// An absence is keyed at the first component the tree does not hold.
func TestAnAbsenceIsKeyedAtItsFirstMissingComponent(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	part, err := layout.TreePart(t.Context(), []string{"b"}, units.Inputs{Extra: []string{"docs/nothere/deep/x.txt"}})
	require.NoError(t, err)
	require.Contains(t, part, units.KeyEntry{Path: "docs/nothere", Mode: units.Absent})
	for _, entry := range part {
		require.NotEqual(t, "docs/nothere/deep/x.txt", entry.Path)
	}
}

// Equal names share one string, and a cache of layouts reads a tree's listing once, keeping at
// most its size.
func TestNamesAreInternedAndLayoutsCached(t *testing.T) {
	holds := func(tree units.Tree) int64 {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		layout, err := units.Read(t.Context(), tree)
		require.NoError(t, err)
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(layout)
		return int64(after.HeapAlloc) - int64(before.HeapAlloc) //nolint:gosec // G115: heap sizes far below 2^63
	}
	same, distinct := holds(sameNamesTree{directories: 30_000}), holds(sameNamesTree{directories: 30_000, distinct: true})
	require.Less(t, same+4<<20, distinct, "30 000 equal 200-byte names are held once (%d bytes against %d for distinct ones)", same, distinct)

	cache := units.NewLayouts(2)
	counting := &countingTree{fakeTree: treeOf(module())}
	first, err := cache.Read(t.Context(), "project", counting)
	require.NoError(t, err)
	again, err := cache.Read(t.Context(), "project", counting)
	require.NoError(t, err)
	require.Same(t, first, again)
	require.Equal(t, 1, counting.listings, "listed once")
	for index := range 2 {
		other := treeOf(map[string]string{"go.mod": "module example.com/m\n", fmt.Sprintf("x%d.go", index): "package m\n"})
		_, err := cache.Read(t.Context(), "project", other)
		require.NoError(t, err)
	}
	_, err = cache.Read(t.Context(), "project", counting)
	require.NoError(t, err)
	require.Equal(t, 2, counting.listings, "evicted past the cache's size, listed again")
	_, err = cache.Read(t.Context(), "another project", counting)
	require.NoError(t, err)
	require.Equal(t, 3, counting.listings, "another project's tree of the same id is its own layout")
}

// sameNamesTree is many directories that each hold a file of one long name.
type sameNamesTree struct {
	directories int
	distinct    bool // each file's name its own
}

func (s sameNamesTree) Root() string { return idOf("tree", "same") }

func (s sameNamesTree) Entries(_ context.Context, visit func(units.Entry) error) error {
	if err := visit(units.Entry{Path: "go.mod", Mode: units.ModeFile, ID: idOf(units.ModeFile, "module example.com/m\n")}); err != nil {
		return err
	}
	for index := range s.directories {
		name := strings.Repeat("s", 200)
		if s.distinct {
			name = fmt.Sprintf("%06d%s", index, strings.Repeat("s", 194))
		}
		directory := fmt.Sprintf("d%06d", index)
		if err := visit(units.Entry{Path: directory, Mode: units.ModeDirectory, ID: idOf("tree", directory)}); err != nil {
			return err
		}
		if err := visit(units.Entry{Path: directory + "/" + name, Mode: units.ModeFile, ID: idOf(units.ModeFile, "f")}); err != nil {
			return err
		}
	}
	return nil
}

func (s sameNamesTree) Blobs(_ context.Context, ids []string, _ int, visit func(string, []byte, bool) error) error {
	for _, id := range ids {
		if err := visit(id, []byte("module example.com/m\n"), true); err != nil {
			return err
		}
	}
	return nil
}

// countingTree counts its listings.
type countingTree struct {
	*fakeTree
	listings int
}

func (c *countingTree) Entries(ctx context.Context, visit func(units.Entry) error) error {
	c.listings++
	return c.fakeTree.Entries(ctx, visit)
}

// A link below a directory a key reaches is resolved once: 5 001 such links stay below the bound
// of 10 000, which a second resolution of each would pass.
func TestALinkBelowAReachedDirectoryCountsOnce(t *testing.T) {
	t.Parallel()
	files := module()
	files["shared/data.txt"] = "data\n"
	tree := treeOf(files)
	tree.files["b/testdata/dir"] = file{content: "../../shared/links", mode: units.ModeSymlink}
	for index := range 5_001 {
		tree.files[fmt.Sprintf("shared/links/l%05d", index)] = file{content: "../data.txt", mode: units.ModeSymlink}
	}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	_, err = layout.TreePart(t.Context(), []string{"b"}, units.Inputs{})
	require.NoError(t, err, "5 001 links, each counted once")
}

// A declared glob that matches nothing is keyed absent under its own text, never over the present
// file of that name: `[a].txt` is a file, and the pattern `[a].txt` matches only `a.txt`.
func TestAnAbsentGlobNeverHidesAPresentFile(t *testing.T) {
	t.Parallel()
	files := module()
	files["b/testdata/[a].txt"] = "one\n"
	declared := units.Inputs{Declared: []string{"b/testdata/[a].txt"}}
	changed := module()
	changed["b/testdata/[a].txt"] = "two\n"
	require.NotEqual(t, keyOf(t, files, "b", declared), keyOf(t, changed, "b", declared), "the file stays keyed by its content")
}

// Above the root every ".." stays at "/", and "//workspace" is "/workspace": both lead back into the
// tree.
func TestPathsAboveTheRootComeBackThroughTheMountPoint(t *testing.T) {
	t.Parallel()
	files := module()
	files["shared/dir/data.txt"] = "data\n"
	changed := module()
	changed["shared/dir/data.txt"] = "changed\n"
	for _, links := range []map[string]string{
		{"b/testdata/up": "../../../../../../workspace/shared/dir/data.txt"}, // more ".." than its depth and one
		{"b/up": "//workspace/shared/dir/data.txt"},
		{"b/up": "/../workspace/shared/dir/data.txt"},
	} {
		require.NotEqual(t, keyOfTree(t, files, links, units.Inputs{}), keyOfTree(t, changed, links, units.Inputs{}), "%v", links)
	}
	for logged, expected := range map[string]string{"//workspace/x": "x", "/../workspace/x": "x", "/workspace//a/../b": "a/../b"} {
		treePath, inside, err := units.TreePath(logged, "")
		require.NoError(t, err, logged)
		require.True(t, inside, logged)
		require.Equal(t, expected, treePath, logged)
	}
	_, inside, err := units.TreePath("//etc/passwd", "")
	require.NoError(t, err)
	require.False(t, inside)
}

// InClosure's other guards: a file of another module below a closure directory, and a submodule
// entry, are never the closure's own.
func TestInClosuresOtherModulesAndSubmodules(t *testing.T) {
	t.Parallel()
	files := module()
	files["b/nested/go.mod"], files["b/nested/notes.txt"] = "module example.com/nested\n", "notes\n"
	tree := treeOf(files)
	tree.files["b/vendored"] = file{content: "commit", mode: units.ModeSubmodule}
	layout, err := units.Read(t.Context(), tree)
	require.NoError(t, err)
	require.False(t, layout.InClosure([]string{"b"}, "b/nested/notes.txt"), "another module")
	require.False(t, layout.InClosure([]string{"b"}, "b/vendored"), "a submodule")
	require.True(t, layout.InClosure([]string{"b"}, "b/b.go"))
}

// A cached layout serves several plans at once: its lazy reads are guarded (run with -race).
func TestALayoutServesPlansAtOnce(t *testing.T) {
	t.Parallel()
	layout := read(t, module())
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			closure, err := layout.Closure(t.Context(), "a")
			if err == nil {
				_, err = layout.TreePart(t.Context(), closure.Directories, units.Inputs{Extra: []string{"docs/readme.md"}})
			}
			assert.NoError(t, err)
		})
	}
	group.Wait()
}

// A go.mod past its bound is a bound of the plan, so the run ends at once with it named (B120).
func TestAGoModPastItsBoundIsAPlanTooLarge(t *testing.T) {
	t.Parallel()
	_, err := units.Read(t.Context(), treeOf(map[string]string{"go.mod": "module example.com/shop\n" + strings.Repeat("// line\n", 1<<17+1)}))
	require.ErrorIs(t, err, units.ErrPlanTooLarge)
}
